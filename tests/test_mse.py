"""Tests for MSE/PE protocol encryption (DH, RC4, bounds, auto/prefer/require negotiation)."""
import asyncio
from hashlib import sha1
import os
import tempfile
import unittest
from pathlib import Path

from cbtorrent.client import DownloadError, download
from cbtorrent.metainfo import create
from cbtorrent.mse import (
    CRYPTO_PLAINTEXT,
    CRYPTO_RC4,
    DH_KEY_LEN,
    DH_P,
    MAX_PAD_LEN,
    MseError,
    RC4,
    _dh_secret,
    handshake_initiator,
    handshake_responder,
)
from cbtorrent.seeder import FileSource, SeedServer


class MseUnitTests(unittest.IsolatedAsyncioTestCase):
    def test_rc4_known_vector_and_mse_discard_roundtrip(self):
        # Standard RC4 test vector: key="Key", plaintext="Plaintext" -> BBF316E8D940AF0AD3
        c = RC4(b"Key", discard=0)
        self.assertEqual(c.crypt(b"Plaintext"), bytes.fromhex("BBF316E8D940AF0AD3"))

        # MSE default 1024-byte discard produces identical symmetric keystream across chunks.
        key = sha1(b"test-key").digest()
        enc = RC4(key)
        dec = RC4(key)
        payload = bytes((i * 29 + 3) % 256 for i in range(40000))
        ct = enc.crypt(payload[:12345]) + enc.crypt(payload[12345:])
        self.assertNotEqual(ct, payload)
        pt = dec.crypt(ct[:777]) + dec.crypt(ct[777:20000]) + dec.crypt(ct[20000:])
        self.assertEqual(pt, payload)

    def test_dh_rejects_trivial_and_wrong_length_keys(self):
        priv = (1 << 159) + 12345
        for bad in (
            b"\x00" * DH_KEY_LEN,
            (1).to_bytes(DH_KEY_LEN, "big"),
            (DH_P - 1).to_bytes(DH_KEY_LEN, "big"),
            b"\x01" * 10,
        ):
            with self.assertRaises(MseError):
                _dh_secret(priv, bad)

    async def test_handshake_rc4_and_plaintext_modes_over_loopback(self):
        info_hash = sha1(b"torrent-mse-test").digest()
        for mode_name, provide, allowed, expected_sel in (
            ("rc4", CRYPTO_PLAINTEXT | CRYPTO_RC4, CRYPTO_RC4, CRYPTO_RC4),
            ("plaintext", CRYPTO_PLAINTEXT | CRYPTO_RC4, CRYPTO_PLAINTEXT, CRYPTO_PLAINTEXT),
        ):
            with self.subTest(mode=mode_name):
                server_msg = b"hello-from-responder-" * 200
                client_msg = b"hello-from-initiator-" * 200
                got_on_server = []

                async def on_conn(reader, writer):
                    try:
                        r, w, sel, _s, _r = await handshake_responder(
                            reader, writer, info_hash, allowed_crypto=allowed, timeout=3.0,
                        )
                        self.assertEqual(sel, expected_sel)
                        got_on_server.append(await r.readexactly(len(client_msg)))
                        w.write(server_msg)
                        await w.drain()
                    finally:
                        writer.close()

                srv = await asyncio.start_server(on_conn, "127.0.0.1", 0)
                self.addAsyncCleanup(srv.close)
                port = srv.sockets[0].getsockname()[1]

                r0, w0 = await asyncio.open_connection("127.0.0.1", port)
                try:
                    r, w, sel, sent, recv = await handshake_initiator(
                        r0, w0, info_hash, crypto_provide=provide, timeout=3.0,
                    )
                    self.assertEqual(sel, expected_sel)
                    self.assertGreater(sent, DH_KEY_LEN)
                    self.assertGreater(recv, DH_KEY_LEN)
                    w.write(client_msg)
                    await w.drain()
                    reply = await r.readexactly(len(server_msg))
                    self.assertEqual(reply, server_msg)
                    self.assertEqual(got_on_server, [client_msg])
                finally:
                    w0.close()
                    await w0.wait_closed()

    async def test_responder_rejects_oversized_pad_and_wrong_info_hash(self):
        info_hash = sha1(b"expected-hash").digest()
        wrong_hash = sha1(b"wrong-hash").digest()

        # 1) Wrong info_hash fails cleanly.
        srv_errors = []

        async def handle(reader, writer):
            try:
                await handshake_responder(reader, writer, info_hash, timeout=2.0)
            except Exception as exc:
                srv_errors.append(exc)
            finally:
                writer.close()

        srv = await asyncio.start_server(handle, "127.0.0.1", 0)
        self.addAsyncCleanup(srv.close)
        port = srv.sockets[0].getsockname()[1]

        r0, w0 = await asyncio.open_connection("127.0.0.1", port)
        try:
            with self.assertRaises((MseError, asyncio.IncompleteReadError, ConnectionError, TimeoutError)):
                await handshake_initiator(r0, w0, wrong_hash, timeout=2.0)
        finally:
            w0.close()
            await w0.wait_closed()
        await asyncio.sleep(0.05)
        self.assertTrue(any(isinstance(e, MseError) for e in srv_errors))

        # 2) Oversized PadA (> 512 bytes) is rejected without unbounded buffering.
        srv_errors.clear()
        r1, w1 = await asyncio.open_connection("127.0.0.1", port)
        try:
            valid_pub = pow(2, (1 << 159) + 99, DH_P).to_bytes(DH_KEY_LEN, "big")
            w1.write(valid_pub + b"\xaa" * (MAX_PAD_LEN + 64))
            await w1.drain()
            await asyncio.sleep(0.05)
        finally:
            w1.close()
            await w1.wait_closed()
        self.assertTrue(any(isinstance(e, MseError) for e in srv_errors))


class MseDownloadIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.payload = bytes((i * 53 + 11) % 256 for i in range(6 * 32768))
        self.src = self.root / "src.bin"
        self.src.write_bytes(self.payload)
        self.torrent = create(self.src, self.root / "t.torrent", piece_length=32768)

    async def test_download_require_and_auto_fallback_against_encrypted_seeder(self):
        source = FileSource(self.torrent, self.src)
        self.addCleanup(source.close)
        seeder = SeedServer(self.torrent, source, encryption="require")
        port = await seeder.start("127.0.0.1", 0)
        self.addAsyncCleanup(seeder.close)

        # Strict require <-> require succeeds.
        out_req = self.root / "out_req.bin"
        rep1 = await download(
            self.torrent, [("127.0.0.1", port)], out_req,
            timeout=5.0, piece_timeout=10.0, encryption="require",
        )
        self.assertTrue(rep1["complete"])
        self.assertEqual(out_req.read_bytes(), self.payload)

        # Auto tries plaintext first, receives immediate rejection, and seamlessly falls back to MSE!
        out_auto = self.root / "out_auto.bin"
        rep2 = await download(
            self.torrent, [("127.0.0.1", port)], out_auto,
            timeout=5.0, piece_timeout=10.0, encryption="auto",
        )
        self.assertTrue(rep2["complete"])
        self.assertEqual(out_auto.read_bytes(), self.payload)

    async def test_download_prefer_falls_back_to_plaintext_and_require_refuses_plaintext(self):
        source = FileSource(self.torrent, self.src)
        self.addCleanup(source.close)
        # Plaintext-only seeder (encryption="off").
        seeder = SeedServer(self.torrent, source, encryption="off")
        port = await seeder.start("127.0.0.1", 0)
        self.addAsyncCleanup(seeder.close)

        # Prefer tries MSE first, then transparently falls back to plaintext!
        out_pref = self.root / "out_pref.bin"
        rep = await download(
            self.torrent, [("127.0.0.1", port)], out_pref,
            timeout=3.0, piece_timeout=10.0, encryption="prefer",
        )
        self.assertTrue(rep["complete"])
        self.assertEqual(out_pref.read_bytes(), self.payload)

        # Require MUST fail against a plaintext-only seeder (never silently downgrade).
        out_fail = self.root / "out_fail.bin"
        with self.assertRaises(DownloadError):
            await download(
                self.torrent, [("127.0.0.1", port)], out_fail,
                timeout=1.0, piece_timeout=3.0, peer_retries=0, encryption="require",
            )
        self.assertFalse(out_fail.exists())


if __name__ == "__main__":
    unittest.main()
