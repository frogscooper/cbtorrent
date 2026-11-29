"""Tests for BEP 29 uTP transport (framing, LEDBAT, loss recovery, download & MSE+uTP)."""
import asyncio
import tempfile
import unittest
from pathlib import Path

from cbtorrent.client import download
from cbtorrent.metainfo import create
from cbtorrent.seeder import FileSource, SeedServer
from cbtorrent.utp import (
    INIT_CWND,
    MAX_PACKET_SIZE,
    ST_DATA,
    ST_RESET,
    ST_STATE,
    ST_SYN,
    TARGET_DELAY_US,
    LedbatController,
    UtpEndpoint,
    pack_packet,
    seq_diff,
    seq_lt,
    unpack_packet,
)


class UtpUnitTests(unittest.IsolatedAsyncioTestCase):
    def test_packet_pack_unpack_sack_and_validation(self):
        sack = bytes([0b0000_0101, 0, 0, 0])
        raw = pack_packet(ST_STATE, 4321, 1_000_000, 12_345, 65536, 10, 9, b"hi", sack=sack)
        pkt_type, cid, ts, diff, wnd, seq, ack, got_sack, payload = unpack_packet(raw)
        self.assertEqual((pkt_type, cid, ts, diff, wnd, seq, ack),
                         (ST_STATE, 4321, 1_000_000, 12_345, 65536, 10, 9))
        self.assertEqual(got_sack, sack)
        self.assertEqual(payload, b"hi")

        # Wrap-around sequence math.
        self.assertEqual(seq_diff(0, 65535), 1)
        self.assertEqual(seq_diff(65535, 0), -1)
        self.assertTrue(seq_lt(65535, 0))
        self.assertFalse(seq_lt(0, 65535))

        # Malformed packets are rejected cleanly.
        for bad in (
            b"short",
            b"\x00" * (MAX_PACKET_SIZE + 1),
            bytes([0x02]) + raw[1:],  # wrong version (2)
            bytes([0x91]) + raw[1:],  # invalid type (9)
            raw[:20] + bytes([0, 200]),  # truncated/oversized extension
        ):
            with self.assertRaises(ValueError):
                unpack_packet(bad)

    def test_ledbat_grows_under_low_delay_and_backs_off_under_queuing(self):
        cc = LedbatController()
        now = 10.0
        # Baseline one-way delay ~5 ms -> queuing delay ~0 -> cwnd grows.
        for _ in range(8):
            cc.observe_delay(5_000, 1380, now)
            now += 0.01
        grown = cc.cwnd
        self.assertGreater(grown, INIT_CWND)

        # Queuing builds to 180 ms (> 100 ms target) -> LEDBAT backs off cwnd!
        for _ in range(15):
            cc.observe_delay(185_000, 1380, now)
            now += 0.02
        self.assertGreater(cc.last_queuing_delay_us, TARGET_DELAY_US)
        self.assertLess(cc.cwnd, grown)

        # Packet loss halves cwnd.
        before_loss = cc.cwnd
        cc.on_loss()
        self.assertLessEqual(cc.cwnd, before_loss * 0.5 + 1.0)

    async def test_reliable_stream_with_simulated_packet_loss_and_clean_eof(self):
        payload = bytes((i * 37 + 5) % 256 for i in range(128 * 1024))
        received = bytearray()
        done_evt = asyncio.Event()

        def on_accept(reader, writer):
            async def serve():
                try:
                    while True:
                        chunk = await reader.read(8192)
                        if not chunk:
                            break
                        received.extend(chunk)
                    writer.write(b"ACK-OK")
                    await writer.drain()
                finally:
                    writer.close()
                    done_evt.set()
            asyncio.create_task(serve())

        # Deterministic ~15% packet drop on the sender (never drops the very first SYN forever).
        counter = [0]

        def drop_some(data, addr):
            counter[0] += 1
            # Drop every 7th packet after packet 1 to exercise SACK + fast/RTO retransmission.
            return counter[0] > 1 and (counter[0] % 7 == 0)

        srv = UtpEndpoint(on_accept=on_accept)
        port = await srv.start("127.0.0.1", 0)
        self.addAsyncCleanup(srv.close)

        cli = UtpEndpoint(drop_hook=drop_some)
        await cli.start("127.0.0.1", 0)
        self.addAsyncCleanup(cli.close)

        reader, writer = await cli.connect(("127.0.0.1", port), timeout=5.0)
        writer.write(payload)
        await writer.drain()
        writer.close()

        ack = await asyncio.wait_for(reader.readexactly(6), 10.0)
        await asyncio.wait_for(done_evt.wait(), 5.0)
        self.assertEqual(ack, b"ACK-OK")
        self.assertEqual(bytes(received), payload)
        self.assertGreater(counter[0], 50)

    async def test_max_connections_and_reset_rejection(self):
        accepted = []
        srv = UtpEndpoint(on_accept=lambda r, w: accepted.append((r, w)), max_connections=1)
        port = await srv.start("127.0.0.1", 0)
        self.addAsyncCleanup(srv.close)

        cli = UtpEndpoint(max_connections=4)
        await cli.start("127.0.0.1", 0)
        self.addAsyncCleanup(cli.close)

        r1, w1 = await cli.connect(("127.0.0.1", port), timeout=2.0)
        # Second concurrent connection exceeds server max_connections=1 -> receives ST_RESET.
        with self.assertRaises((ConnectionResetError, TimeoutError)):
            await cli.connect(("127.0.0.1", port), timeout=1.5)
        w1.close()
        await w1.wait_closed()


class UtpDownloadIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.payload = bytes((i * 67 + 19) % 256 for i in range(8 * 32768))  # 256 KiB
        self.src = self.root / "src.bin"
        self.src.write_bytes(self.payload)
        self.torrent = create(self.src, self.root / "t.torrent", piece_length=32768)

    async def test_download_over_utp_direct_and_auto_fallback_from_refused_tcp(self):
        source = FileSource(self.torrent, self.src)
        self.addCleanup(source.close)
        # uTP-only seeder: TCP connections to this port are refused!
        seeder = SeedServer(self.torrent, source, enable_tcp=False, enable_utp=True)
        port = await seeder.start("127.0.0.1", 0)
        self.addAsyncCleanup(seeder.close)

        # 1) Direct transport="utp" downloads full verified payload over UDP!
        out_utp = self.root / "out_utp.bin"
        rep1 = await download(
            self.torrent, [("127.0.0.1", port)], out_utp,
            timeout=5.0, piece_timeout=15.0, transport="utp",
        )
        self.assertTrue(rep1["complete"])
        self.assertEqual(out_utp.read_bytes(), self.payload)

        # 2) transport="auto": TCP connect is refused -> transparently falls back to uTP!
        out_auto = self.root / "out_auto.bin"
        rep2 = await download(
            self.torrent, [("127.0.0.1", port)], out_auto,
            timeout=5.0, piece_timeout=15.0, transport="auto",
        )
        self.assertTrue(rep2["complete"])
        self.assertEqual(out_auto.read_bytes(), self.payload)

    async def test_download_with_mse_encryption_stacked_over_utp(self):
        """End-to-end test stacking MSE/PE RC4 encryption directly over BEP 29 uTP!"""
        source = FileSource(self.torrent, self.src)
        self.addCleanup(source.close)
        seeder = SeedServer(
            self.torrent, source,
            encryption="require", enable_tcp=False, enable_utp=True,
        )
        port = await seeder.start("127.0.0.1", 0)
        self.addAsyncCleanup(seeder.close)

        out = self.root / "out_mse_utp.bin"
        rep = await download(
            self.torrent, [("127.0.0.1", port)], out,
            timeout=5.0, piece_timeout=15.0,
            encryption="require", transport="utp",
        )
        self.assertTrue(rep["complete"])
        self.assertEqual(out.read_bytes(), self.payload)


if __name__ == "__main__":
    unittest.main()
