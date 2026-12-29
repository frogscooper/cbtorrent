"""Upload serving rules, in the pure-Python and (when built) native modes.

The seed server and Peer may answer REQUESTs from a connection's data
callback (native core or the Python fast protocol). These tests pin the rules
that must hold however a request is answered: only verified pieces, only to an
unchoked and interested peer, malformed requests end the connection, output
stays bounded when the peer stops reading, and CANCEL removes queued requests.
"""
import asyncio
import contextlib
import errno
import hashlib
import random
import struct
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from cbtorrent import native
from cbtorrent.metainfo import Torrent, create
from cbtorrent.metrics import Metrics
from cbtorrent.seeder import FileSource, SeedServer
from cbtorrent.storage import Storage
from cbtorrent.utp import UtpEndpoint
from cbtorrent.wire import (BLOCK_SIZE, PROTOCOL, SERVE_WRITE_LIMIT, Peer, PieceBuffer, message,
                           open_fast_connection)

PIECE = 2 * BLOCK_SIZE
MODES = ("python", "native") if native.active() else ("python",)
FAST = bytes(7) + b"\x04"  # reserved bits: BEP 6 fast extension only


def mode(name):
    return contextlib.nullcontext() if name == "native" else native.disabled()


async def read_msg(reader, timeout=5.0):
    async with asyncio.timeout(timeout):
        size = struct.unpack("!I", await reader.readexactly(4))[0]
        if size == 0:
            return None, b""
        body = await reader.readexactly(size)
    return body[0], body[1:]


async def read_until(reader, kinds, timeout=5.0):
    while True:
        kind, payload = await read_msg(reader, timeout)
        if kind in kinds:
            return kind, payload


def request(index, offset, length=BLOCK_SIZE, kind=6):
    return message(kind, struct.pack("!III", index, offset, length))


async def silent(reader, wait=0.3):
    """True when nothing arrives within `wait` seconds."""
    try:
        async with asyncio.timeout(wait):
            await reader.readexactly(1)
    except TimeoutError:
        return True
    return False


class UploadFixture(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        root = Path(self.tmp.name)
        self.data = random.Random(7).randbytes(3 * PIECE + 5000)  # 4 pieces, the last short
        self.src = root / "payload.bin"
        self.src.write_bytes(self.data)
        create(self.src, root / "t.torrent", piece_length=PIECE)
        self.torrent = Torrent.load(root / "t.torrent")

    def block(self, index, offset, length=BLOCK_SIZE):
        start = index * PIECE + offset
        return self.data[start:start + length]

    async def seeder(self, verified=None, **kwargs):
        source = FileSource(self.torrent, self.src)
        self.addCleanup(source.close)
        if verified is not None:
            source.verified = set(verified)
        server = SeedServer(self.torrent, source, timeout=5.0, **kwargs)
        port = await server.start()
        self.addAsyncCleanup(server.close)
        return server, source, port

    async def connect(self, port, *, interested=True):
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        self.addCleanup(writer.close)
        writer.write(PROTOCOL + FAST + self.torrent.info_hash + b"-TT0001-" + bytes(12))
        reply = await reader.readexactly(68)
        self.assertEqual(reply[28:48], self.torrent.info_hash)
        kind, _ = await read_msg(reader)
        self.assertIn(kind, (5, 14, 15))  # bitfield, HAVE_ALL, HAVE_NONE
        if interested:
            writer.write(message(2))
            self.assertEqual(await read_until(reader, (1,)), (1, b""))
        return reader, writer


class SeedServerUploadTests(UploadFixture):
    async def test_requests_are_answered_in_order_with_exact_bytes(self):
        for name in MODES:
            with self.subTest(mode=name), mode(name):
                server, _, port = await self.seeder()
                reader, writer = await self.connect(port)
                wanted = [(i, off, BLOCK_SIZE) for i in range(3) for off in (0, BLOCK_SIZE)]
                wanted.append((3, 0, 5000))
                writer.write(b"".join(request(*r) for r in wanted))
                for index, offset, length in wanted:
                    kind, payload = await read_msg(reader)
                    self.assertEqual(kind, 7)
                    self.assertEqual(struct.unpack("!II", payload[:8]), (index, offset))
                    self.assertEqual(payload[8:], self.block(index, offset, length))
                payload_bytes = sum(r[2] for r in wanted)
                await asyncio.sleep(0.05)
                self.assertEqual(server.metrics.uploaded_bytes, payload_bytes)
                self.assertEqual(server.errors, [])

    async def test_uninterested_peer_is_not_served(self):
        for name in MODES:
            with self.subTest(mode=name), mode(name):
                _, _, port = await self.seeder()
                reader, writer = await self.connect(port, interested=False)
                writer.write(request(0, 0))
                self.assertEqual(await read_msg(reader), (16, struct.pack("!III", 0, 0, BLOCK_SIZE)))
                writer.write(message(2))
                await read_until(reader, (1,))
                writer.write(request(0, 0))
                self.assertEqual((await read_msg(reader))[0], 7)
                # NOT_INTERESTED ends serving again.
                writer.write(message(3) + request(1, 0))
                self.assertEqual(await read_msg(reader), (16, struct.pack("!III", 1, 0, BLOCK_SIZE)))

    async def test_unverified_piece_is_never_served(self):
        for name in MODES:
            with self.subTest(mode=name), mode(name):
                _, source, port = await self.seeder(verified={0, 2})
                reader, writer = await self.connect(port)
                writer.write(request(0, 0) + request(1, 0) + request(2, BLOCK_SIZE) + request(1, BLOCK_SIZE))
                got = [await read_msg(reader) for _ in range(4)]
                self.assertEqual([k for k, _ in got], [7, 16, 7, 16])
                self.assertEqual(got[1][1], struct.pack("!III", 1, 0, BLOCK_SIZE))
                # A piece verified later is served from then on.
                source.verified.add(1)
                writer.write(request(1, 0))
                kind, payload = await read_msg(reader)
                self.assertEqual((kind, payload[8:]), (7, self.block(1, 0)))

    async def test_corrupt_requests_end_the_connection(self):
        bad = {
            "zero length": request(0, 0, 0),
            "oversized block": request(0, 0, BLOCK_SIZE + 1),
            "crosses piece end": request(0, BLOCK_SIZE + 1),
            "past last piece": request(3, 0, 5001),
            "bad index": request(4, 0),
            "short payload": message(6, struct.pack("!II", 0, 0)),
            "bad cancel": request(0, 0, BLOCK_SIZE + 1, kind=8),
        }
        for name in MODES:
            for label, frame in bad.items():
                with self.subTest(mode=name, case=label), mode(name):
                    server, _, port = await self.seeder()
                    reader, writer = await self.connect(port)
                    writer.write(request(0, 0) + frame + request(0, BLOCK_SIZE))
                    kind, _ = await read_msg(reader)
                    self.assertEqual(kind, 7)  # the valid request before it is answered
                    async with asyncio.timeout(5):
                        rest = await reader.read()
                    self.assertEqual(rest, b"")  # closed; nothing served after the bad frame
                    await asyncio.sleep(0.05)
                    self.assertTrue(server.errors)
                    await server.close()

    async def test_output_stays_bounded_when_the_peer_stops_reading(self):
        count = 1200  # far beyond the 256-request queue of the throttled path
        for name in MODES:
            with self.subTest(mode=name), mode(name):
                server, _, port = await self.seeder()
                reader, writer = await self.connect(port)
                frames = [request(i % 4 if i % 4 < 3 else 0, (i // 4 % 2) * BLOCK_SIZE) for i in range(count)]
                writer.write(b"".join(frames))
                await asyncio.sleep(0.5)  # the client reads nothing meanwhile
                (peer,) = tuple(server.peers)
                if peer._nc is not None:
                    queued = native.lib.cb_conn_queued(peer._nc._h)
                    bound = native.WRITE_HIGH_WATER
                else:
                    queued = peer._fast_proto.transport.get_write_buffer_size()
                    bound = SERVE_WRITE_LIMIT
                self.assertLessEqual(queued, bound + 13 + BLOCK_SIZE)
                self.assertLess(server.metrics.uploaded_bytes, count * BLOCK_SIZE)
                for _ in range(count):  # then every request is answered
                    kind, _ = await read_msg(reader)
                    self.assertEqual(kind, 7)
                self.assertEqual(server.errors, [])

    async def test_cancel_removes_queued_requests(self):
        for name in MODES:
            with self.subTest(mode=name), mode(name):
                # A slow seeder keeps requests queued long enough to cancel them.
                _, _, port = await self.seeder(latency=0.1)
                reader, writer = await self.connect(port)
                writer.write(request(0, 0) + request(0, BLOCK_SIZE) + request(1, 0))
                writer.write(request(0, BLOCK_SIZE, kind=8) + request(1, 0, kind=8))
                kinds = []
                for _ in range(3):
                    kind, payload = await read_msg(reader)
                    kinds.append((kind, struct.unpack("!II", payload[:8])))
                # Both cancels are confirmed with REJECT (BEP 6); only block 0 arrives.
                self.assertEqual(sorted(kinds), [(7, (0, 0)), (16, (0, BLOCK_SIZE)), (16, (1, 0))])
                self.assertTrue(await silent(reader))

    async def test_cancel_after_an_answer_is_harmless(self):
        for name in MODES:
            with self.subTest(mode=name), mode(name):
                server, _, port = await self.seeder()
                reader, writer = await self.connect(port)
                writer.write(request(0, 0))
                self.assertEqual((await read_msg(reader))[0], 7)
                writer.write(request(0, 0, kind=8) + request(1, 0))
                kind, payload = await read_msg(reader)
                self.assertEqual((kind, payload[:8]), (7, struct.pack("!II", 1, 0)))
                self.assertEqual(server.errors, [])


    async def test_concurrent_downloads_count_every_uploaded_byte(self):
        """Plaintext uses callback serving, MSE the batched queue; both count exactly.

        Regression: `uploaded_bytes += await send(...)` dropped other
        connections' increments made while one connection awaited.
        """
        from cbtorrent.client import download

        for name in MODES:
            for encryption in ("off", "require"):
                with self.subTest(mode=name, encryption=encryption), mode(name):
                    server, _, port = await self.seeder(encryption=encryption)
                    outs = [Path(self.tmp.name) / f"dl-{name}-{encryption}-{i}.bin" for i in range(3)]
                    reports = await asyncio.wait_for(asyncio.gather(*(
                        download(self.torrent, [("127.0.0.1", port)], out, use_trackers=False,
                                 use_dht=False, use_pex=False, use_lsd=False, port_mapping=False,
                                 listen_host="127.0.0.1", timeout=5.0, piece_timeout=10.0,
                                 encryption=encryption)
                        for out in outs)), 60)
                    self.assertTrue(all(r["complete"] for r in reports))
                    for out in outs:
                        self.assertEqual(out.read_bytes(), self.data)
                    await asyncio.sleep(0.05)
                    self.assertEqual(server.metrics.uploaded_bytes, 3 * len(self.data))
                    # Finished downloaders hang up; nothing else may go wrong.
                    self.assertTrue(all("closed by peer" in e for e in server.errors), server.errors)

    async def test_native_serving_declines_encrypted_connections(self):
        if not native.active():
            self.skipTest("native core not built")
        reader, writer = await open_fast_connection("127.0.0.1", (await self.seeder())[2])
        self.addCleanup(writer.close)
        source = FileSource(self.torrent, self.src)
        self.addCleanup(source.close)
        peer = Peer(reader, writer, self.torrent, Metrics(), 5.0)
        peer.enable_serving(source)
        peer.am_choking, peer.peer_interested = False, True
        peer._nc.encrypted = True
        self.assertEqual(peer._serve_step(), (False, native.SERVE_STOP))
        self.assertIsNone(peer._serve_store)  # nothing was allowed on the connection

    async def test_ephemeral_shared_listen_lets_udp_choose_the_port(self):
        # Windows TCP ephemeral ports can sit in a Hyper-V UDP excluded range.
        # Asking UDP for port 0 lets the OS pick a port UDP is allowed to bind.
        source = FileSource(self.torrent, self.src)
        self.addCleanup(source.close)
        server = SeedServer(self.torrent, source, enable_utp=True)
        seen = []
        real_start = UtpEndpoint.start

        async def capture_udp_port(endpoint, host="0.0.0.0", port=0):
            seen.append(port)
            return await real_start(endpoint, host, port)

        with mock.patch.object(UtpEndpoint, "start", capture_udp_port):
            port = await server.start("127.0.0.1", 0)
        self.addAsyncCleanup(server.close)
        self.assertEqual(seen, [0])
        self.assertEqual(server.server.sockets[0].getsockname()[1], port)
        self.assertEqual(server.utp.sockname[1], port)

    async def test_ephemeral_listen_retries_when_udp_bind_is_denied(self):
        # Windows can refuse a UDP bind with WSAEACCES (WinError 10013).
        source = FileSource(self.torrent, self.src)
        self.addCleanup(source.close)
        server = SeedServer(self.torrent, source, enable_utp=True)
        calls = {"n": 0}
        real_start = UtpEndpoint.start

        async def deny_first_udp_bind(endpoint, host="0.0.0.0", port=0):
            calls["n"] += 1
            if calls["n"] == 1:
                raise PermissionError(errno.EACCES, "denied")
            return await real_start(endpoint, host, port)

        with mock.patch.object(UtpEndpoint, "start", deny_first_udp_bind):
            port = await server.start("127.0.0.1", 0)
        self.addAsyncCleanup(server.close)
        self.assertGreater(port, 0)
        self.assertGreaterEqual(calls["n"], 2)

    async def test_explicit_listen_port_does_not_retry_udp_bind_denial(self):
        source = FileSource(self.torrent, self.src)
        self.addCleanup(source.close)
        probe = SeedServer(self.torrent, source)
        port = await probe.start("127.0.0.1", 0)
        await probe.close()
        server = SeedServer(self.torrent, source, enable_utp=True)
        calls = {"n": 0}

        async def deny_udp_bind(endpoint, host="0.0.0.0", port=0):
            calls["n"] += 1
            raise PermissionError(errno.EACCES, "denied")

        with mock.patch.object(UtpEndpoint, "start", deny_udp_bind):
            with self.assertRaises(PermissionError):
                await server.start("127.0.0.1", port)
        self.assertEqual(calls["n"], 1)
        await server.close()


class PeerUploadTests(UploadFixture):
    """Uploads to an outbound peer (client.py's Peer with upload_source)."""

    async def pair(self, source, *, pump=True):
        accepted = asyncio.get_running_loop().create_future()

        async def handle(reader, writer):
            accepted.set_result((reader, writer))

        server = await asyncio.start_server(handle, "127.0.0.1", 0)
        self.addAsyncCleanup(server.wait_closed)
        self.addCleanup(server.close)
        reader, writer = await open_fast_connection("127.0.0.1", server.sockets[0].getsockname()[1])
        remote_r, remote_w = await accepted
        self.addCleanup(remote_w.close)
        metrics = Metrics()
        peer = Peer(reader, writer, self.torrent, metrics, 5.0, upload_source=source)
        peer.fast_ext = True
        peer.handshake_done = peer.handshaken = True
        self.addAsyncCleanup(peer.close)
        if pump:
            task = asyncio.create_task(self.pump(peer))
            self.addCleanup(task.cancel)
        return peer, metrics, remote_r, remote_w

    @staticmethod
    async def pump(peer):
        while True:
            await peer.receive()

    async def storage(self):
        out = Path(self.tmp.name) / f"out-{native.active()}.bin"
        storage = Storage(self.torrent, out)
        self.addCleanup(storage.close)
        for index in (0, 2):
            start = index * PIECE
            storage.write(index, self.data[start:start + self.torrent.piece_size(index)])
        return storage

    async def test_choked_peer_is_not_served_and_unverified_pieces_never_are(self):
        for name in MODES:
            with self.subTest(mode=name), mode(name):
                storage = await self.storage()
                self.assertEqual(storage.verified, {0, 2})
                peer, metrics, r, w = await self.pair(storage)
                self.assertEqual(peer._nc is not None, name == "native")
                w.write(message(2) + request(0, 0))
                self.assertEqual(await read_msg(r), (16, struct.pack("!III", 0, 0, BLOCK_SIZE)))
                await peer.set_choking(False)
                self.assertEqual(await read_msg(r), (1, b""))
                w.write(request(0, BLOCK_SIZE) + request(1, 0) + request(2, 0))
                got = [await read_msg(r) for _ in range(3)]
                self.assertEqual([k for k, _ in got], [7, 16, 7])
                self.assertEqual(got[0][1][8:], self.block(0, BLOCK_SIZE))
                self.assertEqual(got[2][1][8:], self.block(2, 0))
                await peer.set_choking(True)
                self.assertEqual(await read_msg(r), (0, b""))
                w.write(request(2, BLOCK_SIZE))
                self.assertEqual(await read_msg(r), (16, struct.pack("!III", 2, BLOCK_SIZE, BLOCK_SIZE)))
                self.assertEqual(metrics.uploaded_bytes, 2 * BLOCK_SIZE)
                # A piece committed later becomes servable.
                storage.write(1, self.data[PIECE:2 * PIECE])
                await peer.set_choking(False)
                await read_msg(r)
                w.write(request(1, BLOCK_SIZE))
                kind, payload = await read_msg(r)
                self.assertEqual((kind, payload[8:]), (7, self.block(1, BLOCK_SIZE)))


    async def test_uploads_interleaved_with_a_fragmented_download(self):
        """REQUESTs answered from data callbacks never disturb PIECE parsing."""
        for name in MODES:
            with self.subTest(mode=name), mode(name):
                storage = await self.storage()
                peer, metrics, r, w = await self.pair(storage, pump=False)
                peer.choked = False
                peer.available_mask = 0b1111
                await peer.set_choking(False)
                w.write(message(2))
                done = {}

                async def on_piece(index, data):
                    done[index] = bytes(data)

                claims = iter([(i, PieceBuffer(self.torrent.piece_size(i))) for i in (1, 3)])
                task = asyncio.create_task(peer.download_stream(
                    lambda: next(claims, None), lambda: 8, on_piece, max_pieces=2))
                self.addCleanup(task.cancel)
                ours = []
                while len(ours) < 3:
                    kind, payload = await read_msg(r)
                    if kind == 6:
                        ours.append(struct.unpack("!III", payload))
                theirs = [(0, 0), (2, BLOCK_SIZE), (0, BLOCK_SIZE), (2, 0)]
                wire = b""
                for i, (ri, ro) in enumerate(theirs):  # the last REQUEST follows the last PIECE
                    wire += request(ri, ro)
                    if i < len(ours):
                        index, offset, length = ours[i]
                        block = self.block(index, offset, length)
                        wire += message(7, struct.pack("!II", index, offset) + block)
                rng = random.Random(name)
                pos = 0
                while pos < len(wire):
                    step = rng.randint(1, 5000)
                    w.write(wire[pos:pos + step])
                    await w.drain()
                    pos += step
                    await asyncio.sleep(0.001)
                await asyncio.wait_for(task, 5)
                # A REQUEST queued behind the final PIECE is left for the
                # connection's ordinary reader, as client.py keeps one running.
                pump = asyncio.create_task(self.pump(peer))
                self.addCleanup(pump.cancel)
                answers = {}
                while len(answers) < len(theirs):
                    kind, payload = await read_msg(r)
                    if kind == 7:
                        answers[struct.unpack("!II", payload[:8])] = payload[8:]
                self.assertEqual(done[1], self.data[PIECE:2 * PIECE])
                self.assertEqual(done[3], self.data[3 * PIECE:])
                for key in theirs:
                    self.assertEqual(answers[key], self.block(*key))
                self.assertEqual(metrics.uploaded_bytes, len(theirs) * BLOCK_SIZE)


class FileSourceCacheTests(unittest.TestCase):
    def test_python_piece_cache_is_bounded_and_returns_exact_blocks(self):
        from cbtorrent import seeder
        with tempfile.TemporaryDirectory() as tmp, native.disabled():
            src = Path(tmp) / "p.bin"
            data = random.Random(3).randbytes(40 * PIECE + 123)
            src.write_bytes(data)
            create(src, Path(tmp) / "t.torrent", piece_length=PIECE)
            torrent = Torrent.load(Path(tmp) / "t.torrent")
            source = FileSource(torrent, src)
            try:
                old = seeder.PIECE_CACHE_BYTES
                seeder.PIECE_CACHE_BYTES = 4 * PIECE
                try:
                    for index in range(len(torrent.hashes)):
                        size = torrent.piece_size(index)
                        for offset in range(0, size, BLOCK_SIZE):
                            length = min(BLOCK_SIZE, size - offset)
                            start = index * PIECE + offset
                            self.assertEqual(source.read(index, offset, length), data[start:start + length])
                        self.assertLessEqual(source._piece_bytes, 4 * PIECE)
                finally:
                    seeder.PIECE_CACHE_BYTES = old
                self.assertEqual(hashlib.sha1(source.read(0, 0, BLOCK_SIZE)).digest(),
                                 hashlib.sha1(data[:BLOCK_SIZE]).digest())
                with self.assertRaises(ValueError):
                    source.read(0, BLOCK_SIZE, BLOCK_SIZE + 1)
            finally:
                source.close()


if __name__ == "__main__":
    unittest.main()
