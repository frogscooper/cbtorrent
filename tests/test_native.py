"""Zig data-plane tests: equivalence with the Python path, safety, and limits.

Skipped when libcbcore is not built. CI builds it and sets
CBTORRENT_NATIVE=require so a missing or stale library fails loudly.
"""
import asyncio
import hashlib
import os
import random
import socket
import struct
import tempfile
import time
import unittest
from pathlib import Path

from cbtorrent import native
from cbtorrent.client import download
from cbtorrent.metainfo import create
from cbtorrent.metrics import Metrics
from cbtorrent.seeder import FileSource, SeedServer
from cbtorrent.storage import Storage
from cbtorrent.wire import BLOCK_SIZE, NativePieceBuffer, Peer, PyPieceBuffer, message

NEEDS_NATIVE = unittest.skipUnless(native.lib is not None, f"native core unavailable: {native.LOAD_ERROR}")


def piece_frame(index, offset, block):
    return struct.pack("!IBII", 9 + len(block), 7, index, offset) + block


def open_fds():
    try:
        return len(os.listdir("/proc/self/fd"))
    except OSError:
        return None


@NEEDS_NATIVE
class NativeUnitTests(unittest.TestCase):
    def test_sha1_matches_hashlib_on_both_kernels(self):
        data = random.Random(1).randbytes(300_000)
        lengths = (0, 1, 55, 56, 63, 64, 65, 119, 120, 127, 128, 16384, 262_144, 300_000)
        try:
            for portable in (False, True):
                native.lib.cb_sha1_force_portable(int(portable))
                for n in lengths:
                    self.assertEqual(native.sha1(data[:n]), hashlib.sha1(data[:n]).digest(), (portable, n))
        finally:
            native.lib.cb_sha1_force_portable(0)

    def test_rc4_matches_python_cipher_across_chunking_and_clone(self):
        from cbtorrent.mse import RC4
        rng = random.Random(8)
        for trial in range(40):
            key = rng.randbytes(rng.choice((1, 5, 16, 20, 64)))
            discard = rng.choice((0, 1024, 3))
            data = rng.randbytes(rng.randrange(0, 20_000))
            with native.disabled():
                reference = RC4(key, discard=discard)
            fast = RC4(key, discard=discard)
            self.assertIsInstance(fast, native.NativeRC4)
            pos, forked = 0, None
            while pos < len(data):
                step = rng.choice((1, 7, 68, 4096, 16397))
                chunk = data[pos:pos + step]
                arg = bytearray(chunk) if trial % 2 else chunk  # bytes and bytearray inputs
                self.assertEqual(fast.crypt(arg), reference.crypt(chunk), (trial, pos))
                if forked is None and pos > 100:
                    forked, forked_ref = fast.clone(), reference.clone()
                pos += step
            if forked is not None:
                tail = rng.randbytes(500)
                self.assertEqual(forked.crypt(tail), forked_ref.crypt(tail))
        self.assertEqual(RC4(b"k").crypt(b""), b"")
        with self.assertRaises(ValueError):
            RC4(b"")

    def test_native_piece_buffer_matches_python_piece_buffer(self):
        rng = random.Random(5)
        size = 5 * BLOCK_SIZE + 1234
        py, nat = PyPieceBuffer(size), NativePieceBuffer(size)
        offsets = [o for o, _ in py.blocks]
        for _ in range(400):
            offset = rng.choice(offsets)
            op = rng.randrange(3)
            if op == 0:
                for buf in (py, nat):
                    buf.in_flight.add(offset)
            elif op == 1:
                for buf in (py, nat):
                    buf.in_flight.discard(offset)
            else:
                length = dict(py.blocks)[offset]
                block = bytes([offset // BLOCK_SIZE + 1]) * length
                self.assertEqual(py.accept(offset, block), nat.accept(offset, block))
            self.assertEqual(py.unrequested_count, nat.unrequested_count)
            self.assertEqual(py.missing_bytes, nat.missing_bytes)
            self.assertEqual(sorted(py.in_flight), sorted(nat.in_flight))
            self.assertEqual(sorted(py.received), sorted(nat.received))
        self.assertEqual(bytes(py.data), bytes(nat.data))
        nat.raced = True
        self.assertTrue(nat.raced and nat.state.raced == 1)


@NEEDS_NATIVE
class NativeStorageTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def _multi(self, sizes=(70_000, 0, 50_000, 33_000), piece_length=32768):
        folder = self.root / "multi"
        (folder / "sub").mkdir(parents=True)
        rng = random.Random(9)
        names = ["a.bin", "empty.bin", "sub/b.bin", "sub/c.bin"]
        for name, size in zip(names, sizes):
            (folder / name).write_bytes(rng.randbytes(size))
        torrent = create(folder, self.root / "multi.torrent", piece_length=piece_length)
        payload = b"".join((folder / "/".join(f.path)).read_bytes() for f in torrent.files)
        return torrent, payload

    def _piece(self, torrent, payload, index):
        start = index * torrent.piece_length
        return payload[start:start + torrent.piece_size(index)]

    def test_unverified_piece_is_never_written(self):
        torrent, payload = self._multi()
        store = Storage(torrent, self.root / "out")
        self.assertIsNotNone(store.native_store)
        try:
            bad = bytearray(self._piece(torrent, payload, 1))
            bad[100] ^= 1
            with self.assertRaises(ValueError):
                store.write(1, bad)
            self.assertNotIn(1, store.verified)
            part = store.part / "a.bin"
            self.assertEqual(part.read_bytes()[torrent.piece_length:2 * torrent.piece_length],
                             bytes(torrent.piece_length))
            store.write(1, self._piece(torrent, payload, 1))
            self.assertIn(1, store.verified)
            self.assertEqual(store.read(1, BLOCK_SIZE, 100),
                             self._piece(torrent, payload, 1)[BLOCK_SIZE:BLOCK_SIZE + 100])
            with self.assertRaises(ValueError):
                store.read(2, 0, 10)  # not verified
        finally:
            store.close()

    def test_resume_rehash_matches_python_and_publishes(self):
        torrent, payload = self._multi()
        out = self.root / "out"
        first = Storage(torrent, out)
        for index in range(0, len(torrent.hashes), 2):
            first.write(index, self._piece(torrent, payload, index))
        first.close()
        with (first.part / "sub" / "b.bin").open("r+b") as fh:  # corrupt one verified piece
            fh.seek(10)
            fh.write(b"\xff\xff")
        resumed = Storage(torrent, out, resume=True)
        native_verified = set(resumed.verified)
        resumed.close()
        with native.disabled():
            python_side = Storage(torrent, out, resume=True)
            python_verified = set(python_side.verified)
            python_side.close()
        self.assertEqual(native_verified, python_verified)
        self.assertLess(len(native_verified), (len(torrent.hashes) + 1) // 2)
        final = Storage(torrent, out, resume=True)
        for index in range(len(torrent.hashes)):
            if index not in final.verified:
                final.write(index, self._piece(torrent, payload, index))
        final.publish()
        final.close()
        published = b"".join((out / "/".join(f.path)).read_bytes() for f in torrent.files)
        self.assertEqual(published, payload)

    def test_swapped_symlink_directory_is_refused(self):
        torrent, payload = self._multi()
        store = Storage(torrent, self.root / "out")
        try:
            outside = self.root / "outside"
            outside.mkdir()
            (outside / "b.bin").write_bytes(b"\0" * 50_000)
            sub = store.part / "sub"
            for child in sub.iterdir():
                child.unlink()
            sub.rmdir()
            sub.symlink_to(outside, target_is_directory=True)
            index = (70_000 + 10) // torrent.piece_length + 1  # lies inside sub/b.bin
            with self.assertRaises(OSError):
                store.write(index, self._piece(torrent, payload, index))
            self.assertEqual((outside / "b.bin").read_bytes(), b"\0" * 50_000)
            self.assertNotIn(index, store.verified)
        finally:
            store.close()

    def test_hard_linked_partial_file_is_refused(self):
        torrent, payload = self._multi()
        store = Storage(torrent, self.root / "out")
        try:
            os.link(store.part / "a.bin", self.root / "alias.bin")
            with self.assertRaises(ValueError):
                store.write(0, self._piece(torrent, payload, 0))
        finally:
            store.close()

    def test_file_source_reports_lowest_corrupt_piece(self):
        src = self.root / "seed.bin"
        src.write_bytes(random.Random(3).randbytes(10 * 16384))
        torrent = create(src, self.root / "seed.torrent", piece_length=16384)
        data = bytearray(src.read_bytes())
        data[7 * 16384 + 5] ^= 1
        data[3 * 16384 + 5] ^= 1
        src.write_bytes(data)
        with self.assertRaisesRegex(ValueError, "piece 3"):
            FileSource(torrent, src)
        src.write_bytes(data[:-1])
        with self.assertRaisesRegex(ValueError, "size does not match"):
            FileSource(torrent, src)


@NEEDS_NATIVE
class NativeConnectionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        src = self.root / "p.bin"
        self.payload = random.Random(4).randbytes(4 * 40_000)
        src.write_bytes(self.payload)
        self.torrent = create(src, self.root / "p.torrent", piece_length=40_000)
        self.loop = asyncio.get_running_loop()
        a, self.remote = socket.socketpair()
        a.setblocking(False)
        self.remote.setblocking(False)
        self.conn = native.NativeConnection(self.loop, a)
        self.peer = Peer(self.conn, self.conn, self.torrent, Metrics(), 2.0)
        self.peer.choked = False
        self.peer.available_mask = (1 << len(self.torrent.hashes)) - 1
        self.addAsyncCleanup(self._close)

    async def _close(self):
        self.conn.close()
        await self.conn.wait_closed()
        self.remote.close()

    async def _requests(self, count):
        data = b""
        while len(data) < 17 * count:
            data += await asyncio.wait_for(self.loop.sock_recv(self.remote, 65536), 2)
        frames = [struct.unpack("!IBIII", data[i:i + 17]) for i in range(0, len(data), 17)]
        self.assertTrue(all(f[0] == 13 and f[1] == 6 for f in frames))
        return [f[2:] for f in frames]

    def _stream(self, indices, done, telemetry=None, window=8):
        claims = iter([(i, NativePieceBuffer(self.torrent.piece_size(i))) for i in indices])

        async def on_piece(index, data):
            done[index] = bytes(data)

        return asyncio.create_task(self.peer.download_stream(
            lambda: next(claims, None), lambda: window, on_piece, on_telemetry=telemetry, max_pieces=2))

    async def test_pipeline_assembles_pieces_and_replays_telemetry(self):
        done, seen = {}, []
        task = self._stream([0, 1], done, telemetry=lambda *a: seen.append(a))
        requested = await self._requests(6)
        self.assertEqual([(r[0], r[1]) for r in requested[:3]], [(0, 0), (0, 16384), (0, 32768)])
        # Answer out of order, all in one burst, with a keep-alive in between.
        wire = b"\0\0\0\0".join(
            piece_frame(i, o, self.payload[i * 40_000 + o:i * 40_000 + o + n]) for i, o, n in reversed(requested))
        await self.loop.sock_sendall(self.remote, wire)
        await asyncio.wait_for(task, 3)
        self.assertEqual(done[0], self.payload[:40_000])
        self.assertEqual(done[1], self.payload[40_000:80_000])
        self.assertEqual(len(seen), 6)
        self.assertTrue(all(rtt is not None and rtt > 0 for _, _, rtt, _, _ in seen))
        self.assertEqual(self.peer.metrics.payload_received_bytes, 80_000)
        self.assertEqual(len(self.peer.pending), 0)

    async def test_unsolicited_block_is_a_protocol_error(self):
        done = {}
        task = self._stream([0], done)
        await self._requests(3)
        await self.loop.sock_sendall(self.remote, piece_frame(2, 0, b"x" * BLOCK_SIZE))
        with self.assertRaisesRegex(ValueError, "unsolicited"):
            await asyncio.wait_for(task, 3)
        self.assertEqual(done, {})

    async def test_wrong_length_block_is_rejected(self):
        task = self._stream([0], {})
        await self._requests(3)
        await self.loop.sock_sendall(self.remote, piece_frame(0, 0, b"x" * 100))
        with self.assertRaisesRegex(ValueError, "incorrectly sized"):
            await asyncio.wait_for(task, 3)

    async def test_oversized_frame_is_rejected_before_buffering(self):
        await self.loop.sock_sendall(self.remote, struct.pack("!I", 50_000_000) + b"\x07")
        with self.assertRaisesRegex(ValueError, "oversized"):
            await asyncio.wait_for(self.peer.receive(), 2)

    async def test_eof_mid_frame_raises_incomplete_read(self):
        await self.loop.sock_sendall(self.remote, struct.pack("!IB", 5, 4) + b"\0\0")
        self.remote.shutdown(socket.SHUT_WR)
        with self.assertRaises(asyncio.IncompleteReadError):
            await asyncio.wait_for(self.peer.receive(), 2)

    async def test_control_messages_and_reject_clear_pending(self):
        self.peer.fast_ext = True
        task = self._stream([0], {})
        requested = await self._requests(3)
        index, offset, length = requested[1]
        await self.loop.sock_sendall(self.remote, message(16, struct.pack("!III", index, offset, length)))
        with self.assertRaisesRegex(ConnectionError, "rejected"):
            await asyncio.wait_for(task, 3)
        self.assertEqual(len(self.peer.pending), 0)

    async def test_cancellation_sends_cancels_and_clears_state(self):
        task = self._stream([0], {})
        requested = await self._requests(3)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        data = await asyncio.wait_for(self.loop.sock_recv(self.remote, 4096), 2)
        cancels = [struct.unpack("!IBIII", data[i:i + 17]) for i in range(0, len(data), 17)]
        self.assertEqual(sorted(c[2:] for c in cancels), sorted(requested))
        self.assertTrue(all(c[1] == 8 for c in cancels))
        self.assertEqual(len(self.peer.pending), 0)

    async def test_write_backpressure_pauses_and_resumes(self):
        chunk = b"z" * 1_000_000
        sent = 0
        while not self.conn.write_paused and sent < 64_000_000:
            self.conn.write(chunk)
            sent += len(chunk)
        self.assertTrue(self.conn.write_paused)
        drained = asyncio.create_task(self.conn.drain())
        await asyncio.sleep(0.05)
        self.assertFalse(drained.done())
        received = 0
        while received < sent:
            try:
                received += len(self.remote.recv(1 << 20))
            except BlockingIOError:
                await asyncio.sleep(0.001)
        await asyncio.wait_for(drained, 2)
        self.assertFalse(self.conn.write_paused)


@NEEDS_NATIVE
class NativeDownloadTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def _torrent(self, size, piece_length, name="d.bin"):
        src = self.root / name
        payload = random.Random(size ^ piece_length).randbytes(size)
        src.write_bytes(payload)
        return src, payload, create(src, self.root / f"{name}.torrent", piece_length=piece_length)

    async def _download(self, torrent, ports, out, **kwargs):
        options = dict(use_trackers=False, use_dht=False, use_pex=False, timeout=5, piece_timeout=20)
        options.update(kwargs)
        return await download(torrent, [("127.0.0.1", p) for p in ports], out, **options)

    async def test_native_and_python_peers_interoperate_both_ways(self):
        src, payload, torrent = self._torrent(3 * 1024 * 1024 + 777, 65536)
        for seed_native, leech_native in ((True, False), (False, True), (True, True)):
            with self.subTest(seed_native=seed_native, leech_native=leech_native):
                with (native.disabled() if not seed_native else _null()):
                    source = FileSource(torrent, src)
                    servers = [SeedServer(torrent, source) for _ in range(2)]
                    ports = [await s.start() for s in servers]
                try:
                    out = self.root / f"out-{seed_native}-{leech_native}.bin"
                    with (native.disabled() if not leech_native else _null()):
                        report = await self._download(torrent, ports, out, concurrency=2)
                    self.assertTrue(report["complete"])
                    self.assertEqual(out.read_bytes(), payload)
                    self.assertEqual(report["hash_failures"], 0)
                finally:
                    for server in servers:
                        await server.close()
                    source.close()

    async def test_encrypted_download_across_native_and_python_rc4(self):
        src, payload, torrent = self._torrent(2 * 1024 * 1024 + 99, 65536, name="mse.bin")
        for seed_native, leech_native in ((True, False), (False, True), (True, True)):
            with self.subTest(seed_native=seed_native, leech_native=leech_native):
                with (native.disabled() if not seed_native else _null()):
                    source = FileSource(torrent, src)
                    server = SeedServer(torrent, source, encryption="require")
                    port = await server.start()
                try:
                    out = self.root / f"mse-{seed_native}-{leech_native}.bin"
                    with (native.disabled() if not leech_native else _null()):
                        report = await self._download(torrent, [port], out, encryption="require")
                    self.assertTrue(report["complete"])
                    self.assertEqual(out.read_bytes(), payload)
                    self.assertEqual(report["hash_failures"], 0)
                finally:
                    await server.close()
                    source.close()

    async def test_corrupt_peer_is_caught_by_native_verification(self):
        from cbtorrent.benchmark import UnreliableSource
        src, payload, torrent = self._torrent(1024 * 1024, 32768)
        source = FileSource(torrent, src)
        bad = SeedServer(torrent, UnreliableSource(source))
        good = SeedServer(torrent, source, rate=4 * 1024 * 1024)
        ports = [await bad.start(), await good.start()]
        try:
            out = self.root / "corrupt-out.bin"
            report = await self._download(torrent, ports, out, concurrency=2)
            self.assertTrue(report["complete"])
            self.assertGreater(report["hash_failures"], 0)
            self.assertEqual(out.read_bytes(), payload)
        finally:
            await bad.close()
            await good.close()
            source.close()

    async def test_cancelled_download_releases_sockets_and_files(self):
        src, _payload, torrent = self._torrent(2 * 1024 * 1024, 65536)
        source = FileSource(torrent, src)
        slow = SeedServer(torrent, source, rate=256 * 1024)
        port = await slow.start()
        await asyncio.sleep(0)
        before = open_fds()
        try:
            out = self.root / "cancel-out.bin"
            task = asyncio.create_task(self._download(torrent, [port], out))
            await asyncio.sleep(0.6)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            for _ in range(50):  # the server side notices the close asynchronously
                await asyncio.sleep(0.02)
                if before is None or open_fds() <= before:
                    break
            if before is not None:
                self.assertLessEqual(open_fds(), before)
            self.assertFalse(out.exists())
        finally:
            await slow.close()
            source.close()

    async def test_abandoned_steal_owner_does_not_restart_piece(self):
        """A stolen piece survives its slow owner being abandoned (parked buffer)."""
        for use_native in (True, False):
            with self.subTest(native=use_native), (native.disabled() if not use_native else _null()):
                src, payload, torrent = self._torrent(1024 * 1024, 1024 * 1024, name=f"steal-{use_native}.bin")
                source = FileSource(torrent, src)
                slow = SeedServer(torrent, source, rate=128 * 1024)
                fast = SeedServer(torrent, source)
                ports = [await slow.start(), await fast.start()]
                try:
                    out = self.root / f"steal-{use_native}.out"
                    started = time.perf_counter()
                    # Before parked buffers this could restart the piece indefinitely.
                    report = await asyncio.wait_for(self._download(
                        torrent, ports, out, endgame=False, concurrency=2, max_connections=4), 15)
                    self.assertTrue(report["complete"])
                    self.assertEqual(out.read_bytes(), payload)
                    self.assertLess(time.perf_counter() - started, 4.5)
                finally:
                    await slow.close()
                    await fast.close()
                    source.close()


class _null:
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class NativeLoaderTests(unittest.TestCase):
    def test_status_reports_mode(self):
        status = native.status()
        self.assertIn("active", status)
        if os.environ.get("CBTORRENT_NATIVE", "").lower() in ("1", "on", "require", "required"):
            self.assertTrue(status["active"])
        with native.disabled():
            self.assertFalse(native.active())


if __name__ == "__main__":
    unittest.main()
