"""Zig data-plane tests: equivalence with the Python path, safety, and limits.

Skipped when libcbcore is not built. CI builds it and sets
CBTORRENT_NATIVE=require so a missing or stale library fails loudly.
"""
import asyncio
import hashlib
import json
import os
import random
import socket
import struct
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

from cbtorrent import native
from cbtorrent.client import download
from cbtorrent.metainfo import create
from cbtorrent.metrics import Metrics
from cbtorrent.seeder import FileSource, SeedServer
from cbtorrent.storage import Storage
from cbtorrent.wire import BLOCK_SIZE, NativePieceBuffer, Peer, PyPieceBuffer, message

NEEDS_NATIVE = unittest.skipUnless(native.lib is not None, f"native core unavailable: {native.LOAD_ERROR}")
NEEDS_REACTOR = unittest.skipUnless(native._REACTOR_MODE, "native I/O reactor disabled")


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
            try:
                sub.symlink_to(outside, target_is_directory=True)
            except OSError as error:
                if os.name == "nt" and getattr(error, "winerror", None) == 1314:
                    self.skipTest("Windows symlink privilege not enabled")
                raise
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

    def _stream(self, indices, done, telemetry=None, window=8, link_stats=None):
        claims = iter([(i, NativePieceBuffer(self.torrent.piece_size(i))) for i in indices])

        async def on_piece(index, data):
            done[index] = bytes(data)

        return asyncio.create_task(self.peer.download_stream(
            lambda: next(claims, None), lambda: window, on_piece, on_telemetry=telemetry,
            on_link_stats=link_stats, max_pieces=2))

    async def test_pipeline_assembles_pieces_and_replays_telemetry(self):
        done, seen = {}, []
        task = self._stream([0, 1], done,
                            link_stats=lambda stats, now: seen.append((stats.blocks, stats.bytes)))
        requested = await self._requests(6)
        self.assertEqual([(r[0], r[1]) for r in requested[:3]], [(0, 0), (0, 16384), (0, 32768)])
        # Answer out of order, all in one burst, with a keep-alive in between.
        wire = b"\0\0\0\0".join(
            piece_frame(i, o, self.payload[i * 40_000 + o:i * 40_000 + o + n]) for i, o, n in reversed(requested))
        await self.loop.sock_sendall(self.remote, wire)
        await asyncio.wait_for(task, 3)
        self.assertEqual(done[0], self.payload[:40_000])
        self.assertEqual(done[1], self.payload[40_000:80_000])
        # Native telemetry arrives as drain aggregates, not one event per block.
        self.assertTrue(seen)
        self.assertEqual(sum(blocks for blocks, _ in seen), 6)
        self.assertEqual(sum(size for _, size in seen), 80_000)
        self.assertEqual(self.peer.metrics.payload_received_bytes, 80_000)
        self.assertEqual(len(self.peer.pending), 0)

    async def test_drain_summary_matches_python_telemetry_and_real_counters(self):
        from cbtorrent.neural import PeerTelemetry
        buf = NativePieceBuffer(self.torrent.piece_size(0))
        self.conn.slot_add(0, buf, False)
        self.conn.link_start()
        self.conn.refill(8, True, 0.0, True)   # choked: one choke event
        self.conn.kick()
        requested = await self._requests(3)
        self.conn.refill(8, True, 0.0, True)   # still choked: no new event
        self.conn.refill(8, False, 0.0, True)  # unchoked: one unchoke event
        ref = PeerTelemetry()
        ref.start_stream(0.0)
        for i, ((piece, offset, length), now) in enumerate(zip(requested, (0.11, 0.27, 0.40))):
            block = self.payload[offset:offset + length]
            await self.loop.sock_sendall(self.remote, piece_frame(piece, offset, block))
            await asyncio.sleep(0.01)
            events, _status, nbytes, stats = self.conn.drain_pieces(8, now)
            self.assertGreater(nbytes, 0)
            ref.record_block(length, max(1e-5, now), 3 - i - 1, now)
            self.assertEqual(stats.blocks, 1)
            self.assertEqual(stats.pending, 3 - i - 1)
            self.assertAlmostEqual(stats.min_rtt, ref.min_rtt, places=9)
            self.assertAlmostEqual(stats.ewma_rtt, ref.ewma_rtt, places=9)
            self.assertAlmostEqual(stats.jitter, ref.jitter, places=9)
            if ref.drain_rate is not None:
                self.assertAlmostEqual(stats.drain_rate, ref.drain_rate, places=9)
                self.assertAlmostEqual(stats.short_rate, ref.short_rate, places=9)
            # Only the final block completes the piece, so only it emits an event.
            self.assertEqual(len(events), 1 if i == 2 else 0)
            if events:
                self.assertEqual(events[0][3] & native.EV_SUMMARIZED, native.EV_SUMMARIZED)
                self.assertEqual(events[0][3] & native.EV_COMPLETE, native.EV_COMPLETE)
        self.assertEqual(stats.requests, 3)
        self.assertEqual(stats.max_pending, 3)
        self.assertEqual(stats.choke_events, 1)
        self.assertEqual(stats.unchoke_events, 1)
        self.assertEqual(stats.blocks_seen, 3)

    def test_native_flownet_matches_python_numerically(self):
        from cbtorrent.neural import OnlineFlowNet
        net_zig = OnlineFlowNet(seed=2026)
        self.assertIsNotNone(net_zig._native)
        with native.disabled():
            net_py = OnlineFlowNet(seed=2026)
        self.assertIsNone(net_py._native)

        rng = random.Random(42)
        win_init = [rng.uniform(-0.3, 0.3) for _ in range(13)]
        haz_init = [rng.uniform(-0.3, 0.3) for _ in range(13)]
        net_zig.set_linear_priors(win_init, haz_init)
        net_py.set_linear_priors(win_init, haz_init)

        for step in range(100):
            x = [rng.uniform(-1.5, 1.5) for _ in range(12)]
            df_z, phi_z = net_zig.predict_rate_fast(x)
            df_p, phi_p = net_py.predict_rate_fast(x)
            self.assertAlmostEqual(df_z, df_p, places=10)
            for a, b in zip(phi_z, phi_p):
                self.assertAlmostEqual(a, b, places=10)

            dr_z, sig_z, _ = net_zig.predict_rate_residual(x)
            dr_p, sig_p, _ = net_py.predict_rate_residual(x)
            self.assertAlmostEqual(dr_z, dr_p, places=10)
            self.assertAlmostEqual(sig_z, sig_p, places=10)

            self.assertAlmostEqual(net_zig.predict_window_multiplier(phi_z),
                                   net_py.predict_window_multiplier(phi_p), places=10)
            self.assertAlmostEqual(net_zig.predict_hazard(phi_z),
                                   net_py.predict_hazard(phi_p), places=10)

            target = rng.uniform(-1.2, 1.2)
            weight = rng.uniform(0.25, 4.0)
            self.assertAlmostEqual(net_zig.update_rate(x, target, weight),
                                   net_py.update_rate(x, target, weight), places=10)
            qi, util, rg = rng.uniform(0.0, 1.0), rng.uniform(0.0, 1.0), rng.uniform(-0.2, 0.3)
            net_zig.update_window(phi_z, qi, util, rg)
            net_py.update_window(phi_p, qi, util, rg)
            stalled = (step % 7 == 0)
            self.assertAlmostEqual(net_zig.update_hazard(phi_z, stalled),
                                   net_py.update_hazard(phi_p, stalled), places=10)
        wz, hz = net_zig.get_linear_priors()
        wp, hp = net_py.get_linear_priors()
        for a, b in zip(wz, wp):
            self.assertAlmostEqual(a, b, places=10)
        for a, b in zip(hz, hp):
            self.assertAlmostEqual(a, b, places=10)
        self.assertEqual(net_zig.updates, net_py.updates)
        self.assertEqual(net_zig.hazard_updates, net_py.hazard_updates)
        self.assertAlmostEqual(net_zig.ema_abs_error, net_py.ema_abs_error, places=10)

    async def test_drain_updates_piece_last_progress_even_when_not_raced(self):
        buf = NativePieceBuffer(2 * BLOCK_SIZE)
        buf.last_progress = 1.0
        self.assertFalse(buf.raced)
        slot = self.conn.slot_add(0, buf, False)
        self.conn.refill(4, False, 5.0, True)
        self.conn.kick()
        await self._requests(2)
        await self.loop.sock_sendall(self.remote, piece_frame(0, 0, b"a" * BLOCK_SIZE))
        while self.conn.buffered < 4 + 9 + BLOCK_SIZE:
            await asyncio.sleep(0.005)
        events, status, _nbytes, stats = self.conn.drain_pieces(8, 12.5)
        self.assertEqual(stats.blocks, 1)
        self.assertEqual(len(events), 0)
        self.assertAlmostEqual(buf.last_progress, 12.5, places=6)
        self.conn.slot_remove(slot)

    async def test_fast_low_rtt_peer_scales_pipeline_window_while_slow_stays_tight(self):
        from cbtorrent.neural import FlowNetPolicy
        policy = FlowNetPolicy()
        fast_peer = ("127.0.0.1", 6881)
        slow_peer = ("127.0.0.1", 6882)
        st_fast = policy._state(fast_peer)
        st_fast.min_rtt = 0.0005
        st_fast.ewma_rtt = 0.0005
        st_fast.drain_rate = 80 * 1024 * 1024
        st_fast.verified_rate = 80 * 1024 * 1024
        st_fast.verified_samples = 4
        st_fast.blocks_seen = 64
        st_slow = policy._state(slow_peer)
        st_slow.min_rtt = 0.002
        st_slow.ewma_rtt = 0.002
        st_slow.drain_rate = 512 * 1024
        st_slow.verified_rate = 512 * 1024
        st_slow.verified_samples = 4
        st_slow.blocks_seen = 64
        self.assertGreaterEqual(policy.pipeline_for(fast_peer), 16)
        self.assertLessEqual(policy.pipeline_for(slow_peer), 6)
        # Snubbed fast peer drops back to bare min_rtt immediately.
        st_fast.snubbed = 2
        st_fast.cached_window = None
        self.assertLess(policy.pipeline_for(fast_peer), 16)

    async def test_fused_step_drains_refills_and_flushes_in_one_call(self):
        b0 = NativePieceBuffer(2 * BLOCK_SIZE)
        b1 = NativePieceBuffer(2 * BLOCK_SIZE)
        s0 = self.conn.slot_add(0, b0, False)
        s1 = self.conn.slot_add(1, b1, False)
        # First step refills b0 + b1 (4 blocks) and flushes.
        events, res = self.conn.step(4, False, 1.0, True, 32)
        self.assertEqual(len(events), 0)
        self.assertEqual(res.sent_bytes, 4 * 17)
        self.assertEqual(res.drain_status, native.DRAIN_NEED_DATA)
        self.assertEqual(res.need_bytes, 4)
        await self._requests(4)
        # Deliver both blocks of piece 0.
        await self.loop.sock_sendall(self.remote, piece_frame(0, 0, b"a" * BLOCK_SIZE))
        await self.loop.sock_sendall(self.remote, piece_frame(0, BLOCK_SIZE, b"b" * BLOCK_SIZE))
        while self.conn.buffered < 2 * (4 + 9 + BLOCK_SIZE):
            await asyncio.sleep(0.005)
        events, res = self.conn.step(4, False, 2.0, True, 32)
        self.assertEqual(res.drain_status, native.DRAIN_COMPLETE)
        self.assertEqual(res.stats.blocks, 2)
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0][0], 0)
        self.assertTrue(events[0][3] & native.EV_COMPLETE)
        self.conn.slot_remove(s0)
        self.conn.slot_remove(s1)

    async def test_async_store_submit_write_verifies_and_rejects_corrupt(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            src = root / "src.bin"
            payload = b"A" * 32768 + b"B" * 32768
            src.write_bytes(payload)
            torrent = create(src, root / "t.torrent", piece_length=32768)
            out = root / "out.bin"
            storage = Storage(torrent, out)
            try:
                results = {}
                done = asyncio.Event()

                def on_done(idx, rc):
                    results[idx] = rc
                    if len(results) == 2:
                        done.set()

                storage.submit_native_write(0, payload[:32768], on_done)
                storage.submit_native_write(1, b"X" * 32768, on_done)
                await asyncio.wait_for(done.wait(), 5)
                self.assertEqual(results[0], 0)
                self.assertEqual(results[1], 1)
                self.assertIn(0, storage.verified)
                self.assertNotIn(1, storage.verified)
            finally:
                storage.close()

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
class NativeReactorTests(unittest.IsolatedAsyncioTestCase):
    """The dedicated Zig I/O reactor thread: wakeups, EOF, and cleanup."""

    async def asyncSetUp(self):
        self.loop = asyncio.get_running_loop()
        self.conns = []
        self.remotes = []

    async def asyncTearDown(self):
        for conn in self.conns:
            conn.close()
            try:
                await asyncio.wait_for(conn.wait_closed(), 2)
            except (asyncio.TimeoutError, OSError):
                pass
        for sock in self.remotes:
            try:
                sock.close()
            except OSError:
                pass

    def _pair(self):
        a, b = socket.socketpair()
        a.setblocking(False)
        b.setblocking(False)
        conn = native.NativeConnection(self.loop, a)
        self.conns.append(conn)
        self.remotes.append(b)
        return conn, b

    @NEEDS_REACTOR
    async def test_wakes_only_when_read_want_is_buffered(self):
        conn, remote = self._pair()
        self.assertIsNotNone(conn._reactor)
        task = asyncio.create_task(conn.readexactly(10))
        await asyncio.sleep(0)
        await self.loop.sock_sendall(remote, b"abcd")
        await asyncio.sleep(0.1)
        self.assertFalse(task.done())  # below want: no Python wakeup
        await self.loop.sock_sendall(remote, b"efghij")
        self.assertEqual(await asyncio.wait_for(task, 2), b"abcdefghij")

    @NEEDS_REACTOR
    async def test_eof_wakes_a_waiting_reader(self):
        conn, remote = self._pair()
        task = asyncio.create_task(conn.read())
        await asyncio.sleep(0)
        remote.shutdown(socket.SHUT_WR)
        self.assertEqual(await asyncio.wait_for(task, 2), b"")
        self.assertTrue(conn.at_eof())

    @NEEDS_REACTOR
    async def test_high_water_pauses_then_resumes_reading(self):
        conn, remote = self._pair()
        payload = random.Random(17).randbytes(5 * 1024 * 1024)
        writer = asyncio.create_task(self.loop.sock_sendall(remote, payload))
        for _ in range(500):
            await asyncio.sleep(0.01)
            if not conn._reading:
                break
        self.assertFalse(conn._reading)  # reactor hit READ_HIGH_WATER
        self.assertGreater(conn.buffered, native.READ_LOW_WATER)

        got = bytearray()
        while len(got) < len(payload):
            n = conn.buffered
            if n:
                got += conn.take(n)
            else:
                await asyncio.sleep(0.005)
        await asyncio.wait_for(writer, 5)
        self.assertEqual(bytes(got), payload)
        self.assertTrue(conn._reading)

    @NEEDS_REACTOR
    async def test_cancellation_and_close_release_reactor_fds(self):
        before = open_fds()
        conn, remote = self._pair()
        self.assertIsNotNone(conn._reactor)
        task = asyncio.create_task(conn.read())
        await asyncio.sleep(0.01)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        conn.close()
        await asyncio.wait_for(conn.wait_closed(), 2)
        remote.close()
        self.assertIsNone(conn._reactor)
        for _ in range(100):
            await asyncio.sleep(0.01)
            if before is None or open_fds() <= before:
                break
        if before is not None:
            self.assertLessEqual(open_fds(), before)

    async def test_direct_reader_still_works_when_reactor_disabled(self):
        from unittest import mock
        with mock.patch.object(native, "_REACTOR_MODE", False):
            conn, remote = self._pair()
        self.assertIsNone(conn._reactor)
        await self.loop.sock_sendall(remote, b"hello")
        self.assertEqual(await asyncio.wait_for(conn.readexactly(5), 2), b"hello")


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
        options = dict(use_trackers=False, use_dht=False, use_pex=False, use_lsd=False,
                       port_mapping=False, listen_host="127.0.0.1", timeout=5, piece_timeout=20)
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


REPO_ROOT = Path(__file__).resolve().parent.parent

# A pure-Python peer in its own process: the CBTORRENT_NATIVE switch is global
# per process, so an in-process "Python" peer would share the native flag.
_PY_SEEDER = r"""
import asyncio, sys
from pathlib import Path
from cbtorrent import native
from cbtorrent.metainfo import Torrent
from cbtorrent.seeder import FileSource, SeedServer
assert not native.active()
async def main(tpath, src, encryption):
    torrent = Torrent.load(Path(tpath)); source = FileSource(torrent, Path(src))
    server = SeedServer(torrent, source, encryption=encryption)
    print(await server.start(), flush=True)
    await asyncio.get_running_loop().run_in_executor(None, sys.stdin.read)
asyncio.run(main(*sys.argv[1:]))
"""

_PY_LEECHER = r"""
import asyncio, json, sys
from pathlib import Path
from cbtorrent import native
from cbtorrent.client import download
from cbtorrent.metainfo import Torrent
assert not native.active()
tpath, out, port, encryption = sys.argv[1:]
report = asyncio.run(download(Torrent.load(Path(tpath)), [("127.0.0.1", int(port))], Path(out),
                              use_trackers=False, use_dht=False, use_pex=False, use_lsd=False,
                              port_mapping=False, listen_host="127.0.0.1", timeout=5,
                              piece_timeout=20, encryption=encryption))
print(json.dumps(dict(complete=report["complete"], hash_failures=report["hash_failures"])))
"""


def _python_env():
    return dict(os.environ, PYTHONPATH=str(REPO_ROOT), CBTORRENT_NATIVE="off")


class _NativeCipherSpy:
    """Counts native cipher attachments, native streams, and Python MSE wrappers."""

    def __init__(self, case):
        from unittest import mock
        from cbtorrent import mse
        self.attached = []
        self.native_streams = []
        set_ciphers = native.NativeConnection.set_ciphers
        stream_native = Peer._download_stream_native

        def spy_set(conn, rx, tx):
            self.attached.append((rx is not None, tx is not None))
            return set_ciphers(conn, rx, tx)

        async def spy_stream(peer, *args, **kwargs):
            self.native_streams.append(peer._nc is not None)
            return await stream_native(peer, *args, **kwargs)

        self.readers = mock.patch.object(mse, "_BufferedStreamReader", wraps=mse._BufferedStreamReader)
        self.writers = mock.patch.object(mse, "_EncryptedStreamWriter", wraps=mse._EncryptedStreamWriter)
        for patcher in (mock.patch.object(native.NativeConnection, "set_ciphers", spy_set),
                        mock.patch.object(Peer, "_download_stream_native", spy_stream)):
            patcher.start()
            case.addCleanup(patcher.stop)
        self.reader_wrappers = self.readers.start()
        case.addCleanup(self.readers.stop)
        self.writer_wrappers = self.writers.start()
        case.addCleanup(self.writers.stop)


@NEEDS_NATIVE
class NativeMseTests(unittest.IsolatedAsyncioTestCase):
    """MSE/PE over a NativeConnection: the core ciphers in place after the handshake."""

    INFO_HASH = bytes(range(20))

    async def asyncSetUp(self):
        self.loop = asyncio.get_running_loop()
        self.assertTrue(native.active())

    async def _pair(self):
        a, b = socket.socketpair()
        a.setblocking(False)
        b.setblocking(False)
        conn = native.NativeConnection(self.loop, a)
        reader, writer = await asyncio.open_connection(sock=b)

        async def close():
            conn.close()
            await conn.wait_closed()
            writer.close()
            try:
                await writer.wait_closed()
            except OSError:
                pass
        self.addAsyncCleanup(close)
        return conn, reader, writer

    async def _exchange(self, conn, py_reader, py_writer, sent_first: bytes):
        """Check the Python side's post-handshake bytes reach the core in order,
        then send a long native stream (several write sizes) back."""
        got = await asyncio.wait_for(conn.readexactly(len(sent_first)), 5)
        self.assertEqual(got, sent_first)
        more = random.Random(7).randbytes(700_000)
        py_writer.write(more)
        self.assertEqual(await asyncio.wait_for(conn.readexactly(len(more)), 5), more)
        reply = random.Random(8).randbytes(500_000)
        for i in range(0, len(reply), 30_011):
            conn.write(reply[i:i + 30_011])
            await conn.drain()
        self.assertEqual(await asyncio.wait_for(py_reader.readexactly(len(reply)), 5), reply)

    async def test_initiator_attaches_ciphers_after_read_ahead(self):
        from cbtorrent import mse
        for provide in (mse.CRYPTO_RC4, mse.CRYPTO_PLAINTEXT):
            with self.subTest(provide=provide):
                conn, reader, writer = await self._pair()
                payload = random.Random(provide).randbytes(300_000)
                tails = []
                finish = mse._native_finish

                def spy(c, dec, enc, plain, tail):
                    tails.append((len(tail), c.buffered))
                    return finish(c, dec, enc, plain, tail)

                async def responder():
                    r, w, sel, _s, _r = await mse.handshake_responder(
                        reader, writer, self.INFO_HASH, allowed_crypto=provide)
                    w.write(payload)  # right behind step 4: read ahead by the initiator
                    return r, w, sel

                from unittest import mock
                with mock.patch.object(mse, "_native_finish", spy):
                    (r, w, sel), (nr, nw, nsel, _s, _r) = await asyncio.wait_for(asyncio.gather(
                        responder(), mse.handshake_initiator(conn, conn, self.INFO_HASH, crypto_provide=provide)), 5)
                self.assertEqual(sel, provide)
                self.assertEqual(nsel, provide)
                self.assertIs(nr, conn)
                self.assertIs(nw, conn)
                self.assertEqual(len(tails), 1)
                if os.name != "nt":
                    # Windows loopback often delivers the handshake response and
                    # the payload in separate segments, so read-ahead is timing
                    # dependent there; the exchange below still checks the result.
                    self.assertGreater(sum(tails[0]), 0)  # bytes read ahead at attach
                await self._exchange(conn, r, w, payload)

    async def _initiator_with_ia(self, reader, writer, ia: bytes, extra: bytes, provide):
        """A minimal initiator that sends an initial payload (IA) and then more
        bytes in the same write, like libtorrent sending its handshake in IA."""
        from hashlib import sha1
        from cbtorrent import mse
        priv, pub = mse._dh_keypair()
        writer.write(pub + b"\x01\x02")
        pub_b = await reader.readexactly(mse.DH_KEY_LEN)
        secret = mse._dh_secret(priv, pub_b)
        h = self.INFO_HASH
        enc = mse.RC4(sha1(b"keyA" + secret + h).digest())
        dec = mse.RC4(sha1(b"keyB" + secret + h).digest())
        req23 = mse._xor20(sha1(b"req2" + h).digest(), sha1(b"req3" + secret).digest())
        inner = mse.VC + struct.pack("!IH", provide, 3) + b"\0\0\0" + struct.pack("!H", len(ia)) + ia
        head = sha1(b"req1" + secret).digest() + req23 + enc.crypt(inner)
        rest = enc.crypt(extra) if provide == mse.CRYPTO_RC4 else extra
        writer.write(head + rest)
        buf = bytearray()
        await mse._sync_on_marker(reader, buf, dec.clone().crypt(mse.VC), mse.MAX_PAD_LEN)
        dec.crypt(mse.VC)
        sel, pad = struct.unpack("!IH", dec.crypt(await mse._read_exact_buf(reader, buf, 6)))
        self.assertEqual(sel, provide)
        dec.crypt(await mse._read_exact_buf(reader, buf, pad))
        if provide == mse.CRYPTO_RC4:
            return (mse._BufferedStreamReader(reader, cipher=dec, prefix=bytes(buf)),
                    mse._EncryptedStreamWriter(writer, enc))
        return mse._BufferedStreamReader(reader, prefix=bytes(buf)), writer

    async def test_responder_puts_initial_payload_and_read_ahead_first(self):
        from cbtorrent import mse
        for provide in (mse.CRYPTO_RC4, mse.CRYPTO_PLAINTEXT):
            with self.subTest(provide=provide):
                conn, reader, writer = await self._pair()
                ia = b"\x13BitTorrent protocol" + bytes(48)
                extra = random.Random(provide + 10).randbytes(200_000)
                (r, w), (nr, nw, sel, _s, _r) = await asyncio.wait_for(asyncio.gather(
                    self._initiator_with_ia(reader, writer, ia, extra, provide),
                    mse.handshake_responder(conn, conn, self.INFO_HASH, allowed_crypto=provide)), 5)
                self.assertEqual(sel, provide)
                self.assertIs(nr, conn)
                self.assertIs(nw, conn)
                await self._exchange(conn, r, w, ia + extra)

    async def test_accept_stream_returns_plaintext_prefix_to_core(self):
        from cbtorrent import mse
        conn, _reader, writer = await self._pair()
        hello = mse.PROTOCOL_PREFIX + bytes(48) + b"after"
        writer.write(hello)
        r, w, encrypted, _s, _r = await mse.accept_stream(conn, conn, self.INFO_HASH, encryption="auto")
        self.assertFalse(encrypted)
        self.assertIs(r, conn)
        self.assertEqual(await conn.readexactly(len(hello)), hello)

    async def test_native_cipher_matches_python_wrapper_stream(self):
        """The same handshake transcript decrypts identically on both paths."""
        from cbtorrent import mse
        streams = {}
        for use_native_cipher in (True, False):
            conn, reader, writer = await self._pair()
            payload = random.Random(3).randbytes(120_000)

            async def responder():
                r, w, _sel, _s, _r = await mse.handshake_responder(reader, writer, self.INFO_HASH)
                w.write(payload)
                return r, w

            from unittest import mock
            patch = (_null() if use_native_cipher
                     else mock.patch.object(mse, "_native_stream", lambda *_: False))
            with patch:
                (r, w), (nr, _nw, _sel, _s, _r) = await asyncio.wait_for(asyncio.gather(
                    responder(), mse.handshake_initiator(conn, conn, self.INFO_HASH)), 5)
            self.assertEqual(nr is conn, use_native_cipher)
            streams[use_native_cipher] = await asyncio.wait_for(nr.readexactly(len(payload)), 5)
        self.assertEqual(streams[True], streams[False])
        self.assertEqual(streams[True], payload)


@NEEDS_NATIVE
class NativeMseDownloadTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.assertTrue(native.active())
        size = 2 * 1024 * 1024 + 4321
        self.payload = random.Random(21).randbytes(size)
        self.src = self.root / "enc.bin"
        self.src.write_bytes(self.payload)
        self.torrent_path = self.root / "enc.torrent"
        self.torrent = create(self.src, self.torrent_path, piece_length=65536)

    async def _download(self, ports, out, **kwargs):
        options = dict(use_trackers=False, use_dht=False, use_pex=False, use_lsd=False,
                       port_mapping=False, listen_host="127.0.0.1", timeout=5, piece_timeout=20)
        options.update(kwargs)
        return await download(self.torrent, [("127.0.0.1", p) for p in ports], out, **options)

    async def _python_seeder(self, encryption):
        proc = await asyncio.create_subprocess_exec(
            sys.executable, "-c", _PY_SEEDER, str(self.torrent_path), str(self.src), encryption,
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, env=_python_env())

        async def stop():
            proc.stdin.close()
            try:
                await asyncio.wait_for(proc.wait(), 10)
            except TimeoutError:
                proc.kill()
                await proc.wait()
        self.addAsyncCleanup(stop)
        line = await asyncio.wait_for(proc.stdout.readline(), 20)
        return int(line)

    async def _python_leecher(self, port, out, encryption):
        proc = await asyncio.create_subprocess_exec(
            sys.executable, "-c", _PY_LEECHER, str(self.torrent_path), str(out), str(port), encryption,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE, env=_python_env())
        stdout, stderr = await asyncio.wait_for(proc.communicate(), 60)
        self.assertEqual(proc.returncode, 0, stderr.decode()[-2000:])
        return json.loads(stdout.decode().strip().splitlines()[-1])

    async def _native_seeder(self, encryption, source=None):
        source = source or FileSource(self.torrent, self.src)
        server = SeedServer(self.torrent, source, encryption=encryption)
        port = await server.start()

        async def stop():
            await server.close()
            if hasattr(source, "close"):
                source.close()
        self.addAsyncCleanup(stop)
        return port

    def _assert_native_cipher(self, spy, *, leecher):
        self.assertTrue(spy.attached, "no native cipher was attached")
        self.assertTrue(all(rx and tx for rx, tx in spy.attached))
        spy.reader_wrappers.assert_not_called()
        spy.writer_wrappers.assert_not_called()
        if leecher:
            self.assertTrue(spy.native_streams)
            self.assertTrue(all(spy.native_streams))

    async def test_native_to_native_encrypted_download(self):
        for seed_mode, leech_mode in (("require", "require"), ("auto", "require"), ("require", "auto")):
            with self.subTest(seed=seed_mode, leech=leech_mode):
                spy = _NativeCipherSpy(self)
                port = await self._native_seeder(seed_mode)
                out = self.root / f"nn-{seed_mode}-{leech_mode}.bin"
                report = await self._download([port], out, encryption=leech_mode)
                self.assertTrue(report["complete"])
                self.assertEqual(out.read_bytes(), self.payload)
                self.assertEqual(report["hash_failures"], 0)
                self._assert_native_cipher(spy, leecher=True)
                # Both ends of the connection attached ciphers.
                self.assertGreaterEqual(len(spy.attached), 2)

    async def test_python_seeder_to_native_leecher(self):
        for seed_mode, leech_mode in (("require", "require"), ("require", "auto"), ("auto", "require")):
            with self.subTest(seed=seed_mode, leech=leech_mode):
                spy = _NativeCipherSpy(self)
                port = await self._python_seeder(seed_mode)
                out = self.root / f"pn-{seed_mode}-{leech_mode}.bin"
                report = await self._download([port], out, encryption=leech_mode)
                self.assertTrue(report["complete"])
                self.assertEqual(out.read_bytes(), self.payload)
                self.assertEqual(report["hash_failures"], 0)
                self._assert_native_cipher(spy, leecher=True)

    async def test_native_seeder_to_python_leecher(self):
        for seed_mode, leech_mode in (("require", "require"), ("require", "auto"), ("auto", "require")):
            with self.subTest(seed=seed_mode, leech=leech_mode):
                spy = _NativeCipherSpy(self)
                port = await self._native_seeder(seed_mode)
                out = self.root / f"np-{seed_mode}-{leech_mode}.bin"
                result = await self._python_leecher(port, out, leech_mode)
                self.assertTrue(result["complete"])
                self.assertEqual(result["hash_failures"], 0)
                self.assertEqual(out.read_bytes(), self.payload)
                self._assert_native_cipher(spy, leecher=False)

    async def test_corrupt_encrypted_peer_is_caught(self):
        from cbtorrent.benchmark import UnreliableSource
        spy = _NativeCipherSpy(self)
        source = FileSource(self.torrent, self.src)
        self.addCleanup(source.close)
        # The corrupting seeder has no native store: its blocks go through write().
        bad = await self._native_seeder("require", UnreliableSource(source))
        good = SeedServer(self.torrent, source, rate=4 * 1024 * 1024, encryption="require")
        good_port = await good.start()
        self.addAsyncCleanup(good.close)
        out = self.root / "corrupt-enc.bin"
        report = await self._download([bad, good_port], out, concurrency=2, encryption="require")
        self.assertTrue(report["complete"])
        self.assertGreater(report["hash_failures"], 0)
        self.assertEqual(out.read_bytes(), self.payload)
        self._assert_native_cipher(spy, leecher=True)

    async def test_cancelled_encrypted_download_releases_fds(self):
        source = FileSource(self.torrent, self.src)
        slow = SeedServer(self.torrent, source, rate=256 * 1024, encryption="require")
        port = await slow.start()
        self.addAsyncCleanup(slow.close)
        self.addCleanup(source.close)
        await asyncio.sleep(0)
        before = open_fds()
        out = self.root / "cancel-enc.bin"
        task = asyncio.create_task(self._download([port], out, encryption="require"))
        await asyncio.sleep(0.6)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        for _ in range(50):
            await asyncio.sleep(0.02)
            if before is None or open_fds() <= before:
                break
        if before is not None:
            self.assertLessEqual(open_fds(), before)
        self.assertFalse(out.exists())


class _null:
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


@NEEDS_NATIVE
class NativeSocketPollerTests(unittest.IsolatedAsyncioTestCase):
    """Exercise the _SocketPoller readiness bridge used on Windows ProactorEventLoop."""

    async def test_download_through_socket_poller_bridge(self):
        from unittest import mock

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            payload = random.Random(42).randbytes(256 * 1024 + 321)
            src = root / "poller.bin"
            src.write_bytes(payload)
            torrent = create(src, root / "poller.torrent", piece_length=32768)
            loop = asyncio.get_running_loop()
            poller = native._SocketPoller(loop)
            with mock.patch.object(native, "_io_watcher", return_value=poller):
                source = FileSource(torrent, src)
                server = SeedServer(torrent, source)
                port = await server.start()
                try:
                    out = root / "out.bin"
                    report = await download(
                        torrent, [("127.0.0.1", port)], out,
                        use_trackers=False, use_dht=False, use_pex=False, use_lsd=False,
                        port_mapping=False, listen_host="127.0.0.1",
                        concurrency=2, max_connections=2, timeout=10.0,
                    )
                    self.assertTrue(report["complete"])
                    self.assertTrue(report["native_core"])
                    self.assertEqual(out.read_bytes(), payload)
                finally:
                    await server.close()
                    source.close()


class NativeLoaderTests(unittest.TestCase):
    def test_status_reports_mode(self):
        status = native.status()
        self.assertIn("active", status)
        if os.environ.get("CBTORRENT_NATIVE", "").lower() in ("1", "on", "require", "required"):
            self.assertTrue(status["active"])
        with native.disabled():
            self.assertFalse(native.active())

    def test_wheel_builder_packs_windows_dll_and_valid_record(self):
        import base64
        import zipfile
        from unittest import mock

        fake_dll = b"MZ" + b"\x00" * 62

        def fake_run(cmd, cwd=None, check=False):
            prefix = Path(cmd[cmd.index("--prefix") + 1])
            (prefix / "bin").mkdir(parents=True, exist_ok=True)
            (prefix / "bin" / "cbcore.dll").write_bytes(fake_dll)

        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch.object(native, "_find_zig", return_value="zig"), \
                 mock.patch.object(native.subprocess, "run", side_effect=fake_run):
                whl = native.build_wheel("win_amd64", out_dir=tmp)
            self.assertTrue(whl.name.endswith("-py3-none-win_amd64.whl"))
            with zipfile.ZipFile(whl) as zf:
                names = set(zf.namelist())
                self.assertIn("cbtorrent/_native/cbcore.dll", names)
                self.assertEqual(zf.read("cbtorrent/_native/cbcore.dll"), fake_dll)
                self.assertFalse(any(n.endswith((".so", ".dylib")) for n in names))
                wheel_files = [n for n in names if n.endswith(".dist-info/WHEEL")]
                self.assertEqual(len(wheel_files), 1)
                wheel_text = zf.read(wheel_files[0]).decode("utf-8")
                self.assertIn("Tag: py3-none-win_amd64", wheel_text)
                self.assertIn("Root-Is-Purelib: false", wheel_text)
                record_path = wheel_files[0].replace("/WHEEL", "/RECORD")
                for line in zf.read(record_path).decode("utf-8").splitlines():
                    arcname, digest_field, size_field = line.split(",")
                    if arcname == record_path:
                        self.assertEqual((digest_field, size_field), ("", ""))
                        continue
                    raw = zf.read(arcname)
                    expected = "sha256=" + base64.urlsafe_b64encode(
                        hashlib.sha256(raw).digest()
                    ).rstrip(b"=").decode("ascii")
                    self.assertEqual(digest_field, expected, arcname)
                    self.assertEqual(int(size_field), len(raw), arcname)


@unittest.skipUnless(native.active(), "native core not built")
class Tier2NativeDataPlaneTests(unittest.IsolatedAsyncioTestCase):
    async def test_streaming_sha1_out_of_order_reset_and_prehashed_store(self):
        payload = random.Random(123).randbytes(3 * BLOCK_SIZE + 777)
        want = hashlib.sha1(payload).digest()
        buf = NativePieceBuffer(len(payload))
        # Deliver blocks out of order: 2, 0, 3, 1.
        for bi in (2, 0, 3, 1):
            off = bi * BLOCK_SIZE
            chunk = payload[off:off + BLOCK_SIZE]
            self.assertTrue(buf.accept(off, chunk))
        self.assertEqual(buf.state.sha_done, 1)
        self.assertEqual(buf.state.hashed_blocks, 4)
        self.assertEqual(bytes(buf.state.digest), want)

        # Submit prehashed valid piece, and verify corrupt prehashed piece is rejected.
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        pfile = root / "out.part"
        pfile.write_bytes(b"\x00" * len(payload))
        store = native.NativeStore(root, ["out.part"], [len(payload)], len(payload),
                                   (want,), writable=True, check_size=False)
        self.addCleanup(store.close)

        loop = asyncio.get_running_loop()
        done_bad = loop.create_future()
        bad_digest = bytes([want[0] ^ 1]) + want[1:]
        store.submit_write(0, payload, lambda idx, rc: done_bad.set_result((idx, rc)),
                           prehashed_digest=bad_digest)
        self.assertEqual(await asyncio.wait_for(done_bad, 5.0), (0, 1))
        self.assertEqual(pfile.read_bytes(), b"\x00" * len(payload))

        done_ok = loop.create_future()
        store.submit_write(0, payload, lambda idx, rc: done_ok.set_result((idx, rc)),
                           prehashed_digest=bytes(buf.state.digest))
        self.assertEqual(await asyncio.wait_for(done_ok, 5.0), (0, 0))
        self.assertEqual(pfile.read_bytes(), payload)

        # Reset clears streaming SHA-1 state cleanly for buffer reuse.
        buf.reset()
        self.assertEqual(buf.state.sha_done, 0)
        self.assertEqual(buf.state.hashed_blocks, 0)

    async def test_reactor_auto_step_drains_hashes_and_refills_gil_free(self):
        loop = asyncio.get_running_loop()
        a, b = socket.socketpair()
        a.setblocking(False)
        b.setblocking(False)
        conn = native.NativeConnection(loop, a)
        self.addCleanup(conn.close)
        self.addCleanup(b.close)
        if conn._reactor is None:
            self.skipTest("reactor disabled")

        payload = random.Random(55).randbytes(4 * BLOCK_SIZE)
        want = hashlib.sha1(payload).digest()
        buf = NativePieceBuffer(len(payload))
        slot = conn.slot_add(0, buf, False)
        conn.link_start()
        # Initial refill with window=2 sends requests for blocks 0 and 1.
        conn.refill(2, False, 1.0, True)
        conn.kick()

        async def read_reqs(count):
            raw = bytearray()
            while len(raw) < count * 17:
                chunk = await loop.sock_recv(b, count * 17 - len(raw))
                if not chunk:
                    raise EOFError
                raw.extend(chunk)
            out = []
            for i in range(count):
                _, kind, idx, off, ln = struct.unpack("!IBIII", raw[i * 17:(i + 1) * 17])
                self.assertEqual((kind, idx, ln), (6, 0, BLOCK_SIZE))
                out.append(off)
            return out

        first_two = await asyncio.wait_for(read_reqs(2), 3.0)
        self.assertEqual(first_two, [0, BLOCK_SIZE])

        # Arm reactor auto-step with limit=2 and park Python in _wait_data().
        conn.set_auto_step(True, 2, False, True, 1.0)
        wait_task = asyncio.create_task(conn._wait_data(4))
        try:
            # Feed blocks 0 and 1: reactor must auto-drain AND auto-refill blocks 2 and 3
            # WITHOUT Python waking up to call step()!
            await loop.sock_sendall(b, piece_frame(0, 0, payload[0:BLOCK_SIZE])
                                    + piece_frame(0, BLOCK_SIZE, payload[BLOCK_SIZE:2 * BLOCK_SIZE]))
            next_two = await asyncio.wait_for(read_reqs(2), 3.0)
            self.assertEqual(next_two, [2 * BLOCK_SIZE, 3 * BLOCK_SIZE])
            self.assertFalse(wait_task.done())  # Python stayed asleep through steady state!

            # Feed blocks 2 and 3: piece completes -> reactor wakes Python immediately!
            await loop.sock_sendall(b, piece_frame(0, 2 * BLOCK_SIZE, payload[2 * BLOCK_SIZE:3 * BLOCK_SIZE])
                                    + piece_frame(0, 3 * BLOCK_SIZE, payload[3 * BLOCK_SIZE:4 * BLOCK_SIZE]))
            await asyncio.wait_for(wait_task, 3.0)
        finally:
            conn.set_auto_step(False, 0, False, False, 0.0)
            if not wait_task.done():
                wait_task.cancel()

        events, res = conn.step(2, False, 1.5, True, 32)
        self.assertEqual(len(events), 1)
        self.assertTrue(events[0][3] & native.EV_COMPLETE)
        self.assertEqual(buf.state.sha_done, 1)
        self.assertEqual(bytes(buf.state.digest), want)
        self.assertEqual(res.consumed_bytes, 4 * (13 + BLOCK_SIZE))
        self.assertEqual(res.sent_bytes, 2 * 17)
        conn.slot_remove(slot)


@unittest.skipUnless(native.active(), "native core not built")
class Tier3BNativeTests(unittest.IsolatedAsyncioTestCase):
    async def test_native_preallocate_file_reserves_exact_size(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        target = Path(tmp.name) / "alloc.bin"
        length = 2 * 1024 * 1024
        with target.open("w+b") as fh:
            ok = native.preallocate_file(fh, length)
            if ok:
                self.assertEqual(os.fstat(fh.fileno()).st_size, length)
            else:
                # macOS / filesystems without fallocate return False cleanly.
                self.assertNotIn(sys.platform, ("linux", "win32"))
            self.assertFalse(native.preallocate_file(fh, 0))

    async def test_reactor_auto_serve_uploads_gil_free_and_store_close_is_safe(self):
        loop = asyncio.get_running_loop()
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)

        nblocks = 16
        payload = random.Random(77).randbytes(nblocks * BLOCK_SIZE)
        want = hashlib.sha1(payload).digest()
        (root / "seed.bin").write_bytes(payload)
        store = native.NativeStore(
            root, ["seed.bin"], [len(payload)], len(payload),
            (want,), writable=False, check_size=True)
        self.addCleanup(store.close)

        a, b = socket.socketpair()
        a.setblocking(False)
        b.setblocking(False)
        conn = native.NativeConnection(loop, a)
        self.addCleanup(conn.close)
        self.addCleanup(b.close)
        if conn._reactor is None:
            self.skipTest("reactor disabled")

        conn.serve_allow(store)
        conn.set_serve_auto(True, store, native.WRITE_HIGH_WATER)
        wait_task = asyncio.create_task(conn._wait_data(4))
        try:
            frame_len = 13 + BLOCK_SIZE

            async def recv_frames(count):
                total_len = count * frame_len
                buf = bytearray()
                async with asyncio.timeout(5.0):
                    while len(buf) < total_len:
                        chunk = await loop.sock_recv(b, total_len - len(buf))
                        if not chunk:
                            raise EOFError
                        buf.extend(chunk)
                return buf

            # First burst (4 blocks = 64 KiB, fits in socket buffer): Zig reactor
            # serves every block from NativeStore without waking Python's waiter!
            reqs1 = b"".join(
                struct.pack("!IBIII", 13, 6, 0, i * BLOCK_SIZE, BLOCK_SIZE)
                for i in range(4)
            )
            await loop.sock_sendall(b, reqs1)
            raw1 = await recv_frames(4)
            self.assertFalse(wait_task.done())  # Python stayed asleep!

            # Second burst (12 blocks = 192 KiB, exercises write backpressure too).
            reqs2 = b"".join(
                struct.pack("!IBIII", 13, 6, 0, i * BLOCK_SIZE, BLOCK_SIZE)
                for i in range(4, nblocks)
            )
            await loop.sock_sendall(b, reqs2)
            raw2 = await recv_frames(nblocks - 4)
            raw = raw1 + raw2

            # Verify every block payload matches byte-for-byte.
            for i in range(nblocks):
                f = raw[i * frame_len:(i + 1) * frame_len]
                size, kind, idx, off = struct.unpack("!IBII", f[:13])
                self.assertEqual((size, kind, idx, off), (9 + BLOCK_SIZE, 7, 0, i * BLOCK_SIZE))
                self.assertEqual(f[13:], payload[i * BLOCK_SIZE:(i + 1) * BLOCK_SIZE])

            # Harvest reactor auto-serve stats and verify exact byte accounting.
            consumed, blocks, served_bytes, _queued = conn.drain_serve_auto()
            self.assertEqual(blocks, nblocks)
            self.assertEqual(served_bytes, len(payload))
            self.assertEqual(consumed, nblocks * 17)
        finally:
            if not wait_task.done():
                wait_task.cancel()
            # Closing store while auto-serve is armed must cleanly disarm it first (no UAF).
            store.close()
            self.assertIsNone(conn._serve_auto_store)

    async def test_native_utp_endpoint_transfer_and_torrent_download(self):
        from cbtorrent.utp import INIT_CWND, UtpEndpoint

        loop = asyncio.get_running_loop()
        accepted = loop.create_future()
        srv = UtpEndpoint(on_accept=lambda r, w: accepted.set_result((r, w)) if not accepted.done() else None)
        cli = UtpEndpoint()
        port = await srv.start("127.0.0.1", 0)
        await cli.start("127.0.0.1", 0)
        try:
            self.assertIsNotNone(srv._native_mux)
            self.assertIsNotNone(cli._native_mux)
            c_r, c_w = await cli.connect(("127.0.0.1", port), timeout=5.0)
            s_r, s_w = await asyncio.wait_for(accepted, 5.0)
            data = random.Random(99).randbytes(2 * 1024 * 1024)

            async def send_all():
                for i in range(0, len(data), 65536):
                    c_w.write(data[i:i + 65536])
                    await c_w.drain()
                c_w.close()

            sender = asyncio.create_task(send_all())
            got = bytearray()
            while True:
                chunk = await asyncio.wait_for(s_r.read(256 * 1024), 10.0)
                if not chunk:
                    break
                got.extend(chunk)
            await asyncio.wait_for(sender, 5.0)
            self.assertEqual(bytes(got), data)
            stats = c_w.get_extra_info("utp_stats")
            self.assertGreater(stats["cwnd"], INIT_CWND)
        finally:
            await cli.close()
            await srv.close()

        # Full BitTorrent download over native Zig uTP from SeedServer.
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        src = root / "utp.bin"
        body = random.Random(101).randbytes(16 * 65536)
        src.write_bytes(body)
        torrent = create(src, root / "utp.torrent", piece_length=65536)
        source = FileSource(torrent, src)
        self.addCleanup(source.close)
        seeder = SeedServer(torrent, source, enable_tcp=False, enable_utp=True)
        utp_port = await seeder.start("127.0.0.1", 0)
        self.addAsyncCleanup(seeder.close)
        self.assertIsNotNone(seeder.utp._native_mux)

        out = root / "utp-out.bin"
        report = await download(
            torrent, [("127.0.0.1", utp_port)], out,
            transport="utp", use_trackers=False, use_dht=False, use_pex=False,
            use_lsd=False, port_mapping=False, listen_host="127.0.0.1",
            timeout=5.0, piece_timeout=15.0, concurrency=2, max_connections=4)
        self.assertTrue(report["complete"])
        self.assertEqual(out.read_bytes(), body)
        self.assertGreaterEqual(report["transport_stats"]["utp"]["connections"], 1)


if __name__ == "__main__":
    unittest.main()
