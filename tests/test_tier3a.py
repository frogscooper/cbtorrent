"""Tests for Tier 3A FlowNet scheduling & congestion control upgrades:

1. Locality-aware piece affinity (contiguous runs for proven peers, disjoint extents).
2. RFC 8382 cross-peer delay-correlation shared-bottleneck detection (SBD) vs.
   isolated remote seeder congestion.
3. Mid-download large-piece sub-piece splitting and ETA-ranked co-downloading.
"""
import asyncio
import tempfile
import time
import unittest
from pathlib import Path

from cbtorrent.client import _pick_piece_from_mask, download
from cbtorrent.metainfo import create
from cbtorrent.neural import BLOCK_SIZE, FlowNetPolicy
from cbtorrent.policy import ActiveTransfer, SchedulingContext
from cbtorrent.seeder import FileSource, SeedServer


def _seed_peer(policy: FlowNetPolicy, peer, *, rate: float, rtt: float = 0.02,
               now: float = 1.0, blocks: int = 8, inflight: int = 4, verified: bool = True):
    """Populate realistic per-peer telemetry for deterministic unit tests."""
    policy.stream_started(peer)
    dt = BLOCK_SIZE / max(rate, 1.0)
    t = now
    for _ in range(blocks):
        policy.record_telemetry(peer, 0, BLOCK_SIZE, rtt, inflight, t)
        t += dt
    if verified:
        piece_bytes = 256 * 1024
        policy.observe(peer, piece_bytes, piece_bytes / max(rate, 1.0))


class LocalityAffinityTests(unittest.TestCase):
    def test_contiguous_continuation_and_disjoint_extents(self):
        # Extent size 8: extent 0 is bits 0..7, extent 1 is bits 8..15.
        full_16 = (1 << 16) - 1

        # Proven peer with last_piece=2 picks piece 3 next (locality hit).
        idx, is_local = _pick_piece_from_mask(
            full_16 & ~(1 << 2), last_piece=2, contiguous=True,
            busy_extents_mask=0xFF, extent_pieces=8, extent_unit=0xFF)
        self.assertEqual(idx, 3)
        self.assertTrue(is_local)

        # If piece 3 is already claimed, stay in extent 0 and pick piece 4.
        mask_gap = full_16 & ~((1 << 2) | (1 << 3))
        idx, is_local = _pick_piece_from_mask(
            mask_gap, last_piece=2, contiguous=True,
            busy_extents_mask=0xFF, extent_pieces=8, extent_unit=0xFF)
        self.assertEqual(idx, 4)
        self.assertTrue(is_local)

        # A second peer starting a fresh run skips busy extent 0..7 and starts at 8.
        idx, is_local = _pick_piece_from_mask(
            full_16 & ~(1 << 0), last_piece=None, contiguous=True,
            busy_extents_mask=0xFF, extent_pieces=8, extent_unit=0xFF)
        self.assertEqual(idx, 8)
        self.assertFalse(is_local)

        # Even a slow/abundant peer avoids fragmenting extent 0 when extent 1 is free.
        idx, is_local = _pick_piece_from_mask(
            full_16 & ~(1 << 0), last_piece=None, contiguous=False,
            busy_extents_mask=0xFF, extent_pieces=8, extent_unit=0xFF)
        self.assertEqual(idx, 8)
        self.assertFalse(is_local)

        # When every extent has an active claim, fall back cleanly to lowest set bit.
        idx, is_local = _pick_piece_from_mask(
            full_16 & ~(1 << 0), last_piece=None, contiguous=True,
            busy_extents_mask=0xFFFF, extent_pieces=8, extent_unit=0xFF)
        self.assertEqual(idx, 1)
        self.assertFalse(is_local)

    def test_prefer_contiguous_respects_proven_healthy_peers(self):
        clock = [1.0]
        policy = FlowNetPolicy(clock=lambda: clock[0])
        peer = ("127.0.0.1", 6001)
        # Unproven peer does not get contiguous priority yet.
        self.assertFalse(policy.prefer_contiguous(peer))
        self.assertFalse(policy.prefer_contiguous_fast(peer))

        # After verified delivery, proven healthy peer gets contiguous runs.
        _seed_peer(policy, peer, rate=4 * 1024 * 1024, now=clock[0])
        self.assertTrue(policy.prefer_contiguous(peer))
        self.assertTrue(policy.prefer_contiguous_fast(peer))

        # Isolated remote congestion disables contiguous priority until recovered.
        policy.peers[peer].isolated_congestion = True
        self.assertFalse(policy.prefer_contiguous(peer))
        self.assertFalse(policy.prefer_contiguous_fast(peer))


class Rfc8382SbdTests(unittest.TestCase):
    def _setup_peers(self, count=4, base_rtt=0.020):
        clock = [0.0]
        policy = FlowNetPolicy(start_slots=8, max_slots=16, epoch_seconds=0.35,
                               clock=lambda: clock[0])
        peers = [("127.0.0.1", 7100 + i) for i in range(count)]
        policy._active_peers_snapshot = tuple(peers)
        for p in peers:
            policy.stream_started(p)
            for b in range(6):
                policy.record_telemetry(p, 0, BLOCK_SIZE, base_rtt, 4, clock[0] + b * 0.004)
        # Establish baseline reference goodput over 1 clean epoch.
        clock[0] += 0.5
        policy.record_bytes(2 * 1024 * 1024)
        return clock, policy, peers

    def test_synchronized_moderate_queue_wave_triggers_rfc8382_sbd(self):
        # Moderate synchronized queueing wave (10 -> 25 -> 40 -> 55 ms) stays well
        # below the old 80 ms static threshold, yet RFC 8382 correlation catches it.
        clock, policy, peers = self._setup_peers(count=4, base_rtt=0.020)
        wave_excess = [0.005, 0.020, 0.038, 0.055, 0.068]
        for excess in wave_excess:
            for p in peers:
                st = policy.peers[p]
                st.ewma_rtt = st.min_rtt + 0.012 + excess
                st.last_inflight = 4
                st.drain_rate = 4 * 1024 * 1024
            clock[0] += 0.40
            policy.record_bytes(1_500_000)

        self.assertIsNotNone(policy.sbd_correlation)
        self.assertGreaterEqual(policy.sbd_correlation, 0.85)
        self.assertGreaterEqual(policy.bufferbloat_events, 1)
        self.assertLess(policy.congestion_scale, 1.0)
        self.assertEqual(policy.isolated_congestion_peers, 0)

    def test_uncorrelated_remote_congestion_does_not_throttle_globally(self):
        # 4 peers experiencing large (>= 90 ms) but out-of-phase remote queuing waves:
        # cross-peer correlation is low/negative, so local ISP congestion_scale stays 1.0
        # while the currently bloated remote peers are isolated individually.
        clock, policy, peers = self._setup_peers(count=4, base_rtt=0.020)
        # 4 orthogonal/out-of-phase waveforms across 5 epochs; final epoch has 3 peers > 90 ms
        # to verify Path B's static 70% fallback is suppressed when correlation proves independence.
        patterns = [
            [0.140, 0.005, 0.140, 0.005, 0.140],
            [0.005, 0.140, 0.005, 0.140, 0.140],
            [0.140, 0.140, 0.005, 0.005, 0.140],
            [0.005, 0.005, 0.140, 0.140, 0.005],
        ]
        for epoch_idx in range(5):
            for peer_idx, p in enumerate(peers):
                st = policy.peers[p]
                st.ewma_rtt = st.min_rtt + 0.012 + patterns[peer_idx][epoch_idx]
                st.last_inflight = 4
                st.drain_rate = 4 * 1024 * 1024
            clock[0] += 0.40
            policy.record_bytes(1_500_000)

        self.assertIsNotNone(policy.sbd_correlation)
        self.assertLess(policy.sbd_correlation, 0.20)
        self.assertEqual(policy.bufferbloat_events, 0)
        self.assertEqual(policy.congestion_scale, 1.0)
        self.assertGreaterEqual(policy.isolated_congestion_peers, 1)

    def test_isolated_remote_peer_damps_only_its_own_window(self):
        clock, policy, peers = self._setup_peers(count=4, base_rtt=0.020)
        for p in peers:
            policy.observe(p, 256 * 1024, 0.05)
        bad, good = peers[0], peers[1]
        for p in (bad, good):
            policy.peers[p].cached_window = None
        base_good_win = policy.pipeline_for(good)
        base_bad_win = policy.pipeline_for(bad)

        # Only `bad` suffers severe remote queuing; the other 3 peers stay flat.
        for _ in range(4):
            policy.peers[bad].ewma_rtt = 0.280
            for p in peers[1:]:
                policy.peers[p].ewma_rtt = 0.022
            clock[0] += 0.40
            policy.record_bytes(2 * 1024 * 1024)

        self.assertEqual(policy.bufferbloat_events, 0)
        self.assertEqual(policy.congestion_scale, 1.0)
        self.assertTrue(policy.peers[bad].isolated_congestion)
        self.assertFalse(policy.peers[good].isolated_congestion)
        self.assertLess(policy.pipeline_for(bad), base_bad_win)
        self.assertGreaterEqual(policy.pipeline_for(good), base_good_win)


class LargePieceSplitTests(unittest.TestCase):
    def test_should_split_piece_targets_only_slow_large_stragglers(self):
        clock = [1.0]
        policy = FlowNetPolicy(clock=lambda: clock[0])
        slow = ("127.0.0.1", 8001)
        fast = ("127.0.0.1", 8002)
        fast2 = ("127.0.0.1", 8003)

        _seed_peer(policy, slow, rate=100 * 1024, rtt=0.05, now=clock[0])
        _seed_peer(policy, fast, rate=6 * 1024 * 1024, rtt=0.01, now=clock[0])
        _seed_peer(policy, fast2, rate=5 * 1024 * 1024, rtt=0.01, now=clock[0])
        clock[0] += 1.0

        piece_size = 1024 * 1024  # 1 MiB piece
        ctx = SchedulingContext(
            now=clock[0], unclaimed_count=8, missing={},
            available={}, active={
                slow: ActiveTransfer(0, piece_size, 128 * 1024, clock[0] - 1.0),
                fast2: ActiveTransfer(1, piece_size, 256 * 1024, clock[0] - 0.1),
            },
            concurrency=4, piece_size=piece_size, total_pieces=16,
        )

        # Slow owner holding 768 KiB unrequested on a 1 MiB piece (~7.7 s ETA) -> split!
        self.assertTrue(policy.should_split_piece(slow, fast, 768 * 1024, piece_size, ctx))

        # Small piece (< 512 KiB) -> never split mid-download.
        self.assertFalse(policy.should_split_piece(slow, fast, 192 * 1024, 256 * 1024, ctx))

        # Less than 50% unrequested remaining -> never split mid-download.
        self.assertFalse(policy.should_split_piece(slow, fast, 256 * 1024, piece_size, ctx))

        # Fast healthy owner -> never split (preserves Tier 2 streaming SHA-1 + auto-step).
        self.assertFalse(policy.should_split_piece(fast2, fast, 768 * 1024, piece_size, ctx))

        # ETA ranking puts slow owner ahead of fast owner for the same missing bytes.
        slow_eta = policy.estimate_piece_eta(slow, 512 * 1024, clock[0])
        fast_eta = policy.estimate_piece_eta(fast2, 512 * 1024, clock[0])
        self.assertIsNotNone(slow_eta)
        self.assertIsNotNone(fast_eta)
        self.assertGreater(slow_eta, fast_eta * 5.0)


class Tier3AEndToEndTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    async def test_fast_peers_build_contiguous_runs_end_to_end(self):
        size = 32 * 32768  # 32 pieces of 32 KiB
        payload = bytes((i * 41 + 13) % 251 for i in range(size))
        src = self.root / "src.bin"
        src.write_bytes(payload)
        torrent = create(src, self.root / "src.torrent", piece_length=32768)

        peers = []
        for _ in range(2):
            source = FileSource(torrent, src)
            self.addCleanup(source.close)
            seeder = SeedServer(torrent, source)
            port = await seeder.start("127.0.0.1", 0)
            self.addAsyncCleanup(seeder.close)
            peers.append(("127.0.0.1", port))

        policy = FlowNetPolicy(start_slots=2, max_slots=4)
        out = self.root / "out.bin"
        report = await download(
            torrent, peers, out, policy=policy,
            use_trackers=False, use_dht=False, use_pex=False, use_lsd=False,
            port_mapping=False, listen_host="127.0.0.1",
            timeout=5.0, piece_timeout=15.0, concurrency=2, max_connections=4)
        self.assertTrue(report["complete"])
        self.assertEqual(out.read_bytes(), payload)
        self.assertGreater(policy.locality_hits, 0)
        self.assertEqual(report["policy_diagnostics"]["locality_hits"], policy.locality_hits)

    async def test_mid_download_large_piece_split_rescues_slow_straggler(self):
        # 8 pieces × 512 KiB (4 MiB): slow seeder takes ~0.18 s per 16 KiB block
        # (~5.7 s per piece!). With prior observations for both peers (mid-download
        # steady state), the fast peer splits the slow peer's 512 KiB piece from the
        # back while unclaimed pieces still remain.
        piece_length = 512 * 1024
        size = 8 * piece_length
        payload = bytes((i * 19 + 5) % 251 for i in range(size))
        src = self.root / "large.bin"
        src.write_bytes(payload)
        torrent = create(src, self.root / "large.torrent", piece_length=piece_length)

        slow_source = FileSource(torrent, src)
        self.addCleanup(slow_source.close)
        slow_seeder = SeedServer(torrent, slow_source, delay=0.18)
        slow_port = await slow_seeder.start("127.0.0.1", 0)
        self.addAsyncCleanup(slow_seeder.close)

        fast_source = FileSource(torrent, src)
        self.addCleanup(fast_source.close)
        fast_seeder = SeedServer(torrent, fast_source, delay=0.003)
        fast_port = await fast_seeder.start("127.0.0.1", 0)
        self.addAsyncCleanup(fast_seeder.close)

        slow_addr = ("127.0.0.1", slow_port)
        fast_addr = ("127.0.0.1", fast_port)
        policy = FlowNetPolicy(start_slots=2, max_slots=2)
        now = time.perf_counter()
        _seed_peer(policy, slow_addr, rate=80 * 1024, rtt=0.18, now=now - 1.0)
        _seed_peer(policy, fast_addr, rate=5 * 1024 * 1024, rtt=0.005, now=now - 1.0)

        out = self.root / "large-out.bin"
        started = time.monotonic()
        report = await download(
            torrent, [slow_addr, fast_addr], out,
            policy=policy, use_trackers=False, use_dht=False, use_pex=False,
            use_lsd=False, port_mapping=False, listen_host="127.0.0.1",
            timeout=5.0, piece_timeout=20.0, concurrency=2, max_connections=4)
        elapsed = time.monotonic() - started
        self.assertTrue(report["complete"])
        self.assertEqual(out.read_bytes(), payload)
        # Without splitting, a single 512 KiB piece on the slow seeder takes >5.5 s.
        self.assertLess(elapsed, 4.0)
        self.assertGreaterEqual(policy.mid_splits, 1)
        self.assertEqual(report["policy_diagnostics"]["mid_splits"], policy.mid_splits)


if __name__ == "__main__":
    unittest.main()
