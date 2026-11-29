"""Unit and loopback TCP tests for FlowNet (OnlineFlowNet and NeuralPolicy)."""
import asyncio
import math
import tempfile
import unittest
from pathlib import Path

from cbtorrent.benchmark import UnreliableSource
from cbtorrent.client import DownloadError, download
from cbtorrent.metainfo import create
from cbtorrent.neural import (BLOCK_SIZE, FEATURE_DIM, DiscoveryBandit, NeuralPolicy,
                              OnlineFlowNet, PeerTelemetry, _lognormal_call_option)
from cbtorrent.policy import ActiveTransfer, SchedulingContext
from cbtorrent.seeder import FileSource, SeedServer

PIECE = 32768


class Clock:
    def __init__(self, start=0.0):
        self.now = start

    def __call__(self):
        return self.now


def ctx(*, now=1.0, unclaimed=100, active=None, concurrency=4, piece=PIECE,
        total=200, unexplored=0, max_conns=16):
    return SchedulingContext(
        now, unclaimed, {}, {}, active or {}, concurrency, piece,
        total_pieces=total, unexplored_count=unexplored, max_connections=max_conns)


class OnlineFlowNetTests(unittest.TestCase):
    def test_zero_residual_init_and_determinism(self):
        a = OnlineFlowNet(seed=42)
        b = OnlineFlowNet(seed=42)
        x = [0.4, -0.2, 0.1, 0.3, 0.0, -0.5, 0.2, 1.0, 0.0, 0.0, 0.2, 0.5]
        da, sa, pa = a.predict_rate_residual(x)
        db, sb, pb = b.predict_rate_residual(x)
        self.assertEqual(da, 0.0)
        self.assertGreater(sa, 0.0)
        self.assertEqual((da, sa, pa), (db, sb, pb))

    def test_learns_nonlinear_residual_and_shrinks_uncertainty(self):
        net = OnlineFlowNet(seed=7)

        def target(x):
            # Multiplicative + quadratic interaction a linear model cannot fit.
            return 0.7 * x[0] * x[3] - 0.5 * (x[4] ** 2) + 0.3 * math.sin(2.0 * x[2])

        samples = []
        for i in range(60):
            x = [math.sin(i * 0.7 + k * 1.3) * 0.8 for k in range(FEATURE_DIM)]
            samples.append((x, target(x)))

        probe_seen = samples[0][0]
        probe_unseen = [0.95 if k % 2 == 0 else -0.95 for k in range(FEATURE_DIM)]
        _, sigma_before, _ = net.predict_rate_residual(probe_seen)

        early_errs = []
        late_errs = []
        for idx, (x, y) in enumerate(samples * 3):
            pred, _, _ = net.predict_rate_residual(x)
            err = abs(y - pred)
            if idx < 20:
                early_errs.append(err)
            elif idx >= 140:
                late_errs.append(err)
            net.update_rate(x, y)

        _, sigma_seen_after, _ = net.predict_rate_residual(probe_seen)
        _, sigma_unseen_after, _ = net.predict_rate_residual(probe_unseen)
        self.assertLess(sum(late_errs) / len(late_errs), 0.5 * sum(early_errs) / len(early_errs))
        self.assertLess(sigma_seen_after, sigma_before)
        self.assertGreater(sigma_unseen_after, sigma_seen_after)

    def test_window_head_expands_when_starved_and_drains_when_congested(self):
        net = OnlineFlowNet(seed=9)
        x = [0.2] * FEATURE_DIM
        phi, _ = net.encode(x)
        base = net.predict_window_multiplier(phi)

        for _ in range(15):
            net.update_window(phi, queue_inflation=0.05, utilization=0.95, rate_gain=0.1)
        expanded = net.predict_window_multiplier(phi)
        self.assertGreater(expanded, base)

        for _ in range(30):
            net.update_window(phi, queue_inflation=0.9, utilization=0.9, rate_gain=0.0)
        drained = net.predict_window_multiplier(phi)
        self.assertLess(drained, expanded)

    def test_hazard_head_learns_stall_signatures_without_extra_encode(self):
        net = OnlineFlowNet(seed=11)
        phi_good, _ = net.encode([0.5, 0.5, 0.0, -0.3, 0.0, 0.0, 0.0, 1.0, 0.0, 0.0, 0.0, 0.0])
        phi_bad, _ = net.encode([-0.6, -0.5, -0.8, 0.6, 0.9, 0.2, 0.9, -0.8, 0.8, 0.5, 0.5, -0.8])
        for _ in range(25):
            net.update_hazard(phi_good, stalled=False)
            net.update_hazard(phi_bad, stalled=True)
        self.assertGreater(net.predict_hazard(phi_bad), net.predict_hazard(phi_good) + 0.3)

    def test_discovery_bandit_prefers_reliable_sources(self):
        bandit = DiscoveryBandit()
        for i in range(10):
            bandit.record(("198.51.100.1", 6000 + i), "tracker", succeeded=True)
            bandit.record(("203.0.113.1", 7000 + i), "dht", succeeded=False)
        self.assertGreater(
            bandit.score(("198.51.100.99", 6881), "tracker"),
            bandit.score(("203.0.113.99", 6881), "dht"),
        )


class TelemetryAndDecisionTests(unittest.TestCase):
    def test_drain_rate_deconvolves_high_rtt_from_bandwidth(self):
        # Simulate a 2 MiB/s peer behind a 300 ms RTT link.
        t = PeerTelemetry()
        t.start_stream(0.0)
        rate_true = 2 * 1024 * 1024
        block_time = BLOCK_SIZE / rate_true  # ~0.0078125 s
        for k in range(1, 5):
            now = 0.300 + k * block_time
            t.record_block(BLOCK_SIZE, rtt=now, inflight=12, now=now)
        self.assertAlmostEqual(t.min_rtt, 0.300 + block_time, places=3)
        self.assertIsNotNone(t.drain_rate)
        self.assertGreater(t.drain_rate, 0.85 * rate_true)
        self.assertLess(t.drain_rate, 1.15 * rate_true)

    def test_bdp_window_scales_with_rtt_not_fixed_buffer(self):
        clock = Clock(1.0)
        policy = NeuralPolicy(clock=clock)
        # Fast peer with tiny RTT (5 ms) needs a lean window, not 64 blocks.
        st_lan = policy._state("lan")
        st_lan.min_rtt = st_lan.ewma_rtt = 0.005
        st_lan.verified_rate = 2 * 1024 * 1024
        st_lan.verified_samples = 2
        # Equally fast peer with 300 ms RTT needs a wide BDP window.
        st_wan = policy._state("wan")
        st_wan.min_rtt = st_wan.ewma_rtt = 0.300
        st_wan.verified_rate = 2 * 1024 * 1024
        st_wan.verified_samples = 2

        w_lan = policy.pipeline_for("lan")
        w_wan = policy.pipeline_for("wan")
        self.assertLessEqual(w_lan, 8)
        self.assertGreaterEqual(w_wan, 40)

    def test_cusum_resets_verified_rate_after_regime_shift(self):
        t = PeerTelemetry()
        for i in range(4):
            t.record_verified(PIECE, 0.016, now=float(i + 1))  # ~2 MiB/s
        self.assertGreater(t.verified_rate, 1_500_000)
        # Two consecutive slow samples (~100 KiB/s) trigger immediate reset.
        t.record_verified(PIECE, 0.32, now=5.0)
        t.record_verified(PIECE, 0.32, now=6.0)
        self.assertLess(t.verified_rate, 200_000)

    def test_pandora_option_pricing_and_eviction_rules(self):
        self.assertGreater(
            _lognormal_call_option(math.log(500_000), 1.2, 30_000),
            _lognormal_call_option(math.log(500_000), 1.2, 2_000_000),
        )
        clock = Clock(2.0)
        policy = NeuralPolicy(clock=clock)
        policy.recent_goodput = 2_000_000.0
        for name, rate in (("slow", 25_000), ("mid", 400_000), ("fast", 2_000_000)):
            policy.observe(name, PIECE, PIECE / rate)
        # Never evict an unmeasured freshly-dialed peer ("fresh").
        c = ctx(now=2.0, unclaimed=400, piece=256 * 1024, total=500, unexplored=10,
                active={"fast": ActiveTransfer(0, 256 * 1024, 0, 2.0)})
        victim = policy.evict_idle(["fresh", "slow", "mid"], c, unexplored_count=10)
        self.assertEqual(victim, "slow")
        # Near the tail, Pandora's Box stops evicting.
        tail_ctx = ctx(now=2.0, unclaimed=1, piece=PIECE, total=500, unexplored=10,
                       active={"fast": ActiveTransfer(0, PIECE, 0, 2.0)})
        self.assertIsNone(policy.evict_idle(["slow", "mid"], tail_ctx, unexplored_count=10))

    def test_abandon_does_not_train_shared_neural_weights(self):
        clock = Clock(1.0)
        policy = NeuralPolicy(clock=clock)
        policy.stream_started("p1")
        policy.observe_abandon("p1", BLOCK_SIZE, 1.0)
        self.assertEqual(policy.net.updates, 0)
        self.assertIsNotNone(policy.peers["p1"].abandoned_rate)
        # Permanent failure removes banned peer state.
        policy.observe_failure("p1", "verify", permanent=True)
        self.assertNotIn("p1", policy.peers)

    def test_max_pieces_is_one_for_unproven_or_tail_peers(self):
        clock = Clock(1.0)
        policy = NeuralPolicy(clock=clock)
        self.assertEqual(policy.max_pieces_for("unseen", ctx(unclaimed=100)), 1)
        st = policy._state("fast")
        st.min_rtt = st.ewma_rtt = 0.25
        st.verified_rate = 2 * 1024 * 1024
        st.verified_samples = 3
        self.assertGreater(policy.max_pieces_for("fast", ctx(unclaimed=100, piece=256 * 1024)), 1)
        self.assertEqual(policy.max_pieces_for("fast", ctx(unclaimed=2, concurrency=4, piece=256 * 1024)), 1)

    def test_invalid_settings_rejected(self):
        for options in (dict(start_slots=0), dict(start_slots=12, max_slots=8),
                        dict(epoch_seconds=0), dict(min_gain=1.0),
                        dict(initial_window=0), dict(max_window=129),
                        dict(exploration_beta=-0.1), dict(pandora_margin=0.0)):
            with self.assertRaises(ValueError):
                NeuralPolicy(**options)

    def test_never_explorer_cuts_when_slots_are_not_full(self):
        clock = Clock(5.0)
        policy = NeuralPolicy(clock=clock)
        policy.recent_goodput = 4_000_000.0
        for name, rate in (("slow", 40_000), ("fast1", 2_000_000), ("fast2", 2_000_000)):
            policy.observe(name, PIECE, PIECE / rate)
        active = {
            "slow": ActiveTransfer(0, 256 * 1024, 32 * 1024, 5.0),
            "fast1": ActiveTransfer(1, 256 * 1024, 64 * 1024, 5.0),
            "fast2": ActiveTransfer(2, 256 * 1024, 64 * 1024, 5.0),
        }
        # Only 3 active out of concurrency=8: must NOT kill scarce live peer for exploration.
        sparse = ctx(now=5.0, unclaimed=400, active=active, concurrency=8,
                     piece=256 * 1024, total=500, unexplored=50)
        self.assertFalse(policy.abandon("slow", 40_000, sparse, []))
        self.assertEqual(policy.explorer_cuts, 0)
        # Once all slots are full (concurrency=3), bottom peer CAN be explorer-cut.
        full = ctx(now=5.0, unclaimed=400, active=active, concurrency=3,
                   piece=256 * 1024, total=500, unexplored=50)
        self.assertTrue(policy.abandon("slow", 40_000, full, []))
        self.assertEqual(policy.explorer_cuts, 1)

    def test_stalled_fast_peer_does_not_cause_tail_deferral(self):
        clock = Clock(10.0)
        policy = NeuralPolicy(clock=clock)
        policy.recent_goodput = 2_000_000.0
        policy.observe("slow", PIECE, PIECE / 100_000)
        policy.observe("fast", PIECE, PIECE / 2_000_000)
        # Fast peer has made no progress for 2.0 s: must NOT defer healthy slow peer.
        stalled = {"fast": ActiveTransfer(0, PIECE, 0, 8.0)}
        c = ctx(now=10.0, unclaimed=2, active=stalled, concurrency=4, piece=PIECE)
        self.assertFalse(policy._too_slow_for_tail("slow", c, 10.0))
        # When fast peer IS making fresh progress (last_progress=9.95), slow peer defers.
        healthy = {"fast": ActiveTransfer(0, PIECE, 0, 9.95)}
        c_ok = ctx(now=10.0, unclaimed=2, active=healthy, concurrency=4, piece=PIECE)
        self.assertTrue(policy._too_slow_for_tail("slow", c_ok, 10.0))

    def test_overlapping_fast_pieces_are_denoised_into_verified_windows(self):
        clock = Clock(1.0)
        policy = NeuralPolicy(clock=clock)
        policy.stream_started("p")
        # Piece 1 establishes initial rate (~1 MiB/s).
        policy.observe("p", 256 * 1024, 0.25)
        self.assertEqual(policy.peers["p"].verified_samples, 1)
        # Overlapping piece finishes 2 ms later (artificial 128 MiB/s spike),
        # followed by next piece 0.248 s later: averaged back to ~2 MiB/s without spike!
        policy.observe("p", 256 * 1024, 0.002)
        self.assertEqual(policy.peers["p"].verified_samples, 1)  # buffered, not spiked
        policy.observe("p", 256 * 1024, 0.248)
        self.assertEqual(policy.peers["p"].verified_samples, 2)
        self.assertLess(policy.peers["p"].verified_rate, 3 * 1024 * 1024)

    def test_pipeline_window_cache_refreshes_on_verified_and_block_stride(self):
        clock = Clock(1.0)
        policy = NeuralPolicy(clock=clock)
        st = policy._state("p")
        st.min_rtt = st.ewma_rtt = 0.05
        st.verified_rate = 1024 * 1024
        st.verified_samples = 1
        w1 = policy.pipeline_for("p")
        self.assertEqual(st.cached_window, w1)
        # Mutating verified_rate directly without advancing 8 blocks returns cached value.
        st.verified_rate = 8 * 1024 * 1024
        self.assertEqual(policy.pipeline_for("p"), w1)
        # Advancing 8 blocks refreshes the cache.
        st.blocks_seen += 8
        w2 = policy.pipeline_for("p")
        self.assertGreater(w2, w1)

    def test_adaptive_timeouts_dial_scaling_and_120_block_bdp(self):
        clock = Clock(1.0)
        policy = NeuralPolicy(clock=clock)
        # Initial connect timeout is much tighter than 15 s default.
        self.assertLessEqual(policy.connect_timeout(15.0), 3.5)
        for dt in (0.04, 0.06, 0.08, 0.10, 0.12):
            policy.observe_connect(("198.51.100.1", 6881), dt, source="tracker")
        self.assertAlmostEqual(policy.connect_timeout(15.0), 2.0, places=2)
        self.assertLessEqual(policy.unchoke_timeout(15.0), 12.0)
        # Dead-heavy swarm scales dial concurrency up toward max_connections.
        for i in range(15):
            policy.observe_failure(("203.0.113.1", 1000 + i), "connect", source="dht")
        self.assertEqual(policy.dial_concurrency(16), 16)
        # High-BDP gigabit seedbox (15 MB/s @ 120 ms RTT) scales past 64 up to 120 blocks.
        st = policy._state("seedbox")
        st.min_rtt = st.ewma_rtt = 0.12
        st.verified_rate = 15_000_000
        st.verified_samples = 3
        win = policy.pipeline_for("seedbox")
        self.assertGreater(win, 64)
        self.assertLessEqual(win, 120)

    def test_tail_silence_watchdog_and_role_aware_piece_preference(self):
        clock = Clock(5.0)
        policy = NeuralPolicy(clock=clock)
        # Unproven peer prefers abundant pieces; proven low-hazard peer takes rarest-first.
        self.assertTrue(policy.prefer_abundant("new", ctx(unclaimed=50)))
        policy.observe("proven", PIECE, 0.02)
        self.assertFalse(policy.prefer_abundant("proven", ctx(unclaimed=50)))
        # Outside the tail, stall_timeout is None (zero overhead on hot receive path).
        self.assertIsNone(policy.stall_timeout("proven", ctx(unclaimed=50, concurrency=4), ["other"]))
        # Inside the tail with another healthy peer available, stall_timeout is tightly bounded.
        t_stall = policy.stall_timeout("proven", ctx(unclaimed=1, concurrency=4), ["other"])
        self.assertIsNotNone(t_stall)
        self.assertGreaterEqual(t_stall, 1.5)
        self.assertLessEqual(t_stall, 4.0)
        # Alone with no other peer: does not prematurely kill the only source.
        self.assertIsNone(policy.stall_timeout("proven", ctx(unclaimed=1, concurrency=4), []))


class NeuralDownloadTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.data = bytes(range(256)) * (4 * 1024)  # 1 MiB, 32 pieces
        (self.root / "source").write_bytes(self.data)
        self.torrent = create(self.root / "source", self.root / "a.torrent", piece_length=PIECE)

    async def seed(self, torrent=None, source_path=None, *, corrupt=False, **options):
        t = torrent or self.torrent
        p = source_path or (self.root / "source")
        source = FileSource(t, p)
        self.addCleanup(source.close)
        server = SeedServer(t, UnreliableSource(source) if corrupt else source, **options)
        self.addAsyncCleanup(server.close)
        return "127.0.0.1", await server.start("127.0.0.1", 0)

    async def test_streams_verifies_and_trains_online_network(self):
        peers = [await self.seed(rate=2_000_000, delay=0.02) for _ in range(3)]
        policy = NeuralPolicy(start_slots=3, max_slots=4)
        report = await asyncio.wait_for(
            download(self.torrent, peers, self.root / "out", use_trackers=False, policy=policy), 30)
        self.assertEqual((self.root / "out").read_bytes(), self.data)
        self.assertEqual(report["verified_bytes"], len(self.data))
        self.assertEqual(report["hash_failures"], 0)
        self.assertGreater(report["policy_diagnostics"]["net_updates"], 0)

    async def test_evicts_slow_peers_to_discover_fast_peers_beyond_connection_cap(self):
        # 4 MiB torrent (64 pieces of 64 KiB). First 6 peers are very slow (25 KiB/s);
        # last 4 peers hidden beyond max_connections=6 are fast (2 MiB/s).
        big_data = bytes((i * 31) % 256 for i in range(4 * 1024 * 1024))
        big_path = self.root / "big.bin"
        big_path.write_bytes(big_data)
        big_torrent = create(big_path, self.root / "big.torrent", piece_length=65536)

        slow_peers = [await self.seed(big_torrent, big_path, rate=25_000, delay=0.05) for _ in range(6)]
        fast_peers = [await self.seed(big_torrent, big_path, rate=2_000_000, delay=0.05) for _ in range(4)]

        policy = NeuralPolicy(start_slots=4, max_slots=6, epoch_seconds=0.5)
        loop = asyncio.get_running_loop()
        started = loop.time()
        report = await asyncio.wait_for(
            download(big_torrent, slow_peers + fast_peers, self.root / "big-out",
                     use_trackers=False, policy=policy, max_connections=6, concurrency=4), 30)
        elapsed = loop.time() - started

        self.assertEqual((self.root / "big-out").read_bytes(), big_data)
        # Stuck on the 6 slow peers (150 KiB/s total) would take ~27 s; discovering
        # the hidden fast peers finishes in a few seconds.
        self.assertLess(elapsed, 8.0)
        self.assertGreater(report["policy_diagnostics"]["learned_peers"], 6)

    async def test_corrupt_peer_banned_and_payload_verified(self):
        peers = [await self.seed(corrupt=True), await self.seed(rate=1_500_000, delay=0.01)]
        report = await asyncio.wait_for(
            download(self.torrent, peers, self.root / "clean", use_trackers=False,
                     policy=NeuralPolicy(start_slots=2, max_slots=4)), 30)
        self.assertEqual((self.root / "clean").read_bytes(), self.data)
        self.assertEqual(report["peers_banned"], 1)
        self.assertGreaterEqual(report["hash_failures"], 1)

    async def test_cancellation_leaves_no_orphan_tasks(self):
        peers = [await self.seed(rate=40_000, delay=0.02) for _ in range(2)]
        task = asyncio.create_task(
            download(self.torrent, peers, self.root / "cancel", use_trackers=False,
                     policy=NeuralPolicy(start_slots=2, max_slots=2)))
        await asyncio.sleep(0.4)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        await asyncio.sleep(0)
        leftover = [t for t in asyncio.all_tasks() if t is not asyncio.current_task()
                    and "download" in repr(t.get_coro())]
        self.assertEqual(leftover, [])

    async def test_non_integer_max_pieces_rejected(self):
        class Bad(NeuralPolicy):
            def max_pieces_for(self, peer, context):
                return 2.5

        peers = [await self.seed(rate=1_000_000)]
        with self.assertRaisesRegex(DownloadError, "non-integer max_pieces"):
            await asyncio.wait_for(
                download(self.torrent, peers, self.root / "bad", use_trackers=False, policy=Bad()), 15)

    async def test_cli_accepts_neural_policy(self):
        from cbtorrent.__main__ import build_parser
        args = build_parser().parse_args(["download", "a.torrent", "--output", "out", "--policy", "neural"])
        self.assertEqual(args.policy, "neural")

    async def test_tail_silence_watchdog_rescues_stalled_peer_well_before_io_timeout(self):
        # One healthy peer + one peer that delivers 1 block then goes silent forever.
        # With timeout=12s and endgame disabled, the tail silence watchdog rescues
        # the stalled piece within ~2-3s instead of waiting 12s.
        import struct
        from cbtorrent.wire import PROTOCOL, message

        silent_hit = asyncio.Event()

        async def stalling_serve(reader, writer):
            try:
                req = await reader.readexactly(68)
                writer.write(PROTOCOL + bytes(8) + self.torrent.info_hash + b"-ST0001-" + b"z" * 12)
                bits = bytearray([0xff] * ((len(self.torrent.hashes) + 7) // 8))
                writer.write(message(5, bytes(bits)) + message(1))
                await writer.drain()
                while True:
                    hdr = await reader.readexactly(4)
                    size = struct.unpack("!I", hdr)[0]
                    if size == 0:
                        continue
                    body = await reader.readexactly(size)
                    if body[0] == 6:
                        silent_hit.set()
                        # Go completely silent until closed!
                        await reader.read()
                        return
            except (OSError, asyncio.IncompleteReadError):
                pass
            finally:
                writer.close()

        stall_server = await asyncio.start_server(stalling_serve, "127.0.0.1", 0)
        self.addAsyncCleanup(stall_server.wait_closed)
        self.addCleanup(stall_server.close)
        staller = ("127.0.0.1", stall_server.sockets[0].getsockname()[1])
        fast = await self.seed(rate=2_000_000, delay=0.01)

        loop = asyncio.get_running_loop()
        started = loop.time()
        report = await asyncio.wait_for(
            download(self.torrent, [staller, fast], self.root / "rescued",
                     use_trackers=False, endgame=False, timeout=12.0, piece_timeout=30.0,
                     policy=NeuralPolicy(start_slots=2, max_slots=2)), 10)
        elapsed = loop.time() - started
        self.assertEqual((self.root / "rescued").read_bytes(), self.data)
        self.assertLess(elapsed, 6.0)
        self.assertGreaterEqual(report["policy_diagnostics"]["tail_stalls"], 1)


if __name__ == "__main__":
    unittest.main()
