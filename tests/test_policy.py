"""Focused FlowNet policy tests for high-BDP piece scaling, bug fixes, and architecture."""
from pathlib import Path
import tempfile
import unittest

from cbtorrent.neural import FEATURE_DIM, HIDDEN_DIM, LINEAR_DIM, PHI_DIM, FlowNetPolicy, OnlineFlowNet
from cbtorrent.policy import ActiveTransfer, Observation, SchedulingContext
from cbtorrent.priors import NetworkPriors

BLOCK = 16 * 1024
MIB = 1024 * 1024


def context(*, unclaimed=100, concurrency=4, piece_size=256 * 1024):
    return SchedulingContext(
        now=1.0, unclaimed_count=unclaimed, missing={}, available={}, active={},
        concurrency=concurrency, piece_size=piece_size,
    )


class MaxPiecesTests(unittest.TestCase):
    def proven_peer(self, policy, *, rate=500 * MIB, rtt=0.012, reqq=250):
        peer = ("127.0.0.1", 6881)
        st = policy._state(peer)
        st.min_rtt = rtt
        st.ewma_rtt = rtt
        st.drain_rate = rate
        st.short_rate = rate
        st.verified_rate = rate
        st.verified_samples = 4
        st.blocks_seen = 64
        policy.set_peer_reqq(peer, reqq)
        return peer, st

    def test_high_bdp_proven_unsnubbed_peer_scales_past_eight_to_sixteen(self):
        policy = FlowNetPolicy()
        peer, st = self.proven_peer(policy)
        self.assertEqual(st.snubbed, 0)
        self.assertGreater(policy.pipeline_for(peer), 8 * 16)
        self.assertGreater(policy.max_pieces_for(peer, context()), 8)
        self.assertEqual(policy.max_pieces_for(peer, context()), 16)
        # A one-block piece cannot inflate the cap past the hard 16.
        self.assertEqual(policy.max_pieces_for(peer, context(piece_size=BLOCK)), 16)

    def test_unproven_peer_stays_at_one_piece(self):
        policy = FlowNetPolicy()
        peer = ("127.0.0.1", 6882)
        policy._state(peer)
        self.assertEqual(policy.max_pieces_for(peer, context()), 1)

    def test_tail_peer_stays_at_one_piece(self):
        policy = FlowNetPolicy()
        peer, _ = self.proven_peer(policy)
        self.assertEqual(policy.max_pieces_for(peer, context(unclaimed=4)), 1)

    def test_slow_peer_stays_at_one_piece_and_never_probes(self):
        policy = FlowNetPolicy()
        peer, st = self.proven_peer(policy, rate=256 * 1024, rtt=0.010)
        self.assertEqual(policy.max_pieces_for(peer, context()), 1)
        self.assertEqual(st.probe_window, 0)

    def test_baseline_like_rate_limited_peer_never_probes_or_queues(self):
        # Baseline: 1 MiB/s peers, 2 ms latency, 32 KiB pieces. The queue-free
        # probe must stay disengaged, so the piece cap is only what the window
        # already supports (never the high-BDP 16).
        policy = FlowNetPolicy()
        peer, st = self.proven_peer(policy, rate=1 * MIB, rtt=0.010, reqq=250)
        for _ in range(6):
            st.blocks_seen += max(16, st.cached_window or 16)
            st.ewma_rtt = 0.250  # seeder queueing delay is visible
            cap = policy.max_pieces_for(peer, context(piece_size=32 * 1024))
            self.assertLessEqual(cap, 3)
            self.assertEqual(st.probe_window, 0)

    def test_queue_free_high_bdp_peer_probes_window_upward(self):
        policy = FlowNetPolicy()
        peer, st = self.proven_peer(policy, rate=50 * MIB, rtt=0.012)
        first = policy.pipeline_for(peer)
        windows = [first]
        for _ in range(8):
            st.blocks_seen += max(16, st.cached_window or 16)
            windows.append(policy.pipeline_for(peer))
        self.assertGreater(st.probe_window, 0)
        self.assertGreater(windows[-1], first)
        self.assertEqual(windows, sorted(windows))
        self.assertLessEqual(windows[-1], 250)  # remote reqq clamp

    def test_queue_delay_backs_the_probe_off(self):
        policy = FlowNetPolicy()
        peer, st = self.proven_peer(policy, rate=50 * MIB, rtt=0.012)
        policy.pipeline_for(peer)
        st.blocks_seen += max(16, st.cached_window or 16)
        policy.pipeline_for(peer)
        grown = st.probe_window
        self.assertGreater(grown, 0)
        st.blocks_seen += max(16, st.cached_window or 16)
        st.ewma_rtt = st.min_rtt * 4.0
        policy.pipeline_for(peer)
        self.assertLess(st.probe_window, grown)

    def test_under_utilized_peer_holds_probe_window_instead_of_doubling(self):
        policy = FlowNetPolicy()
        peer, st = self.proven_peer(policy, rate=50 * MIB, rtt=0.012)
        st.last_inflight = 4  # far below the BDP window (~60 blocks)
        first = policy.pipeline_for(peer)
        for _ in range(4):
            st.blocks_seen += max(16, st.cached_window or 16)
            win = policy.pipeline_for(peer)
        self.assertEqual(win, first)
        # Once the peer actually fills the window, upward probing resumes.
        st.last_inflight = first
        st.blocks_seen += max(16, st.cached_window or 16)
        grown = policy.pipeline_for(peer)
        self.assertGreater(grown, first)


class FlowNetBugFixTests(unittest.TestCase):
    def test_context_free_features_match_context_features_without_skew(self):
        policy = FlowNetPolicy()
        peer = ("127.0.0.1", 6901)
        other = ("127.0.0.1", 6902)
        st = policy._state(peer)
        st.min_rtt = 0.020
        st.ewma_rtt = 0.022
        st.drain_rate = 2 * MIB
        st.short_rate = 2 * MIB
        st.verified_rate = 2 * MIB
        st.last_active_at = 5.0
        ctx = SchedulingContext(
            now=5.0,
            unclaimed_count=20,
            missing={},
            available={},
            active={
                peer: ActiveTransfer(0, 256 * 1024, 64 * 1024, 5.0),
                other: ActiveTransfer(1, 256 * 1024, 64 * 1024, 5.0),
            },
            concurrency=4,
            piece_size=256 * 1024,
            total_pieces=100,
            avail_counts={peer: 30, other: 100},
        )
        x_ctx, _ = policy._features(peer, 5.0, ctx)
        x_noc, _ = policy._features(peer, 5.0)
        self.assertEqual(x_ctx, x_noc)
        # Verify non-default context values were actually encoded (not 1.0, 0.5, 0.5).
        self.assertAlmostEqual(x_noc[7], 2.0 * 0.30 - 1.0, places=6)
        self.assertAlmostEqual(x_noc[10], 2.0 * (2.0 / policy.max_slots) - 1.0, places=6)
        self.assertAlmostEqual(x_noc[11], 2.0 * 0.20 - 1.0, places=6)

        # update_context_scalars and continue_stream_fast keep cached ratios fresh.
        policy.update_context_scalars(peer, active_count=8, unclaimed_count=60,
                                      total_pieces=100, avail_count=50)
        x_fast, _ = policy._features(peer, 5.0)
        self.assertAlmostEqual(x_fast[7], 2.0 * 0.50 - 1.0, places=6)
        self.assertAlmostEqual(x_fast[10], 2.0 * (8.0 / policy.max_slots) - 1.0, places=6)
        self.assertAlmostEqual(x_fast[11], 2.0 * 0.60 - 1.0, places=6)
        res = policy.continue_stream_fast(
            peer, unclaimed_count=40, concurrency=4, idle=False,
            unexplored_count=0, max_connections=16, remaining_bytes=40 * 256 * 1024,
        )
        self.assertTrue(res)
        x_fast2, _ = policy._features(peer, 5.0)
        self.assertAlmostEqual(x_fast2[11], 2.0 * 0.40 - 1.0, places=6)

    def test_rls_forgetting_does_not_freeze_after_many_updates(self):
        net = OnlineFlowNet(seed=2026)
        x = [0.4, -0.2, 0.1, 0.0, 0.0, 0.2, 0.1, 0.8, 0.0, 0.0, -0.5, 0.5]
        for _ in range(120):
            net.update_rate(x, 0.8)
        d_pos, _ = net.predict_rate_fast(x)
        self.assertGreater(d_pos, 0.5)
        # Regime flip after >100 updates: prior-anchored forgetting must adapt.
        for _ in range(25):
            net.update_rate(x, -0.8)
        d_neg, _ = net.predict_rate_fast(x)
        self.assertLess(d_neg, -0.4)
        # Pure-Python covariance diagonals stay strictly positive and bounded by prior_cov.
        if net._native is None:
            for i in range(net.phi_dim):
                self.assertGreaterEqual(net.cov[i][i], 1e-4)
                self.assertLessEqual(net.cov[i][i], net.prior_cov + 1e-9)

    def test_first_piece_stall_and_completion_train_hazard_without_polluting_rate(self):
        clock_now = [1.0]
        policy = FlowNetPolicy(clock=lambda: clock_now[0])
        ctx = SchedulingContext(
            now=1.0, unclaimed_count=50, missing={}, available={}, active={},
            concurrency=4, piece_size=256 * 1024, total_pieces=100,
            avail_counts={("127.0.0.1", 6910): 25, ("127.0.0.1", 6911): 100},
        )
        # Unseen peer stalls on its very first piece.
        bad_peer = ("127.0.0.1", 6910)
        policy.stream_started(bad_peer, ctx)
        st_bad = policy.peers[bad_peer]
        self.assertIsNone(st_bad.pending_x)
        self.assertIsNotNone(st_bad.pending_phi)
        h_before = policy.net.predict_hazard(st_bad.pending_phi)
        phi_saved = list(st_bad.pending_phi)
        policy.observe_abandon(bad_peer, 0, 2.0, stalled=True)
        self.assertEqual(policy.net.hazard_updates, 1)
        self.assertGreater(policy.net.predict_hazard(phi_saved), h_before)

        # Another unseen peer completes its first piece cleanly: trains hazard=False,
        # skips rate residual until a real per-peer prior exists, then trains rate on piece 2.
        good_peer = ("127.0.0.1", 6911)
        policy.stream_started(good_peer, ctx)
        policy.observe(good_peer, 256 * 1024, 0.25)
        self.assertEqual(policy.net.hazard_updates, 2)
        self.assertEqual(policy.net.updates, 0)
        clock_now[0] = 2.0
        policy.observe(good_peer, 256 * 1024, 0.25)
        self.assertEqual(policy.net.updates, 1)
        self.assertEqual(policy.net.hazard_updates, 3)

    def test_choke_events_and_oldest_pending_affect_features(self):
        policy = FlowNetPolicy()
        peer = ("127.0.0.1", 6920)
        st = policy._state(peer)
        st.min_rtt = 0.010
        st.ewma_rtt = 0.012
        st.drain_rate = 1 * MIB
        st.short_rate = 1 * MIB
        st.verified_rate = 1 * MIB
        st.last_inflight = 4
        st.last_active_at = 10.0

        x_base, _ = policy._features(peer, 10.0)
        # Healthy oldest_pending below expected_rtt should not alter x[9].
        st.oldest_pending = 0.040
        x_healthy, _ = policy._features(peer, 10.0)
        self.assertAlmostEqual(x_base[9], x_healthy[9], places=9)

        # Stuck request far beyond expected_rtt raises x[9] even with staleness == 0.
        st.oldest_pending = 1.5
        x_stuck, _ = policy._features(peer, 10.0)
        self.assertGreater(x_stuck[9], x_base[9])

        # Choke transitions raise distress feature x[8].
        st.choke_events = 2
        x_choked, _ = policy._features(peer, 10.0)
        self.assertGreater(x_choked[8], x_base[8])

    def test_window_head_subtracts_serialization_delay_and_uses_average_util(self):
        now = [1.0]
        policy = FlowNetPolicy(clock=lambda: now[0])
        peer = ("127.0.0.1", 6930)
        st = policy._state(peer)
        rate = 512 * 1024
        st.min_rtt = 0.005
        # Healthy pipelining serialization for 4 in-flight 16 KiB blocks at 512 KiB/s
        # is 0.005 + 3 * 16384 / 524288 = 0.09875 s.
        st.ewma_rtt = 0.09875
        st.drain_rate = rate
        st.short_rate = rate
        st.verified_rate = rate
        st.verified_samples = 1
        st.last_window = 4
        st.last_active_at = 1.0

        policy.stream_started(peer)
        phi = list(st.pending_phi)
        mult_before = policy.net.predict_window_multiplier(phi)

        # Blocks arrive with full pipeline (4/4 = 100% util), then final block drains to 0.
        for i in range(15):
            now[0] += 0.03
            st.record_block(BLOCK, 0.09875, 4, now[0])
        now[0] += 0.03
        st.record_block(BLOCK, 0.09875, 0, now[0])
        st.ewma_rtt = 0.09875

        # Healthy serialized peer must NOT trigger bufferbloat contraction; it expands.
        policy.observe(peer, 256 * 1024, 0.5)
        self.assertGreaterEqual(policy.net.predict_window_multiplier(phi), mult_before)

        # Now inject genuine bufferbloat far beyond expected_rtt: multiplier contracts.
        mult_mid = policy.net.predict_window_multiplier(phi)
        st.ewma_rtt = 0.450
        for _ in range(4):
            now[0] += 0.03
            st.record_block(BLOCK, 0.450, 4, now[0])
        st.ewma_rtt = 0.450
        policy.observe(peer, 256 * 1024, 0.5)
        self.assertLess(policy.net.predict_window_multiplier(phi), mult_mid)


class FlowNetArchitectureTests(unittest.TestCase):
    def test_wide_and_deep_phi_layout_and_direct_linear_skip(self):
        net = OnlineFlowNet(seed=2026)
        x = [0.1 * (i - 5) for i in range(FEATURE_DIM)]
        phi, h = net.encode(x)
        self.assertEqual(len(phi), PHI_DIM)
        self.assertEqual(len(h), HIDDEN_DIM)
        self.assertEqual(phi[0], 1.0)
        for k in range(FEATURE_DIM):
            self.assertAlmostEqual(phi[1 + k], x[k], places=12)
        for j in range(HIDDEN_DIM):
            self.assertAlmostEqual(phi[LINEAR_DIM + j], h[j], places=12)

    def test_heteroscedastic_sample_weight_controls_rls_step_size(self):
        x = [0.3, -0.1, 0.5, 0.0, 0.2, -0.2, 0.1, 0.4, 0.0, 0.0, -0.3, 0.6]
        net_lo = OnlineFlowNet(seed=2026)
        net_hi = OnlineFlowNet(seed=2026)
        net_lo.update_rate(x, 1.0, sample_weight=0.25)
        net_hi.update_rate(x, 1.0, sample_weight=4.0)
        d_lo, _ = net_lo.predict_rate_fast(x)
        d_hi, _ = net_hi.predict_rate_fast(x)
        self.assertGreater(d_hi, d_lo)

    def test_replay_mini_batch_consumes_multitask_aux_gradients(self):
        net = OnlineFlowNet(seed=2026)
        x = [0.2, 0.3, -0.4, 0.1, 0.5, 0.0, 0.2, 0.6, 0.4, 0.3, -0.1, 0.2]
        _, phi = net.predict_rate_fast(x)
        net.update_hazard(phi, stalled=True)
        net.update_window(phi, 0.8, 0.9, 0.0)
        if net._native is None:
            self.assertEqual(net.aux_count, 2)
            w1_before = [row[:] for row in net.w1]
        for _ in range(4):
            net.update_rate(x, 0.5, sample_weight=1.0)
        if net._native is None:
            self.assertEqual(net.aux_count, 0)
            self.assertEqual(net.adam_step, 1)
            self.assertNotEqual(net.w1, w1_before)
            for i in range(net.phi_dim):
                self.assertGreaterEqual(net.cov[i][i], 1e-4)
                self.assertLessEqual(net.cov[i][i], net.prior_cov + 1e-9)

    def test_hazard_head_is_calibrated_and_failure_backoff_fades(self):
        net = OnlineFlowNet(seed=2026)
        x = [0.0] * FEATURE_DIM
        _, phi = net.predict_rate_fast(x)
        # 20% true stall rate over 100 observations -> calibrated near 0.20.
        for step in range(100):
            net.update_hazard(phi, stalled=(step % 5 == 0))
        p = net.predict_hazard(phi)
        self.assertGreater(p, 0.12)
        self.assertLess(p, 0.30)

        # Explicit failure backoff fades once hazard_updates grows.
        policy = FlowNetPolicy()
        peer = ("127.0.0.1", 6940)
        st = policy._state(peer)
        st.drain_rate = 1 * MIB
        st.short_rate = 1 * MIB
        st.verified_rate = 1 * MIB
        st.min_rtt = 0.01
        st.ewma_rtt = 0.01
        obs = {peer: Observation(verified_bytes=MIB, seconds=1.0, failures=2, samples=3)}
        score_cold = policy._score_peer(peer, obs, 1.0, None, optimistic=False)
        policy.net.hazard_updates = 40
        score_warm = policy._score_peer(peer, obs, 1.0, None, optimistic=False)
        self.assertGreater(score_warm, score_cold)

    def test_network_priors_persist_damped_linear_skip_weights(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "priors.json"
            priors = NetworkPriors(path)
            p1 = FlowNetPolicy(priors=priors)
            x = [0.4, 0.2, 0.1, -0.2, 0.0, 0.3, 0.0, 0.5, 0.6, 0.2, -0.2, 0.4]
            _, phi = p1.net.predict_rate_fast(x)
            for _ in range(6):
                p1.net.update_window(phi, 0.05, 0.9, 0.1)
                p1.net.update_hazard(phi, stalled=True)
            p1.finish()

            loaded = priors.load()
            self.assertEqual(len(loaded["win_linear"]), LINEAR_DIM)
            self.assertEqual(len(loaded["hazard_linear"]), LINEAR_DIM)
            self.assertTrue(all(-0.4 <= v <= 0.4 for v in loaded["win_linear"]))
            self.assertTrue(all(-0.4 <= v <= 0.4 for v in loaded["hazard_linear"]))

            p2 = FlowNetPolicy(priors=priors)
            w2, h2 = p2.net.get_linear_priors()
            for a, b in zip(w2, loaded["win_linear"]):
                self.assertAlmostEqual(a, b, places=6)
            for a, b in zip(h2, loaded["hazard_linear"]):
                self.assertAlmostEqual(a, b, places=6)


if __name__ == "__main__":
    unittest.main()
