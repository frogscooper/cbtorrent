"""Focused FlowNet policy tests for high-BDP piece scaling and queue-free probing."""
import unittest

from cbtorrent.neural import FlowNetPolicy
from cbtorrent.policy import SchedulingContext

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


if __name__ == "__main__":
    unittest.main()
