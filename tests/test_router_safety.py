"""Regression tests for home-router / NAT safety controls:

1. Token-bucket WAN dial pacing (loopback bypass).
2. Bounded Happy Eyeballs speculative uTP racing (protects router UDP NAT).
3. FlowNet router-safe half-open limits, deep bufferbloat backoff, and
   probe_window suppression during shared-link congestion.
4. DHT outbound UDP query pacing and bounded per-family inflight queries.
"""
import asyncio
import unittest
from unittest.mock import patch

from cbtorrent.client import DialPacer, _connect_happy_eyeballs
from cbtorrent.dht import DhtDiscovery, DhtNode
from cbtorrent.metrics import Metrics
from cbtorrent.neural import BLOCK_SIZE, FlowNetPolicy


class DialPacerTests(unittest.TestCase):
    def test_dial_pacer_bounds_wan_rate_and_bypasses_loopback(self):
        clock = [100.0]
        pacer = DialPacer(rate=10.0, burst=4.0, clock=lambda: clock[0])

        # Initial burst of 4 WAN dials succeeds immediately.
        for i in range(4):
            self.assertTrue(pacer.take(("198.51.100.10", 6881 + i), clock[0]))
        # 5th WAN dial is paced; wait_time is ~0.10s.
        self.assertFalse(pacer.take(("198.51.100.20", 6881), clock[0]))
        self.assertAlmostEqual(pacer.wait_time(clock[0]), 0.10, places=3)

        # Loopback bypasses pacing completely without consuming tokens.
        for i in range(20):
            self.assertTrue(pacer.take(("127.0.0.1", 6881 + i), clock[0]))
            self.assertTrue(pacer.take(("::1", 6881 + i), clock[0]))
        self.assertFalse(pacer.take(("198.51.100.21", 6881), clock[0]))

        # After 0.10s, exactly 1 token refills.
        clock[0] += 0.10
        self.assertTrue(pacer.take(("198.51.100.21", 6881), clock[0]))
        self.assertFalse(pacer.take(("198.51.100.22", 6881), clock[0]))


class HappyEyeballsSafetyTests(unittest.IsolatedAsyncioTestCase):
    async def test_no_speculative_utp_when_disabled_or_budget_full(self):
        utp_calls = []

        class FakeWriter:
            def close(self):
                pass

            async def wait_closed(self):
                pass

        class FakeUtp:
            async def connect(self, address, timeout=5.0):
                utp_calls.append(address)
                return object(), FakeWriter()

        async def slow_tcp(host, port):
            await asyncio.sleep(0.12)
            return object(), FakeWriter()

        # allow_speculative_utp=False: even when TCP exceeds stagger (0.03s),
        # no speculative UDP SYN is sent; TCP wins cleanly with 0 uTP calls.
        with patch("cbtorrent.client.open_fast_connection", side_effect=slow_tcp):
            _, _, won = await _connect_happy_eyeballs(
                ("198.51.100.5", 6881), FakeUtp(), 1.0,
                stagger=0.03, allow_speculative_utp=False)
        self.assertEqual(won, "tcp")
        self.assertEqual(utp_calls, [])

        # Saturated utp_race_budget also skips speculative uTP race.
        busy_sem = asyncio.Semaphore(0)
        with patch("cbtorrent.client.open_fast_connection", side_effect=slow_tcp):
            _, _, won = await _connect_happy_eyeballs(
                ("198.51.100.6", 6881), FakeUtp(), 1.0,
                stagger=0.03, allow_speculative_utp=True, utp_race_budget=busy_sem)
        self.assertEqual(won, "tcp")
        self.assertEqual(utp_calls, [])

        # When TCP actually fails, uTP fallback still runs immediately!
        async def refused_tcp(host, port):
            raise ConnectionRefusedError("refused")

        with patch("cbtorrent.client.open_fast_connection", side_effect=refused_tcp):
            _, _, won = await _connect_happy_eyeballs(
                ("198.51.100.7", 6881), FakeUtp(), 1.0,
                stagger=0.03, allow_speculative_utp=False)
        self.assertEqual(won, "utp")
        self.assertEqual(utp_calls, [("198.51.100.7", 6881)])


class FlowNetRouterSafetyTests(unittest.TestCase):
    def test_router_safe_dial_concurrency_and_deep_bufferbloat_backoff(self):
        clock = [0.0]
        policy = FlowNetPolicy(epoch_seconds=0.5, clock=lambda: clock[0])
        self.assertLessEqual(policy.start_slots, 16)
        self.assertLessEqual(policy.dial_concurrency(64), 10)

        peers = [("198.51.100." + str(10 + i), 6881) for i in range(10)]
        for p in peers:
            policy.stream_started(p)
            for b in range(8):
                policy.record_telemetry(p, 0, BLOCK_SIZE, 0.020, 4, clock[0] + b * 0.002)
            policy.observe(p, 256 * 1024, 0.04)

        # Steady-state half-open dial cap stays lean (<= 6).
        self.assertLessEqual(policy.dial_concurrency(64), 6)

        # Baseline healthy epoch, then probe upward on a peer.
        policy._active_peers_snapshot = tuple(peers[:6])
        clock[0] += 0.6
        policy.record_bytes(4 * 1024 * 1024)
        policy.peers[peers[0]].probe_window = 64

        # Inject severe home-router bufferbloat (> 250 ms excess delay across active peers).
        for _ in range(4):
            for p in peers[:6]:
                st = policy.peers[p]
                st.ewma_rtt = 0.320
                st.last_inflight = 4
            clock[0] += 0.6
            policy.record_bytes(1_500_000)

        # Must back off deeply (< 0.60), cut dial concurrency to 2, trim slots, and clear probe_window!
        self.assertGreaterEqual(policy.bufferbloat_events, 3)
        self.assertLess(policy.congestion_scale, 0.60)
        self.assertEqual(policy.dial_concurrency(64), 2)
        self.assertLess(policy.slots, policy.start_slots)
        self.assertEqual(policy.peers[peers[0]].probe_window, 0)
        # pipeline_for must NOT re-enable probe_window while congested.
        _ = policy.pipeline_for(peers[0])
        self.assertEqual(policy.peers[peers[0]].probe_window, 0)


class DhtRouterSafetyTests(unittest.IsolatedAsyncioTestCase):
    async def test_dht_outbound_pacer_and_discovery_inflight_cap(self):
        clock = [50.0]
        node = DhtNode(clock=lambda: clock[0])
        # Loopback queries never consume WAN tokens.
        for _ in range(15):
            await node._pace_outbound(("127.0.0.1", 6881))
        self.assertEqual(node._out_tokens, node._out_burst)

        # Initial burst of 6 WAN queries succeeds without sleeping.
        for i in range(6):
            await node._pace_outbound(("198.51.100.1", 6881 + i))
        self.assertLess(node._out_tokens, 1.0)

        # DhtDiscovery caps concurrent UDP queries to 4 per address family.
        class _DummyTorrent:
            info_hash = b"\x11" * 20
            nodes = ()

        disc = DhtDiscovery(_DummyTorrent(), 6881, Metrics(), families=(4,))
        self.assertEqual(disc.nodes[4]._slots._value, 4)


if __name__ == "__main__":
    unittest.main()
