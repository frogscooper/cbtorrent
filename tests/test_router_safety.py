"""Regression tests for home-router / NAT safety controls:

1. Token-bucket WAN dial pacing (loopback bypass).
2. Bounded Happy Eyeballs speculative uTP racing (protects router UDP NAT).
3. FlowNet router-safe half-open limits, deep bufferbloat backoff, and
   probe_window suppression during shared-link congestion.
4. DHT outbound UDP query pacing and bounded per-family inflight queries.
"""
import ast
import asyncio
import random
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from cbtorrent.client import DialPacer, _connect_happy_eyeballs, download
from cbtorrent.dht import DhtDiscovery, DhtNode
from cbtorrent.metainfo import create
from cbtorrent.metrics import Metrics
from cbtorrent.neural import BLOCK_SIZE, FlowNetPolicy
from cbtorrent.seeder import FileSource, SeedServer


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

        # Once queues clear cleanly across peers for a couple epochs,
        # congestion_scale recovers at +0.10/epoch.
        before_recovery = policy.congestion_scale
        for p in peers[:6]:
            st = policy.peers[p]
            st.ewma_rtt = st.min_rtt
            st.queue_history.clear()
        policy._last_sbd_corr = None
        clock[0] += 0.6
        policy.record_bytes(4 * 1024 * 1024)
        self.assertAlmostEqual(policy.congestion_scale, min(1.0, before_recovery + 0.10), places=3)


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


class LocalIsolationTests(unittest.IsolatedAsyncioTestCase):
    async def test_local_only_guard_skips_port_mapper_and_lsd(self):
        """Loopback-only downloads never touch the home router (UPnP/PCP/NAT-PMP) or LAN LSD."""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            src = root / "src.bin"
            payload = random.Random(7).randbytes(4 * 16384)
            src.write_bytes(payload)
            torrent = create(src, root / "t.torrent", piece_length=16384)
            source = FileSource(torrent, src)
            seeder = SeedServer(torrent, source)
            port = await seeder.start("127.0.0.1", 0)
            try:
                with (
                    patch("cbtorrent.client.PortMapper") as mock_mapper,
                    patch("cbtorrent.client.LsdDiscovery") as mock_lsd,
                ):
                    report = await download(
                        torrent, [("127.0.0.1", port)], root / "out.bin",
                        use_trackers=False, use_dht=False,
                        port_mapping=True, use_lsd=True, listen_host="0.0.0.0",
                        timeout=5.0, piece_timeout=10.0,
                    )
                self.assertTrue(report["complete"])
                self.assertEqual((root / "out.bin").read_bytes(), payload)
                mock_mapper.assert_not_called()
                mock_lsd.assert_not_called()
            finally:
                await seeder.close()
                source.close()

    def test_suite_never_leaks_router_or_wan_discovery(self):
        """Static guard: test_*/benchmark downloads must disable DHT, PortMapper, and LAN LSD."""
        tests_dir = Path(__file__).resolve().parent
        leaks = []
        for path in sorted(tests_dir.glob("test_*.py")):
            src = path.read_text(encoding="utf-8")
            tree = ast.parse(src, filename=str(path))
            for fn_node in ast.walk(tree):
                if not isinstance(fn_node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    continue
                if fn_node.name == "test_local_only_guard_skips_port_mapper_and_lsd":
                    continue
                fn_src = ast.get_source_segment(src, fn_node) or ""
                for node in ast.walk(fn_node):
                    if not isinstance(node, ast.Call):
                        continue
                    func = node.func
                    name = func.id if isinstance(func, ast.Name) else (
                        func.attr if isinstance(func, ast.Attribute) else None)
                    if name not in ("download", "download_magnet"):
                        continue
                    kws = {kw.arg: ast.unparse(kw.value) for kw in node.keywords if kw.arg}
                    has_kwargs = any(kw.arg is None for kw in node.keywords)
                    # Helpers that pass **options must set the safety flags inside `options = dict(...)`.
                    if has_kwargs and not kws:
                        for req in ("use_dht=False", "use_lsd=False", "port_mapping=False"):
                            if req not in fn_src:
                                leaks.append(f"{path.name}:{node.lineno} missing {req} in options")
                        continue
                    if kws.get("use_dht") != "False":
                        leaks.append(f"{path.name}:{node.lineno} {name}() missing use_dht=False")
                    if kws.get("port_mapping") != "False":
                        leaks.append(f"{path.name}:{node.lineno} {name}() missing port_mapping=False")
                    lsd_ok = (
                        kws.get("use_lsd") == "False"
                        or "lsd_options" in kws
                        or "FakeLsd" in fn_src
                    )
                    if not lsd_ok:
                        leaks.append(f"{path.name}:{node.lineno} {name}() missing use_lsd=False")
        self.assertEqual(leaks, [], "Test suite leaks router/WAN traffic:\n" + "\n".join(leaks))


if __name__ == "__main__":
    unittest.main()
