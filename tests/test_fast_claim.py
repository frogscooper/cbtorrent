"""Fast-path piece claims must agree with the full SchedulingContext decision."""
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from cbtorrent.client import download
from cbtorrent.metainfo import create
from cbtorrent.neural import FlowNetPolicy
from cbtorrent.policy import SchedulingContext
from cbtorrent.seeder import FileSource, SeedServer


class FastContinueEquivalenceTests(unittest.TestCase):
    def setUp(self):
        self.now = 100.0
        self.policy = FlowNetPolicy(clock=lambda: self.now)
        self.peer = ("127.0.0.1", 7000)

    def _prime(self, rate=2_000_000):
        self.policy.stream_started(self.peer)
        self.policy.observe(self.peer, 262144, 262144 / rate)

    def _ctx(self, unclaimed, concurrency, unexplored=0, active=None, piece_size=65536):
        return SchedulingContext(
            now=self.now, unclaimed_count=unclaimed, missing={}, available={},
            active=active or {}, concurrency=concurrency, piece_size=piece_size,
            total_pieces=1024, unexplored_count=unexplored, max_connections=16,
            avail_counts={self.peer: 512})

    def _fast(self, unclaimed, concurrency, idle, unexplored, ctx):
        return self.policy.continue_stream_fast(
            self.peer, unclaimed, concurrency, bool(idle), unexplored,
            16, unclaimed * ctx.piece_size)

    def test_fast_accept_matches_full_context_over_grid(self):
        self._prime()
        idle_peer = ("127.0.0.1", 7001)
        for concurrency in (1, 4, 8):
            threshold = max(4, 2 * concurrency)
            for unclaimed in (0, 1, 2 * concurrency, threshold, threshold + 1, 512):
                for idle in ((), (idle_peer,)):
                    for unexplored in (0, 3):
                        ctx = self._ctx(unclaimed, concurrency, unexplored)
                        fast = self._fast(unclaimed, concurrency, idle, unexplored, ctx)
                        full = self.policy.continue_stream(self.peer, ctx, list(idle))
                        expected = unclaimed > threshold and not idle and unexplored == 0
                        with self.subTest(concurrency=concurrency, unclaimed=unclaimed,
                                          idle=bool(idle), unexplored=unexplored):
                            self.assertEqual(fast is True, expected)
                            if fast is True:
                                self.assertTrue(full)

    def test_fast_path_defers_near_tail_idle_and_unexplored(self):
        self._prime()
        concurrency = 4
        threshold = max(4, 2 * concurrency)
        cases = (
            (threshold, (), 0),           # near the tail
            (threshold + 1, (("127.0.0.1", 7001),), 0),  # an idle peer may take over
            (threshold + 1, (), 1),       # an unexplored peer may be better
        )
        for unclaimed, idle, unexplored in cases:
            ctx = self._ctx(unclaimed, concurrency, unexplored)
            with self.subTest(unclaimed=unclaimed, idle=bool(idle), unexplored=unexplored):
                self.assertIsNone(self._fast(unclaimed, concurrency, idle, unexplored, ctx))

    def test_prefer_abundant_fast_matches_context_version(self):
        ctx = self._ctx(100, 4)
        # Unknown peer: both versions say yes.
        self.assertTrue(self.policy.prefer_abundant(self.peer, ctx))
        self.assertTrue(self.policy.prefer_abundant_fast(self.peer))
        # Measured peer: both versions agree with each other.
        self._prime()
        self.assertEqual(self.policy.prefer_abundant(self.peer, ctx),
                         self.policy.prefer_abundant_fast(self.peer))
        # High predicted hazard: both versions say yes. Train through the public
        # API so the native and pure-Python FlowNet heads stay in agreement.
        st = self.policy.peers[self.peer]
        st.pending_phi = [100.0] * self.policy.net.phi_dim
        self.policy.net.update_hazard(st.pending_phi, True)
        self.assertGreater(self.policy.net.predict_hazard(st.pending_phi), 0.35)
        self.assertTrue(self.policy.prefer_abundant(self.peer, ctx))
        self.assertTrue(self.policy.prefer_abundant_fast(self.peer))


class _ContextCheckingPolicy(FlowNetPolicy):
    """A custom policy that inspects every context handed to the stream hooks."""

    def __init__(self):
        super().__init__()
        self.continue_contexts = []
        self.abundant_contexts = []

    def continue_stream(self, peer, context, idle):
        self.continue_contexts.append(context)
        return super().continue_stream(peer, context, idle)

    def prefer_abundant(self, peer, context):
        self.abundant_contexts.append(context)
        return super().prefer_abundant(peer, context)


class FastClaimDownloadTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def _make_torrent(self, size=64 * 16384, piece_length=16384):
        payload = bytes((i * 29 + 7) % 256 for i in range(size))
        src = self.root / "src.bin"
        src.write_bytes(payload)
        torrent = create(src, self.root / "src.torrent", piece_length=piece_length)
        return src, payload, torrent

    async def _download(self, torrent, policy, name):
        source = FileSource(torrent, self.root / "src.bin")
        self.addCleanup(source.close)
        seeder = SeedServer(torrent, source)
        port = await seeder.start("127.0.0.1", 0)
        self.addAsyncCleanup(seeder.close)
        out = self.root / name
        report = await download(
            torrent, [("127.0.0.1", port)], out, policy=policy,
            use_trackers=False, use_dht=False, use_pex=False,
            use_lsd=False, port_mapping=False, listen_host="127.0.0.1",
            timeout=5, piece_timeout=20, concurrency=2, max_connections=4)
        self.assertTrue(report["complete"])
        return out

    async def test_custom_policy_still_gets_full_context_in_both_hooks(self):
        src, payload, torrent = self._make_torrent()
        policy = _ContextCheckingPolicy()
        out = await self._download(torrent, policy, "custom.bin")
        self.assertEqual(out.read_bytes(), payload)
        self.assertTrue(policy.continue_contexts)
        self.assertTrue(policy.abundant_contexts)
        for ctx in policy.continue_contexts + policy.abundant_contexts:
            self.assertIsInstance(ctx, SchedulingContext)
            self.assertGreater(ctx.now, 0)
            self.assertGreaterEqual(ctx.unclaimed_count, 0)
            self.assertGreaterEqual(ctx.concurrency, 1)
            self.assertEqual(ctx.piece_size, torrent.piece_length)
            self.assertIsInstance(ctx.active, dict)
            self.assertIsInstance(ctx.avail_counts, dict)

    async def test_base_policy_uses_fast_path_during_download(self):
        _, payload, torrent = self._make_torrent()
        calls = []
        real = FlowNetPolicy.continue_stream_fast

        def recording(policy, peer, unclaimed, concurrency, idle, unexplored,
                      max_connections, remaining_bytes):
            calls.append((unclaimed, concurrency, idle, unexplored))
            return real(policy, peer, unclaimed, concurrency, idle, unexplored,
                        max_connections, remaining_bytes)

        with mock.patch.object(FlowNetPolicy, "continue_stream_fast", recording):
            out = await self._download(torrent, FlowNetPolicy(), "fast.bin")
        self.assertEqual(out.read_bytes(), payload)
        self.assertTrue(calls)
        self.assertTrue(any(unclaimed > max(4, 2 * concurrency)
                            for unclaimed, concurrency, _, _ in calls))


if __name__ == "__main__":
    unittest.main()
