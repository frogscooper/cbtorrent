"""CPU-saving scheduler helpers must give the policy exactly what the old rescans gave."""
import asyncio
import random
import socket
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from cbtorrent import client
from cbtorrent.client import UntriedPeers, download, rarity_buckets, tail_availability
from cbtorrent.metainfo import create
from cbtorrent.metrics import Metrics
from cbtorrent.neural import FlowNetPolicy
from cbtorrent.seeder import FileSource, SeedServer
from cbtorrent.wire import Peer, iter_mask_indices, message


def reference_buckets(masks, num_pieces):
    """The pre-change rebuild: count every set bit, then group pieces by count."""
    counts = [0] * num_pieces
    for mask in masks:
        for index in iter_mask_indices(mask):
            counts[index] += 1
    by_count = {}
    for index, count in enumerate(counts):
        by_count[count] = by_count.get(count, 0) | (1 << index)
    return tuple(by_count[count] for count in sorted(by_count))


def reference_tail(sessions, tail_mask):
    return {address: frozenset(iter_mask_indices(session.available_mask & tail_mask))
            for address, session in sessions.items()}


def reference_unexplored(peers, retired, busy, sessions, observations, retry_at, now):
    return sum(1 for p in peers if p not in retired and p not in busy and p not in sessions
               and p not in observations and retry_at.get(p, 0) <= now)


class _Session:
    def __init__(self, mask):
        self.available_mask = mask


class HelperEquivalenceTests(unittest.TestCase):
    def test_rarity_buckets_match_per_bit_counting(self):
        rng = random.Random(7)
        for num_pieces in (1, 7, 64, 65, 300, 2048):
            full = (1 << num_pieces) - 1
            for peers in (0, 1, 2, 3, 15, 16, 17, 64, 127):
                masks = []
                for _ in range(peers):
                    kind = rng.random()
                    if kind < 0.1:
                        masks.append(0)
                    elif kind < 0.2 and masks:
                        masks.append(masks[-1])  # identical bitfields
                    else:
                        density = rng.random()
                        masks.append(sum(1 << i for i in range(num_pieces) if rng.random() < density))
                with self.subTest(num_pieces=num_pieces, peers=peers):
                    self.assertEqual(rarity_buckets(masks, full), reference_buckets(masks, num_pieces))

    def test_tail_availability_matches_and_is_immutable(self):
        rng = random.Random(11)
        for _ in range(200):
            num_pieces = rng.randint(1, 200)
            tail_mask = rng.getrandbits(num_pieces) or 1
            sessions = {("10.0.0.1", port): _Session(rng.choice((0, (1 << num_pieces) - 1,
                                                                    rng.getrandbits(num_pieces))))
                        for port in range(1, rng.randint(1, 40))}
            got = tail_availability(sessions, tail_mask)
            self.assertEqual(got, reference_tail(sessions, tail_mask))
            self.assertEqual(list(got), list(sessions))
            self.assertTrue(all(isinstance(value, frozenset) for value in got.values()))

    def test_untried_peers_match_full_rescan_under_random_updates(self):
        rng = random.Random(3)
        for _ in range(50):
            peers = [("10.0.0.%d" % i, 6881) for i in range(rng.randint(0, 30))]
            observations = {p: object() for p in peers if rng.random() < 0.2}
            untried = UntriedPeers(peers, observations)
            retired, sessions, retry_at, busy = set(), {}, {}, set()
            for step in range(300):
                action = rng.random()
                if action < 0.15 and len(peers) < 500:
                    address = ("10.1.%d.%d" % (step, rng.randint(0, 9)), 6881)
                    if address not in peers:
                        peers.append(address)
                        untried.add(address)
                elif action < 0.4 and peers:
                    observations.setdefault(rng.choice(peers), object())
                elif action < 0.5 and peers:
                    retired.add(rng.choice(peers))
                elif action < 0.65 and peers:
                    address = rng.choice(peers)
                    if address in sessions:
                        del sessions[address]
                    else:
                        sessions[address] = object()
                elif action < 0.8 and peers:
                    retry_at[rng.choice(peers)] = rng.uniform(0, 10)
                elif peers:
                    busy = set(rng.sample(peers, rng.randint(0, min(5, len(peers)))))
                now = rng.uniform(0, 10)
                self.assertEqual(untried.count(retired, busy, sessions, retry_at, now),
                                 reference_unexplored(peers, retired, busy, sessions, observations, retry_at, now))


class _Writer:
    def __init__(self, fail=False):
        self.frames, self.drains, self.fail, self.closing = [], 0, fail, False

    def write(self, data):
        if self.fail:
            raise ConnectionResetError("gone")
        self.frames.append(bytes(data))

    async def drain(self):
        self.drains += 1

    def is_closing(self):
        return self.closing

    def get_extra_info(self, name, default=None):
        return ("127.0.0.1", 1) if name == "peername" else default


class _Torrent:
    hashes = [b"\0" * 20] * 16
    info_hash = b"\1" * 20

    def piece_size(self, index):
        return 16384


def _peer(writer):
    peer = Peer(object(), writer, _Torrent(), Metrics(), 5.0)
    peer.handshake_done = peer.seen_message = True
    return peer


class HaveFanOutTests(unittest.IsolatedAsyncioTestCase):
    async def test_have_is_sent_once_only_to_peers_missing_the_piece(self):
        writer = _Writer()
        peer = _peer(writer)
        peer.available_mask = 1 << 3
        self.assertFalse(peer.advertise_have_nowait(3))  # it already has piece 3
        self.assertTrue(peer.advertise_have_nowait(5))  # stream writers always drain
        self.assertFalse(peer.advertise_have_nowait(5))  # never advertised twice
        await peer.drain()
        self.assertEqual(writer.frames, [message(4, (5).to_bytes(4, "big"))])
        self.assertEqual(writer.drains, 1)
        self.assertEqual(peer.sent_bytes, 9)
        await peer.advertise_have(6)
        self.assertEqual(writer.frames[-1], message(4, (6).to_bytes(4, "big")))
        self.assertEqual(writer.drains, 2)

    async def test_closed_connection_is_reported_not_written(self):
        writer = _Writer()
        writer.closing = True
        peer = _peer(writer)
        peer.handshake_done = peer.seen_message = True
        self.assertFalse(peer.advertise_have_nowait(1))
        writer.closing = False
        writer.fail = True
        with self.assertRaises(ConnectionResetError):
            peer.advertise_have_nowait(2)
        with self.assertRaises(ConnectionResetError):
            await peer.send(b"x")

    async def test_seed_server_have_reaches_healthy_peers_when_one_fails(self):
        good, bad = _Writer(), _Writer(fail=True)
        server = SeedServer.__new__(SeedServer)
        server.peers = {_peer(good), _peer(bad)}
        results = await server.have(9)
        self.assertEqual(good.frames, [message(4, (9).to_bytes(4, "big"))])
        self.assertEqual(sorted(type(r).__name__ for r in results), ["ConnectionResetError", "NoneType"])


class _CheckedUntried(UntriedPeers):
    checks = 0

    def __init__(self, peers, observations):
        super().__init__(peers, observations)
        self.peers, self.observations = peers, observations

    def count(self, retired, busy, sessions, retry_at, now):
        got = super().count(retired, busy, sessions, retry_at, now)
        expected = reference_unexplored(self.peers, retired, busy, sessions, self.observations, retry_at, now)
        assert got == expected, (got, expected)
        type(self).checks += 1
        return got


class _RecordingPolicy(FlowNetPolicy):
    """FlowNet, recording every scheduling context it is handed."""

    def __init__(self):
        super().__init__()
        self.contexts = []

    def choose_with_context(self, peers, observations, context):
        self.contexts.append(context)
        return super().choose_with_context(peers, observations, context)

    def continue_stream(self, peer, context, idle):
        self.contexts.append(context)
        return super().continue_stream(peer, context, idle)

    def max_pieces_for(self, peer, context):
        self.contexts.append(context)
        return super().max_pieces_for(peer, context)


class SwarmSchedulingTests(unittest.IsolatedAsyncioTestCase):
    async def test_policy_inputs_equal_full_rescans_in_a_partial_swarm(self):
        """Every rarity rebuild, tail map, and unexplored count matches the old rescans."""
        # Registered first so it runs last: Windows cannot delete files the
        # seed servers and sources still hold until their cleanups close them.
        tmpdir = tempfile.TemporaryDirectory()
        self.addCleanup(tmpdir.cleanup)
        tmp = tmpdir.name
        root = Path(tmp)
        src = root / "src.bin"
        src.write_bytes(random.Random(5).randbytes(96 * 16384 + 1000))
        torrent = create(src, root / "t.torrent", piece_length=16384)
        count = len(torrent.hashes)
        rng = random.Random(9)
        source = FileSource(torrent, src)
        self.addCleanup(source.close)
        servers, sources = [], []
        for share in (1.0, 1.0, 0.3, 0.5, 0.6, 0.7):
            part = source
            if share < 1.0:
                part = FileSource.__new__(FileSource)
                part.__dict__.update(source.__dict__)
                part.verified = set(rng.sample(range(count), int(count * share)))
            sources.append(part)
            servers.append(SeedServer(torrent, part, max_clients=8))
        ports = [await server.start("127.0.0.1", 0) for server in servers]
        for server in servers:
            self.addAsyncCleanup(server.close)
        dead = []
        for _ in range(3):
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
                dead.append(sock.getsockname()[1])

        rebuilds, tails, haves = [0], [0], []
        real_buckets, real_have = client.rarity_buckets, Peer.advertise_have_nowait

        def checked_buckets(masks, full_mask):
            got = real_buckets(masks, full_mask)
            self.assertEqual(got, reference_buckets(masks, full_mask.bit_length()))
            rebuilds[0] += 1
            return got

        def checked_tail(sessions, tail_mask):
            got = tail_availability(sessions, tail_mask)
            self.assertEqual(got, reference_tail(sessions, tail_mask))
            tails[0] += 1
            return got

        def recorded_have(peer, index, *args, **kwargs):
            sent = real_have(peer, index, *args, **kwargs)
            if index in peer._advertised:
                haves.append((id(peer), index))
            return sent

        policy = _RecordingPolicy()
        _CheckedUntried.checks = 0
        with (mock.patch.object(client, "rarity_buckets", checked_buckets),
              mock.patch.object(client, "tail_availability", checked_tail),
              mock.patch.object(client, "UntriedPeers", _CheckedUntried),
              mock.patch.object(Peer, "advertise_have_nowait", recorded_have)):
            report = await download(
                torrent, [("127.0.0.1", p) for p in ports + dead], root / "out.bin",
                policy=policy, use_trackers=False, use_dht=False, use_pex=False,
                use_lsd=False, port_mapping=False, listen_host="127.0.0.1",
                timeout=5, piece_timeout=20, retry_delay=0.05)
        self.assertTrue(report["complete"])
        self.assertEqual((root / "out.bin").read_bytes(), src.read_bytes())
        self.assertGreater(rebuilds[0], 0)
        self.assertGreater(tails[0], 0)
        self.assertGreater(_CheckedUntried.checks, 0)
        self.assertTrue(policy.contexts)
        # A HAVE fan-out never repeats a piece to the same connection.
        self.assertTrue(haves)
        self.assertEqual(len(haves), len(set(haves)))


if __name__ == "__main__":
    unittest.main()
