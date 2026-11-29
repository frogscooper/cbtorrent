"""Tests for Milestone 2: shared-bottleneck bufferbloat control, outbound Tit-for-Tat, and NetworkPriors."""
import asyncio
import json
import os
import struct
import tempfile
import unittest
from pathlib import Path

from cbtorrent.client import download
from cbtorrent.metainfo import create
from cbtorrent.metrics import Metrics
from cbtorrent.neural import NeuralPolicy
from cbtorrent.policy import Observation
from cbtorrent.priors import MAX_PRIOR_BYTES, MAX_PRIOR_WEIGHT, NetworkPriors
from cbtorrent.seeder import FileSource, SeedServer
from cbtorrent.storage import Storage
from cbtorrent.titfortat import ChokeController
from cbtorrent.wire import BLOCK_SIZE, PROTOCOL, Peer, message


class BufferbloatControlTests(unittest.TestCase):
    def test_correlated_rtt_inflation_backs_off_and_recovers(self):
        clock = [0.0]
        policy = NeuralPolicy(start_slots=8, max_slots=32, epoch_seconds=1.0, clock=lambda: clock[0])
        peers = [("127.0.0.1", 7000 + i) for i in range(4)]

        # Establish clean baseline min_rtt (~40 ms) across 4 peers.
        for p in peers:
            policy.stream_started(p)
            for b in range(6):
                policy.record_telemetry(p, 0, BLOCK_SIZE, 0.040, 8, clock[0])
        policy._active_peers_snapshot = tuple(peers)

        # Normal epoch: no bloat, slots expand.
        policy.record_bytes(1024 * 1024)
        clock[0] += 1.2
        policy.record_bytes(1024 * 1024)
        self.assertEqual(policy.bufferbloat_events, 0)
        self.assertEqual(policy.congestion_scale, 1.0)
        win_before = policy.pipeline_for(peers[0])

        # Simulate ISP downlink bufferbloat: >=60% (3/4) peers suffer +45ms RTT inflation (>1.35x).
        for p in peers[:3]:
            for _ in range(12):
                policy.record_telemetry(p, 1, BLOCK_SIZE, 0.095, 12, clock[0])

        slots_before_bloat = policy.slots
        clock[0] += 1.2
        policy.record_bytes(1024 * 1024)
        self.assertEqual(policy.bufferbloat_events, 1)
        self.assertLess(policy.congestion_scale, 1.0)
        self.assertLessEqual(policy.slots, slots_before_bloat)
        # Window caches were invalidated and congestion_scale shrinks BDP window.
        for p in peers:
            self.assertIsNone(policy.peers[p].cached_window)
        win_bloated = policy.pipeline_for(peers[0])
        self.assertLessEqual(win_bloated, win_before)

        # Recover: queuing drains back to 40 ms across all peers -> congestion_scale relaxes.
        for p in peers:
            for _ in range(25):
                policy.record_telemetry(p, 2, BLOCK_SIZE, 0.041, 8, clock[0])
        scale_after_bloat = policy.congestion_scale
        clock[0] += 1.2
        policy.record_bytes(2 * 1024 * 1024)
        self.assertEqual(policy.bufferbloat_events, 1)
        self.assertGreater(policy.congestion_scale, scale_after_bloat)

    def test_loopback_micro_jitter_does_not_false_trigger_bufferbloat(self):
        clock = [0.0]
        policy = NeuralPolicy(start_slots=6, max_slots=24, epoch_seconds=1.0, clock=lambda: clock[0])
        peers = [("127.0.0.1", 8000 + i) for i in range(4)]
        for p in peers:
            policy.stream_started(p)
            for _ in range(5):
                policy.record_telemetry(p, 0, BLOCK_SIZE, 0.001, 4, clock[0])
            # 3x relative jump on loopback (1ms -> 3ms), but absolute delta is only 2ms (< 15ms floor).
            for _ in range(10):
                policy.record_telemetry(p, 0, BLOCK_SIZE, 0.003, 4, clock[0])
        policy._active_peers_snapshot = tuple(peers)
        policy.record_bytes(512 * 1024)
        clock[0] += 1.2
        policy.record_bytes(512 * 1024)
        self.assertEqual(policy.bufferbloat_events, 0)
        self.assertEqual(policy.congestion_scale, 1.0)


class TitForTatTests(unittest.IsolatedAsyncioTestCase):
    def test_choke_controller_ranks_reciprocity_and_rotates_optimistic_slot(self):
        now = [100.0]
        ctrl = ChokeController(max_slots=3, rechoke_interval=10.0, optimistic_interval=30.0,
                               clock=lambda: now[0])
        peers = [("127.0.0.1", 9000 + i) for i in range(5)]
        obs = {
            peers[0]: Observation(verified_bytes=500_000),
            peers[1]: Observation(verified_bytes=300_000),
            peers[2]: Observation(verified_bytes=100_000),
            peers[3]: Observation(verified_bytes=0),
            peers[4]: Observation(verified_bytes=0),
        }
        chosen1 = ctrl.select_unchoked(peers, obs)
        self.assertEqual(len(chosen1), 3)
        # Top 2 regular slots go to highest contributors; 1 optimistic slot from remaining.
        self.assertIn(peers[0], chosen1)
        self.assertIn(peers[1], chosen1)
        opt1 = (chosen1 - {peers[0], peers[1]}).pop()
        self.assertIn(opt1, peers[2:])

        # Advance past optimistic_interval; optimistic slot rotates to another peer.
        now[0] += 35.0
        obs[peers[0]].verified_bytes += 500_000
        obs[peers[1]].verified_bytes += 300_000
        chosen2 = ctrl.select_unchoked(peers, obs)
        self.assertEqual(len(chosen2), 3)
        self.assertIn(peers[0], chosen2)
        self.assertIn(peers[1], chosen2)
        opt2 = (chosen2 - {peers[0], peers[1]}).pop()
        self.assertNotEqual(opt1, opt2)

        # Now peer 3 surges ahead in recent delta bytes and earns a regular slot!
        now[0] += 15.0
        obs[peers[3]].verified_bytes += 900_000
        chosen3 = ctrl.select_unchoked(peers, obs)
        self.assertIn(peers[3], chosen3)
        self.assertEqual(len(chosen3), 3)

    async def test_outbound_tit_for_tat_reciprocates_with_strict_leecher(self):
        """Real loopback TCP test: strict leecher holds piece 1 and refuses to unchoke
        until we advertise HAVE(0), unchoke it, and upload verified piece 0."""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            piece_len = 32768
            payload = bytes((i * 41 + 7) % 256 for i in range(2 * piece_len))
            src = root / "full.bin"
            src.write_bytes(payload)
            torrent = create(src, root / "t.torrent", piece_length=piece_len)

            # Peer A: partial seeder that only has piece 0.
            partial_a = FileSource(torrent, src)
            self.addCleanup(partial_a.close)
            partial_a.verified = {0}
            seed_a = SeedServer(torrent, partial_a)
            seed_a_port = await seed_a.start("127.0.0.1", 0)
            self.addAsyncCleanup(seed_a.close)

            # Peer B: strict tit-for-tat leecher holding piece 1, demanding piece 0 before unchoking.
            leecher_got = bytearray(piece_len)
            leecher_received_offsets = set()
            leecher_unchoked_client = asyncio.Event()

            async def handle_strict_leecher(reader, writer):
                try:
                    hs = await reader.readexactly(68)
                    if hs[:20] != PROTOCOL or hs[28:48] != torrent.info_hash:
                        return
                    writer.write(PROTOCOL + bytes(8) + torrent.info_hash + b"-LT0001-strictleech!")
                    # Bitfield: only piece 1 (bit 1 = 0x40 in MSB-first bitfield of 2 pieces).
                    writer.write(message(5, bytes([0x40])))
                    await writer.drain()

                    sent_interest = False
                    sent_requests = False
                    unchoked_remote = False
                    while True:
                        raw_len = await reader.readexactly(4)
                        size = struct.unpack("!I", raw_len)[0]
                        if size == 0:
                            continue
                        body = await reader.readexactly(size)
                        kind, data = body[0], body[1:]
                        if kind == 4 and len(data) == 4:
                            idx = struct.unpack("!I", data)[0]
                            if idx == 0 and not sent_interest:
                                sent_interest = True
                                writer.write(message(2))  # INTERESTED in piece 0!
                                await writer.drain()
                        elif kind == 1:  # Client unchoked us!
                            if sent_interest and not sent_requests:
                                sent_requests = True
                                for off in range(0, piece_len, BLOCK_SIZE):
                                    writer.write(message(6, struct.pack("!III", 0, off, BLOCK_SIZE)))
                                await writer.drain()
                        elif kind == 7:  # Client uploaded a block of piece 0!
                            idx, off = struct.unpack("!II", data[:8])
                            block = data[8:]
                            if idx == 0:
                                leecher_got[off:off + len(block)] = block
                                leecher_received_offsets.add(off)
                                if len(leecher_received_offsets) == piece_len // BLOCK_SIZE and not unchoked_remote:
                                    if bytes(leecher_got) == payload[:piece_len]:
                                        unchoked_remote = True
                                        leecher_unchoked_client.set()
                                        writer.write(message(1))  # Reciprocate: UNCHOKE client!
                                        await writer.drain()
                        elif kind == 6 and unchoked_remote:
                            idx, off, length = struct.unpack("!III", data)
                            if idx == 1:
                                start = piece_len + off
                                writer.write(message(7, struct.pack("!II", 1, off) + payload[start:start + length]))
                                await writer.drain()
                except (asyncio.IncompleteReadError, ConnectionError, OSError):
                    pass
                finally:
                    writer.close()

            leecher_server = await asyncio.start_server(handle_strict_leecher, "127.0.0.1", 0)
            self.addAsyncCleanup(leecher_server.close)
            leecher_port = leecher_server.sockets[0].getsockname()[1]

            out = root / "downloaded.bin"
            report = await download(
                torrent,
                [("127.0.0.1", seed_a_port), ("127.0.0.1", leecher_port)],
                out,
                timeout=5.0,
                piece_timeout=10.0,
                max_connections=4,
            )

            self.assertTrue(leecher_unchoked_client.is_set())
            self.assertEqual(bytes(leecher_got), payload[:piece_len])
            self.assertEqual(out.read_bytes(), payload)
            self.assertGreaterEqual(report["uploaded_bytes"], piece_len)

    async def test_outbound_peer_refuses_unverified_or_choked_upload_requests(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            piece_len = 32768
            payload = b"A" * (2 * piece_len)
            src = root / "s.bin"
            src.write_bytes(payload)
            torrent = create(src, root / "s.torrent", piece_length=piece_len)
            storage = Storage(torrent, root / "out.bin")
            self.addCleanup(storage.close)
            storage.write(0, payload[:piece_len])  # piece 0 verified, piece 1 NOT verified

            # Fake connected pair over loopback.
            received = []
            async def echo_sink(reader, writer):
                try:
                    while True:
                        chunk = await reader.read(4096)
                        if not chunk:
                            break
                        received.append(chunk)
                finally:
                    writer.close()

            srv = await asyncio.start_server(echo_sink, "127.0.0.1", 0)
            self.addAsyncCleanup(srv.close)
            port = srv.sockets[0].getsockname()[1]
            r, w = await asyncio.open_connection("127.0.0.1", port)
            async def close_writer():
                w.close()
                await w.wait_closed()
            self.addAsyncCleanup(close_writer)

            # Inject synthetic incoming frames into a StreamReader.
            fake_in = asyncio.StreamReader()
            metrics = Metrics()
            peer = Peer(fake_in, w, torrent, metrics, 2.0, upload_source=storage)
            peer.handshake_done = True

            # 1) Request while choked -> MUST NOT serve.
            fake_in.feed_data(message(2))  # INTERESTED
            fake_in.feed_data(message(6, struct.pack("!III", 0, 0, BLOCK_SIZE)))
            await peer.receive()
            await peer.receive()
            self.assertEqual(metrics.uploaded_bytes, 0)

            # 2) Unchoke, then request UNVERIFIED piece 1 -> MUST NOT serve.
            await peer.set_choking(False)
            fake_in.feed_data(message(6, struct.pack("!III", 1, 0, BLOCK_SIZE)))
            await peer.receive()
            self.assertEqual(metrics.uploaded_bytes, 0)

            # 3) Request out-of-bounds offset on piece 0 -> MUST NOT serve.
            fake_in.feed_data(message(6, struct.pack("!III", 0, piece_len - 8, BLOCK_SIZE)))
            await peer.receive()
            self.assertEqual(metrics.uploaded_bytes, 0)

            # 4) Valid request on verified piece 0 -> served!
            fake_in.feed_data(message(6, struct.pack("!III", 0, 0, BLOCK_SIZE)))
            await peer.receive()
            self.assertEqual(metrics.uploaded_bytes, BLOCK_SIZE)


class NetworkPriorsTests(unittest.TestCase):
    def test_save_load_decay_privacy_and_validation(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            path = root / "priors.json"
            priors = NetworkPriors(path)
            ok = priors.save(
                connect_p90_s=0.145,
                accepted_slots=14,
                source_yield={
                    ("tracker", False): [80.0, 100.0],
                    ("dht", True): [10.0, 50.0],
                    ("malicious_source", False): [5.0, 5.0],
                },
            )
            self.assertTrue(ok)
            raw_text = path.read_text(encoding="utf-8")
            self.assertLessEqual(len(raw_text), MAX_PRIOR_BYTES)
            parsed = json.loads(raw_text)
            # Only non-identifying aggregate keys exist.
            self.assertEqual(set(parsed.keys()), {"version", "connect_p90_s", "accepted_slots", "source_yield"})
            self.assertNotIn("malicious_source:v4", parsed["source_yield"])

            loaded = priors.load()
            self.assertAlmostEqual(loaded["connect_p90_s"], 0.145, places=3)
            self.assertEqual(loaded["accepted_slots"], 14)
            # Attempts decayed to <= MAX_PRIOR_WEIGHT so live evidence dominates.
            succ, att = loaded["source_yield"][("tracker", False)]
            self.assertLessEqual(att, MAX_PRIOR_WEIGHT + 1e-6)
            self.assertAlmostEqual(succ / att, 0.8, places=2)

            # Symlinks, corrupt JSON, and oversized files are rejected safely.
            link = root / "link.json"
            os.symlink(path, link)
            self.assertEqual(NetworkPriors(link).load(), {})
            self.assertFalse(NetworkPriors(link).save(accepted_slots=10))

            bad = root / "corrupt.json"
            bad.write_text("{not-json", encoding="utf-8")
            self.assertEqual(NetworkPriors(bad).load(), {})

            big = root / "big.json"
            big.write_bytes(b" " * (MAX_PRIOR_BYTES + 10))
            self.assertEqual(NetworkPriors(big).load(), {})

    def test_neural_policy_warm_starts_and_persists_priors(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "priors.json"
            priors = NetworkPriors(path)

            # First session learns link stats and finishes.
            clock = [0.0]
            p1 = NeuralPolicy(start_slots=4, max_slots=32, epoch_seconds=1.0,
                              clock=lambda: clock[0], priors=priors)
            for i in range(5):
                p1.observe_connect(("198.51.100.1", 6000 + i), 0.12, source="tracker")
            p1.record_bytes(1024 * 1024)
            clock[0] += 1.2
            p1.record_bytes(1024 * 1024)
            p1.accepted = 12
            p1.finish()
            self.assertTrue(path.exists())

            # Second session warm-starts with bounded slots and decayed source priors.
            p2 = NeuralPolicy(start_slots=4, max_slots=32, priors=priors)
            self.assertGreater(p2.slots, 4)
            self.assertLessEqual(p2.slots, 12)
            self.assertIn(("tracker", False), p2.discovery.buckets)
            self.assertLessEqual(p2.discovery.buckets[("tracker", False)][1], MAX_PRIOR_WEIGHT + 1e-6)


if __name__ == "__main__":
    unittest.main()
