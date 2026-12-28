"""Tests for Tier 1 WAN speed upgrades:
- Happy Eyeballs TCP + uTP racing
- Reciprocity-aware Tit-for-Tat with dynamic upload slots & fast cold-start rotation
- Magnet-to-download warm peer handoff & adaptive BEP 9 pipelining
- FlowNet predictive endgame
- BEP 55 NAT hole-punching (`ut_holepunch`)
"""
import asyncio
from pathlib import Path
import random
import tempfile
from time import perf_counter
import unittest
from unittest import mock

from cbtorrent.bencode import decode, encode
from cbtorrent.client import _connect_happy_eyeballs, download
from cbtorrent.holepunch import (
    ERR_NO_SELF, ERR_NO_SUPPORT, ERR_NOT_CONNECTED, MSG_CONNECT, MSG_ERROR,
    MSG_RENDEZVOUS, HolepunchSession, pack_message, parse_message,
)
from cbtorrent.magnet import Magnet, download_magnet
from cbtorrent.metainfo import Torrent, create
from cbtorrent.neural import FlowNetPolicy
from cbtorrent.policy import Observation, SchedulingContext
from cbtorrent.seeder import FileSource, SeedServer
from cbtorrent.titfortat import ChokeController
from cbtorrent.utp import UtpEndpoint


class _DummyWriter:
    def __init__(self):
        self.closed = False

    def close(self):
        self.closed = True

    async def wait_closed(self):
        pass


class HappyEyeballsTests(unittest.IsolatedAsyncioTestCase):
    async def test_utp_wins_after_stagger_when_tcp_stalls(self):
        tcp_writer = _DummyWriter()
        utp_writer = _DummyWriter()
        tcp_cancelled = asyncio.Event()

        async def slow_tcp(_host, _port):
            try:
                await asyncio.sleep(5.0)
                return object(), tcp_writer
            except asyncio.CancelledError:
                tcp_cancelled.set()
                raise

        class FastUtp:
            async def connect(self, addr, timeout=1.0):
                await asyncio.sleep(0.01)
                return object(), utp_writer

        started = perf_counter()
        with mock.patch("cbtorrent.client.open_fast_connection", slow_tcp):
            _, writer, won = await _connect_happy_eyeballs(
                ("127.0.0.1", 6881), FastUtp(), timeout=2.0, stagger=0.05)
        elapsed = perf_counter() - started
        self.assertEqual(won, "utp")
        self.assertIs(writer, utp_writer)
        self.assertLess(elapsed, 0.5)
        self.assertTrue(tcp_cancelled.is_set())

    async def test_tcp_wins_before_stagger_without_starting_utp(self):
        tcp_writer = _DummyWriter()
        utp_called = False

        async def fast_tcp(_host, _port):
            return object(), tcp_writer

        class SpyUtp:
            async def connect(self, addr, timeout=1.0):
                nonlocal utp_called
                utp_called = True
                return object(), _DummyWriter()

        with mock.patch("cbtorrent.client.open_fast_connection", fast_tcp):
            _, writer, won = await _connect_happy_eyeballs(
                ("127.0.0.1", 6881), SpyUtp(), timeout=2.0, stagger=0.20)
        self.assertEqual(won, "tcp")
        self.assertIs(writer, tcp_writer)
        self.assertFalse(utp_called)

    async def test_tcp_refusal_triggers_utp_immediately(self):
        utp_writer = _DummyWriter()

        async def refused_tcp(_host, _port):
            raise ConnectionRefusedError("refused")

        class FastUtp:
            async def connect(self, addr, timeout=1.0):
                return object(), utp_writer

        started = perf_counter()
        with mock.patch("cbtorrent.client.open_fast_connection", refused_tcp):
            _, writer, won = await _connect_happy_eyeballs(
                ("127.0.0.1", 6881), FastUtp(), timeout=2.0, stagger=0.50)
        self.assertEqual(won, "utp")
        self.assertIs(writer, utp_writer)
        self.assertLess(perf_counter() - started, 0.25)

    async def test_download_auto_transport_connects_over_utp_when_tcp_absent(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        src = root / "src.bin"
        data = random.Random(11).randbytes(6 * 16384)
        src.write_bytes(data)
        torrent = create(src, root / "t.torrent", piece_length=16384)
        source = FileSource(torrent, src)
        self.addCleanup(source.close)
        seeder = SeedServer(torrent, source, enable_tcp=False, enable_utp=True)
        port = await seeder.start(host="127.0.0.1")
        self.addAsyncCleanup(seeder.close)
        out = root / "out.bin"
        report = await download(
            torrent, [("127.0.0.1", port)], out,
            transport="auto", use_trackers=False, use_dht=False, use_lsd=False,
            port_mapping=False, listen_host="127.0.0.1", timeout=5.0,
        )
        self.assertTrue(report["complete"])
        self.assertEqual(out.read_bytes(), data)
        self.assertGreaterEqual(report["transport_stats"].get("utp", {}).get("connections", 0), 1)


class ReciprocityTitForTatTests(unittest.TestCase):
    def test_marginal_reciprocity_prefers_higher_return_per_uploaded_byte(self):
        now = [100.0]
        ctrl = ChokeController(max_slots=2, clock=lambda: now[0])
        # p_eff returns 512 KiB for 128 KiB uploaded; p_hog returns 512 KiB for 2 MiB uploaded.
        p_eff = ("10.0.0.1", 6881)
        p_hog = ("10.0.0.2", 6881)
        p_idle = ("10.0.0.3", 6881)
        obs = {
            p_eff: Observation(verified_bytes=512 * 1024, seconds=1.0, samples=4),
            p_hog: Observation(verified_bytes=512 * 1024, seconds=1.0, samples=4),
            p_idle: Observation(verified_bytes=0, seconds=1.0, samples=0),
        }
        uploaded = {p_eff: 128 * 1024, p_hog: 2 * 1024 * 1024, p_idle: 0}
        chosen = ctrl.select_unchoked([p_hog, p_eff, p_idle], obs, uploaded_by_peer=uploaded)
        self.assertIn(p_eff, chosen)
        self.assertEqual(len(chosen), 2)  # 1 regular (p_eff) + 1 optimistic

    def test_dynamic_slots_scale_with_upload_bandwidth(self):
        now = [0.0]
        ctrl = ChokeController(min_slots=4, max_slots=12, dynamic_slots=True,
                               rechoke_interval=10.0, clock=lambda: now[0])
        peers = [(f"10.0.0.{i}", 6881) for i in range(1, 15)]
        obs = {p: Observation(verified_bytes=64 * 1024, seconds=1.0, samples=1) for p in peers}
        ctrl.select_unchoked(peers, obs, uploaded_by_peer={p: 0 for p in peers})
        self.assertEqual(ctrl.active_slots, 4)

        # Simulate 10 MiB uploaded in 10 s (~1024 KiB/s -> sqrt(1024/8) ~= 11 slots).
        now[0] = 10.0
        ul = {p: (10 * 1024 * 1024) // len(peers) for p in peers}
        chosen = ctrl.select_unchoked(peers, obs, uploaded_by_peer=ul)
        self.assertGreaterEqual(ctrl.active_slots, 10)
        self.assertEqual(len(chosen), ctrl.active_slots)

        # Drop upload to near zero -> contracts back to min_slots.
        now[0] = 20.0
        chosen2 = ctrl.select_unchoked(peers, obs, uploaded_by_peer=ul)
        self.assertEqual(ctrl.active_slots, 4)
        self.assertEqual(len(chosen2), 4)

    def test_cold_start_rotates_optimistic_slot_faster_than_steady_state(self):
        now = [0.0]
        ctrl = ChokeController(max_slots=2, rechoke_interval=5.0,
                               optimistic_interval=30.0, cold_optimistic_interval=10.0,
                               cold_start_seconds=60.0, clock=lambda: now[0])
        p_reg = ("10.0.0.1", 6881)
        p_opt1 = ("10.0.0.2", 6881)
        p_opt2 = ("10.0.0.3", 6881)
        obs = {p_reg: Observation(verified_bytes=512 * 1024, seconds=1.0, samples=2)}
        c0 = ctrl.select_unchoked([p_reg, p_opt1, p_opt2], obs)
        first_opt = ctrl.optimistic_peer
        self.assertIn(first_opt, c0)

        # After 10 s during cold start, optimistic peer rotates.
        now[0] = 10.0
        obs[p_reg].verified_bytes += 512 * 1024
        ctrl.select_unchoked([p_reg, p_opt1, p_opt2], obs)
        second_opt = ctrl.optimistic_peer
        self.assertNotEqual(second_opt, first_opt)

        # Past cold start (>60 s) with active reciprocator, 10 s is NOT enough to rotate.
        now[0] = 70.0
        obs[p_reg].verified_bytes += 512 * 1024
        ctrl.select_unchoked([p_reg, p_opt1, p_opt2], obs)
        steady_opt = ctrl.optimistic_peer
        now[0] = 80.0
        obs[p_reg].verified_bytes += 512 * 1024
        ctrl.select_unchoked([p_reg, p_opt1, p_opt2], obs)
        self.assertEqual(ctrl.optimistic_peer, steady_opt)


class MagnetWarmHandoffTests(unittest.IsolatedAsyncioTestCase):
    async def test_download_magnet_reuses_warm_peer_without_reconnecting(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        src = root / "payload.bin"
        data = random.Random(99).randbytes(8 * 16384)
        src.write_bytes(data)
        torrent = create(src, root / "t.torrent", piece_length=16384)
        source = FileSource(torrent, src)
        self.addCleanup(source.close)

        accepted_count = 0
        seeder = SeedServer(torrent, source)
        orig_accept = seeder._accept

        def counting_accept(reader, writer):
            nonlocal accepted_count
            accepted_count += 1
            orig_accept(reader, writer)

        seeder._accept = counting_accept
        port = await seeder.start(host="127.0.0.1")
        self.addAsyncCleanup(seeder.close)

        magnet = Magnet.parse(f"magnet:?xt=urn:btih:{torrent.info_hash.hex()}&dn=warm")
        out = root / "out.bin"
        report = await download_magnet(
            magnet, [("127.0.0.1", port)], out,
            use_trackers=False, use_dht=False, use_lsd=False,
            port_mapping=False, listen_host="127.0.0.1", timeout=5.0,
        )
        self.assertTrue(report["complete"])
        self.assertEqual(out.read_bytes(), data)
        self.assertGreaterEqual(report["metadata"]["warm_peers_handed_off"], 1)
        # Single TCP connection reused from BEP 9 metadata right into payload transfer!
        self.assertEqual(accepted_count, 1)


class PredictiveEndgameTests(unittest.IsolatedAsyncioTestCase):
    def test_should_race_endgame_triggers_for_slow_or_hazardous_owner(self):
        policy = FlowNetPolicy()
        slow = ("127.0.0.1", 7001)
        fast = ("127.0.0.1", 7002)
        for peer, rate in ((slow, 128 * 1024), (fast, 2 * 1024 * 1024)):
            st = policy._state(peer)
            st.drain_rate = st.short_rate = st.verified_rate = rate
            st.min_rtt = st.ewma_rtt = 0.01
            st.verified_samples = 4
            st.last_active_at = 1.0
        ctx = SchedulingContext(
            now=1.0, unclaimed_count=0, missing={}, available={}, active={},
            concurrency=2, piece_size=256 * 1024, total_pieces=10,
        )
        self.assertTrue(policy.should_race_endgame(slow, fast, 256 * 1024, ctx))
        self.assertFalse(policy.should_race_endgame(fast, slow, 256 * 1024, ctx))
        # Fast-link 256 KiB tail piece: owner ETA (~0.16s) < old 0.20s floor,
        # still > 0.12s and > 2x helper ETA (~0.05s), so racing triggers now.
        policy._state(slow).drain_rate = policy._state(slow).short_rate = policy._state(slow).verified_rate = 1280 * 1024
        policy._state(fast).drain_rate = policy._state(fast).short_rate = policy._state(fast).verified_rate = 5 * 1024 * 1024
        self.assertTrue(policy.should_race_endgame(slow, fast, 256 * 1024, ctx))

    async def test_predictive_endgame_races_slow_straggler_before_silence_delay(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        src = root / "src.bin"
        data = random.Random(42).randbytes(6 * 65536)
        src.write_bytes(data)
        torrent = create(src, root / "t.torrent", piece_length=65536)

        src_fast = FileSource(torrent, src)
        src_slow = FileSource(torrent, src)
        self.addCleanup(src_fast.close)
        self.addCleanup(src_slow.close)
        s_fast = SeedServer(torrent, src_fast, rate=2 * 1024 * 1024)
        s_slow = SeedServer(torrent, src_slow, rate=48 * 1024)
        p_fast = await s_fast.start(host="127.0.0.1")
        p_slow = await s_slow.start(host="127.0.0.1")
        self.addAsyncCleanup(s_fast.close)
        self.addAsyncCleanup(s_slow.close)

        out = root / "out.bin"
        started = perf_counter()
        report = await download(
            torrent, [("127.0.0.1", p_slow), ("127.0.0.1", p_fast)], out,
            concurrency=2, use_trackers=False, use_dht=False, use_lsd=False,
            port_mapping=False, listen_host="127.0.0.1",
            endgame=True, endgame_delay=5.0, timeout=10.0,
        )
        elapsed = perf_counter() - started
        self.assertTrue(report["complete"])
        self.assertEqual(out.read_bytes(), data)
        # Completes far faster than the 5.0s silence delay + 1.3s slow piece.
        self.assertLess(elapsed, 2.5)


class HolepunchTests(unittest.TestCase):
    def test_pack_and_parse_ipv4_and_ipv6_round_trip(self):
        p4 = pack_message(MSG_RENDEZVOUS, ("203.0.113.5", 51413))
        self.assertEqual(len(p4), 12)
        self.assertEqual(parse_message(p4), (MSG_RENDEZVOUS, ("203.0.113.5", 51413), 0))

        p6 = pack_message(MSG_CONNECT, ("2001:db8::42", 6881))
        self.assertEqual(len(p6), 24)
        self.assertEqual(parse_message(p6), (MSG_CONNECT, ("2001:db8::42", 6881), 0))

        pe = pack_message(MSG_ERROR, ("203.0.113.5", 51413), ERR_NOT_CONNECTED)
        self.assertEqual(parse_message(pe), (MSG_ERROR, ("203.0.113.5", 51413), ERR_NOT_CONNECTED))

    def test_parse_rejects_malformed_and_disallowed_addresses(self):
        for bad in (b"", b"\x00", b"\x00\x00" + b"\x00" * 5, b"\x09\x00" + b"\x01" * 10,
                    b"\x00\x02" + b"\x01" * 10):
            with self.assertRaises(ValueError):
                parse_message(bad)
        with self.assertRaises(ValueError):
            pack_message(MSG_CONNECT, ("0.0.0.0", 6881))
        with self.assertRaises(ValueError):
            pack_message(MSG_CONNECT, ("203.0.113.5", 0))

    def test_session_negotiation_rate_limit_and_relay_callbacks(self):
        now = [0.0]
        events = []

        def on_rdv(req, target):
            events.append(("rdv", req, target))
            if req == target:
                return sess.make_error(target, ERR_NO_SELF)
            return sess.make_connect(target)

        def on_conn(relay, target):
            events.append(("conn", relay, target))
            return None

        sess = HolepunchSession(("203.0.113.10", 6881),
                                on_rendezvous=on_rdv, on_connect=on_conn,
                                clock=lambda: now[0])
        rid = sess.negotiate(encode({b"m": {b"ut_metadata": 1, b"ut_holepunch": 7}}), reserved_ids=(1, 2))
        self.assertEqual(rid, 7)

        # Colliding extension ID is rejected.
        with self.assertRaises(ValueError):
            sess.negotiate(encode({b"m": {b"ut_holepunch": 2}}), reserved_ids=(1, 2))

        reply = sess.receive(pack_message(MSG_RENDEZVOUS, ("203.0.113.20", 6882)))
        self.assertIsNotNone(reply)
        self.assertEqual(events[-1], ("rdv", ("203.0.113.10", 6881), ("203.0.113.20", 6882)))

        # Burst cap of 4 messages; 5th within same instant is rate-limited.
        for _ in range(3):
            sess.receive(pack_message(MSG_CONNECT, ("203.0.113.21", 6883)))
        before = len(events)
        sess.receive(pack_message(MSG_CONNECT, ("203.0.113.22", 6884)))
        self.assertEqual(len(events), before)
        # After 1 s, tokens refill.
        now[0] = 1.0
        sess.receive(pack_message(MSG_CONNECT, ("203.0.113.22", 6884)))
        self.assertEqual(len(events), before + 1)


class SeedServerHolepunchTests(unittest.IsolatedAsyncioTestCase):
    def _make_torrent(self, *, private=False):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        src = root / "data.bin"
        src.write_bytes(b"hello bep55" * 1024)
        dest = root / "data.torrent"
        torrent = create(src, dest, piece_length=16384)
        if private:
            raw = decode(dest.read_bytes())
            raw[b"info"][b"private"] = 1
            torrent = Torrent.from_bytes(encode(raw))
        source = FileSource(torrent, src)
        self.addCleanup(source.close)
        return torrent, source

    def _fake_peer(self, addr, *, handshaken=True, closing=False, remote_id=7):
        class _Writer:
            def get_extra_info(self, name):
                return addr if name == "peername" else None

            def is_closing(self):
                return closing

        class _Peer:
            def __init__(self, writer):
                self.writer = writer
                self.handshaken = handshaken
                self.holepunch = HolepunchSession(addr)
                self.holepunch.remote_id = remote_id
                self.sent = []

            def send_nowait(self, frame):
                self.sent.append(frame)
                return False

        return _Peer(_Writer())

    async def test_private_torrent_disables_holepunch(self):
        torrent, source = self._make_torrent(private=True)
        seeder = SeedServer(torrent, source, holepunch=True)
        self.assertFalse(seeder.enable_holepunch)
        peer = self._fake_peer(("127.0.0.1", 40001))
        self.assertIsNone(seeder._make_holepunch(peer.writer))

    async def test_seeder_mediates_rendezvous_and_errors(self):
        torrent, source = self._make_torrent(private=False)
        seeder = SeedServer(torrent, source, holepunch=True)
        self.assertTrue(seeder.enable_holepunch)

        addr_a = ("127.0.0.1", 40001)
        addr_b = ("127.0.0.1", 40002)
        addr_c = ("127.0.0.1", 40003)

        peer_a = self._fake_peer(addr_a, remote_id=7)
        peer_a.holepunch = seeder._make_holepunch(peer_a.writer)
        peer_a.holepunch.remote_id = 7
        seeder._holepunch_peers[addr_a] = peer_a

        # ERR_NO_SELF when requesting oneself.
        reply = peer_a.holepunch.receive(pack_message(MSG_RENDEZVOUS, addr_a))
        self.assertEqual(parse_message(reply[6:]), (MSG_ERROR, addr_a, ERR_NO_SELF))

        # ERR_NOT_CONNECTED when target is not connected to the seeder.
        reply = peer_a.holepunch.receive(pack_message(MSG_RENDEZVOUS, addr_b))
        self.assertEqual(parse_message(reply[6:]), (MSG_ERROR, addr_b, ERR_NOT_CONNECTED))

        # ERR_NO_SUPPORT when target did not negotiate ut_holepunch.
        peer_c = self._fake_peer(addr_c, remote_id=0)
        peer_c.holepunch = seeder._make_holepunch(peer_c.writer)
        peer_c.holepunch.remote_id = 0
        seeder._holepunch_peers[addr_c] = peer_c
        reply = peer_a.holepunch.receive(pack_message(MSG_RENDEZVOUS, addr_c))
        self.assertEqual(parse_message(reply[6:]), (MSG_ERROR, addr_c, ERR_NO_SUPPORT))

        # Successful mediation sends MSG_CONNECT to both peers.
        peer_b = self._fake_peer(addr_b, remote_id=9)
        peer_b.holepunch = seeder._make_holepunch(peer_b.writer)
        peer_b.holepunch.remote_id = 9
        seeder._holepunch_peers[addr_b] = peer_b
        reply = peer_a.holepunch.receive(pack_message(MSG_RENDEZVOUS, addr_b))
        self.assertEqual(parse_message(reply[6:]), (MSG_CONNECT, addr_b, 0))
        self.assertEqual(len(peer_b.sent), 1)
        self.assertEqual(parse_message(peer_b.sent[0][6:]), (MSG_CONNECT, addr_a, 0))


if __name__ == "__main__":
    unittest.main()
