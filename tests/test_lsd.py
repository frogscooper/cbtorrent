"""BEP 14 Local Service Discovery: parser, admission limits, multicast, client wiring.

Multicast tests pin the loopback interface and a free port (never the real
6771 group traffic of other LAN clients). They skip if this host cannot loop
multicast back on 127.0.0.1.
"""
import asyncio
import socket
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path

from cbtorrent.__main__ import build_parser
from cbtorrent.client import DownloadError, download
from cbtorrent.lsd import (LSD_GROUP4, MAX_PACKET, LsdDiscovery, LsdService, SourceLimiter,
                           format_announce, parse_announce)
from cbtorrent.metainfo import create
from cbtorrent.metrics import Metrics
from cbtorrent.seeder import FileSource, SeedServer

HASH_A, HASH_B = bytes(range(20)), bytes(range(20, 40))


def free_udp_port():
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind(("", 0))
        return sock.getsockname()[1]


class FakeClock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


class FakeTransport:
    def __init__(self):
        self.sent = []

    def sendto(self, data, address):
        self.sent.append((data, address))

    def close(self):
        pass


class ParserTests(unittest.TestCase):
    def test_round_trip_multiple_infohashes(self):
        packet = format_announce((HASH_A, HASH_B), 6881, b"c00kie")
        self.assertTrue(packet.startswith(b"BT-SEARCH * HTTP/1.1\r\nHost: 239.192.152.143:6771\r\n"))
        message = parse_announce(packet)
        self.assertEqual(message.port, 6881)
        self.assertEqual(message.infohashes, (HASH_A, HASH_B))
        self.assertEqual(message.cookie, b"c00kie")

    def test_accepts_case_insensitive_headers_without_cookie(self):
        packet = (b"BT-SEARCH * HTTP/1.1\r\nhost: 239.192.152.143:6771\r\nPORT: 51413\r\n"
                  b"INFOHASH: " + HASH_A.hex().upper().encode() + b"\r\nX-Extra: ok\r\n\r\n")
        message = parse_announce(packet)
        self.assertEqual((message.port, message.infohashes, message.cookie), (51413, (HASH_A,), None))

    def test_rejects_malformed_and_oversized_packets(self):
        good = format_announce((HASH_A,), 6881, b"x").decode()
        bad = [
            b"",
            b"A" * (MAX_PACKET + 1),
            good.replace("BT-SEARCH", "M-SEARCH").encode(),
            good.replace("\r\n\r\n\r\n", "\r\n").encode(),               # no terminator
            (good + "trailing body").encode(),
            good.replace("Port: 6881", "Port: 0").encode(),
            good.replace("Port: 6881", "Port: 65536").encode(),
            good.replace("Port: 6881", "Port: 68a1").encode(),
            good.replace("Port: 6881", "Port: 6881\r\nPort: 6882").encode(),
            good.replace("Port: 6881\r\n", "").encode(),
            good.replace("Host: 239.192.152.143:6771\r\n", "").encode(),
            good.replace(HASH_A.hex(), HASH_A.hex()[:-1]).encode(),
            good.replace(HASH_A.hex(), "z" * 40).encode(),
            good.replace(f"Infohash: {HASH_A.hex()}", f"Infohash: {HASH_A.hex()}\r\nInfohash: {HASH_A.hex()}").encode(),
            good.replace("cookie: x", "cookie: " + "x" * 65).encode(),
            good.replace("cookie: x", "cookie: a b").encode(),
            good.replace("Port: 6881", "Port 6881").encode(),
            good.replace("Port: 6881", "Port: 6881\x00").encode(),
            good.replace("Port: 6881", "Port: 6881" + "\r\nX: y" * 16).encode(),
            good.replace("Port: 6881", "X-Long: " + "a" * 300 + "\r\nPort: 6881").encode(),
            ("BT-SEARCH * HTTP/1.1\r\nHost: h\r\nPort: 1\r\n"
             + "".join(f"Infohash: {bytes([i]) .hex() * 20}\r\n" for i in range(9)) + "\r\n").encode(),
        ]
        for packet in bad:
            with self.subTest(packet=packet[:80]):
                with self.assertRaises(ValueError):
                    parse_announce(packet)

    def test_formatter_validates_inputs(self):
        for args in (((), 1), ((b"short",), 1), ((HASH_A,), 0), ((HASH_A,) * 9, 1)):
            with self.assertRaises(ValueError):
                format_announce(*args)
        with self.assertRaises(ValueError):
            format_announce((HASH_A,), 1, b"has space")


class ServiceTests(unittest.TestCase):
    def make(self, **options):
        found = []
        metrics = Metrics()
        service = LsdService((HASH_A,), 7000, metrics=metrics, cookie=b"mine",
                             on_peers=lambda h, peers: found.append((h, peers)), **options)
        return service, found, metrics

    def test_own_cookie_and_foreign_infohash_are_ignored(self):
        service, found, metrics = self.make()
        service._received(format_announce((HASH_A,), 6881, b"mine"), ("192.168.1.5", 6771))
        service._received(format_announce((HASH_B,), 6881, b"other"), ("192.168.1.5", 6771))
        self.assertEqual(found, [])
        service._received(format_announce((HASH_B, HASH_A), 6881, b"other"), ("192.168.1.5", 6771))
        self.assertEqual(found, [(HASH_A, [("192.168.1.5", 6881)])])
        self.assertEqual(metrics.lsd_rejected, 0)

    def test_peer_is_source_ip_and_announced_port_deduplicated(self):
        service, found, _ = self.make()
        packet = format_announce((HASH_A,), 51413, b"other")
        service._received(packet, ("10.0.0.7", 6771))
        service._received(packet, ("10.0.0.7", 6771))
        service._received(packet, ("fe80::1%eth0", 6771, 0, 2))  # link-local: no usable scope
        service._received(packet, ("224.0.0.1", 6771))           # multicast source is bogus
        self.assertEqual(found, [(HASH_A, [("10.0.0.7", 51413)])])

    def test_malformed_packets_are_counted_not_raised(self):
        service, found, metrics = self.make()
        service._received(b"GET / HTTP/1.1\r\n\r\n", ("10.0.0.7", 6771))
        service._received(b"x" * 65000, ("10.0.0.7", 6771))
        self.assertEqual((found, metrics.lsd_rejected), ([], 2))
        self.assertEqual(metrics.lsd_received_bytes, 65000 + 18)

    def test_per_source_admission_limit(self):
        clock = FakeClock()
        limiter = SourceLimiter(window=60, burst=2, max_sources=2, clock=clock)
        self.assertEqual([limiter.admit("a") for _ in range(3)], [True, True, False])
        self.assertTrue(limiter.admit("b"))
        self.assertFalse(limiter.admit("c"))  # table full of live sources
        clock.now += 61
        self.assertTrue(limiter.admit("a"))
        self.assertTrue(limiter.admit("c"))   # expired source evicted
        self.assertLessEqual(len(limiter.seen), 2)

    def test_flooding_source_cannot_add_many_peers(self):
        clock = FakeClock()
        service, found, metrics = self.make(clock=clock)
        for port in range(1000, 1050):
            service._received(format_announce((HASH_A,), port, b"other"), ("10.0.0.9", 6771))
        self.assertEqual(len(found), 4)
        self.assertEqual(metrics.lsd_rejected, 46)

    def test_send_rate_limit(self):
        clock = FakeClock()
        service, _, metrics = self.make(clock=clock, min_gap=60)
        service.transport = FakeTransport()
        self.assertTrue(service.announce())
        clock.now += 30
        self.assertFalse(service.announce())
        clock.now += 31
        self.assertTrue(service.announce())
        self.assertEqual(len(service.transport.sent), 2)
        self.assertEqual(metrics.lsd_announces, 2)
        data, address = service.transport.sent[0]
        self.assertEqual(address, (LSD_GROUP4, 6771))
        self.assertEqual(parse_announce(data).port, 7000)


class CliTests(unittest.TestCase):
    def test_no_lsd_flag(self):
        parser = build_parser()
        for command in (["download", "x.torrent", "--output", "o"], ["seed", "x.torrent", "--file", "f"], ["gui"]):
            self.assertFalse(parser.parse_args(command).no_lsd)
            self.assertTrue(parser.parse_args(command + ["--no-lsd"]).no_lsd)


class MulticastTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.group = (LSD_GROUP4, free_udp_port())

    def _torrent(self, private=False):
        payload = bytes((i * 31 + 7) % 256 for i in range(4 * 16384))
        src = self.root / "lsd.bin"
        src.write_bytes(payload)
        torrent = create(src, self.root / "lsd.torrent", piece_length=16384)
        return src, payload, replace(torrent, private=True) if private else torrent

    async def _require_multicast(self):
        heard = asyncio.Event()
        probe = LsdService((HASH_B,), 9, group=self.group, interface="127.0.0.1",
                           on_peers=lambda *_: heard.set())
        other = LsdService((HASH_B,), 10, group=self.group, interface="127.0.0.1")
        try:
            await probe.start()
            await other.start()
            await asyncio.wait_for(heard.wait(), 1.0)
        except (OSError, asyncio.TimeoutError) as error:
            self.skipTest(f"loopback multicast unavailable: {error}")
        finally:
            await probe.close()
            await other.close()

    async def test_two_endpoints_discover_each_other(self):
        await self._require_multicast()
        found = {"a": asyncio.Event(), "b": asyncio.Event()}
        seen = {"a": [], "b": []}

        def recorder(name):
            def record(info_hash, peers):
                seen[name].extend(peers)
                found[name].set()
            return record
        a = LsdService((HASH_A,), 4001, group=self.group, interface="127.0.0.1", on_peers=recorder("a"))
        b = LsdService((HASH_A,), 4002, group=self.group, interface="127.0.0.1", on_peers=recorder("b"))
        try:
            await a.start()
            await b.start()
            # b may have joined after a's start-up announce; a later explicit
            # announce must stay inside the rate limit, so reset it in the test.
            a.last_sent = None
            a.announce()
            await asyncio.wait_for(asyncio.gather(found["a"].wait(), found["b"].wait()), 2.0)
        finally:
            await a.close()
            await b.close()
        self.assertIn(("127.0.0.1", 4002), seen["a"])
        self.assertIn(("127.0.0.1", 4001), seen["b"])
        self.assertTrue(all(port != 4001 for _, port in seen["a"]))  # never ourselves
        self.assertIsNone(a.transport)
        self.assertTrue(a.task is None)

    async def test_download_finds_seeder_through_lsd_only(self):
        await self._require_multicast()
        src, payload, torrent = self._torrent()
        seeder_metrics = Metrics()
        seeder_metrics.start()
        source = FileSource(torrent, src)
        server = SeedServer(torrent, source, metrics=seeder_metrics)
        port = await server.start("127.0.0.1", 0)
        announcer = LsdDiscovery(torrent, port, seeder_metrics, interface="127.0.0.1",
                                 groups=(self.group,), interval=0.2, min_gap=0.1)
        announcer.start()
        try:
            report = await asyncio.wait_for(download(
                torrent, [], self.root / "out.bin", use_trackers=False, use_dht=False,
                use_pex=False, port_mapping=False, listen_host="127.0.0.1", use_lsd=True,
                lsd_options=dict(groups=(self.group,), initial_window=3.0)), 20)
        finally:
            await announcer.close()
            await server.close()
            source.close()
        self.assertTrue(report["complete"])
        self.assertEqual((self.root / "out.bin").read_bytes(), payload)
        self.assertGreaterEqual(report["lsd_peers"], 1)
        self.assertGreaterEqual(report["lsd_announces"], 1)
        self.assertEqual(report["lsd_errors"], [])
        self.assertIsNone(announcer.services[0].transport)

    async def test_private_torrent_never_uses_lsd(self):
        _, _, torrent = self._torrent(private=True)
        with self.assertRaises(ValueError):
            LsdDiscovery(torrent, 6881, Metrics())
        # Listen on the group: a private download must not announce at all.
        heard = []
        listener = LsdService((torrent.info_hash,), 9, group=self.group, interface="127.0.0.1",
                              on_peers=lambda *args: heard.append(args))
        try:
            await listener.start()
        except OSError as error:
            self.skipTest(f"multicast unavailable: {error}")
        try:
            with self.assertRaises(DownloadError) as caught:
                await asyncio.wait_for(download(
                    torrent, [], self.root / "private.bin", use_trackers=False, use_dht=False,
                    use_pex=False, port_mapping=False, listen_host="127.0.0.1", use_lsd=True,
                    lsd_options=dict(groups=(self.group,))), 10)
            await asyncio.sleep(0.2)
        finally:
            await listener.close()
        self.assertEqual(heard, [])
        report = caught.exception.report
        self.assertEqual((report["lsd_announces"], report["lsd_peers"], report["lsd_errors"]), (0, 0, []))

    async def test_setup_failure_is_recorded_and_cancellation_is_clean(self):
        _, _, torrent = self._torrent()
        metrics = Metrics()
        lsd = LsdDiscovery(torrent, 6881, metrics, groups=(("not-an-address", 1),), initial_window=30)
        lsd.start()
        await asyncio.wait_for(lsd.first_done.wait(), 2)
        self.assertEqual(metrics.lsd_failures, 1)
        self.assertTrue(lsd.errors and lsd.errors[0].startswith("setup ipv4"))
        await lsd.close()
        await lsd.close()  # idempotent

    async def test_close_during_initial_window_cancels(self):
        await self._require_multicast()
        _, _, torrent = self._torrent()
        lsd = LsdDiscovery(torrent, 6881, Metrics(), interface="127.0.0.1",
                           groups=(self.group,), initial_window=60)
        lsd.start()
        await asyncio.sleep(0.05)
        await asyncio.wait_for(lsd.close(), 1)
        self.assertTrue(lsd.task.done())
        self.assertTrue(all(service.transport is None and service.task is None for service in lsd.services))


if __name__ == "__main__":
    unittest.main()
