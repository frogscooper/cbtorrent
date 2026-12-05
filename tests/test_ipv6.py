"""IPv6: BEP 32 DHT, BEP 7/15 tracker announces, dual-stack listener, family stats.

Network tests use the IPv6 loopback (::1) and skip when the host has none.
"""
import asyncio
import socket
import struct
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from cbtorrent import client, native, tracker
from cbtorrent.bencode import decode, encode
from cbtorrent.client import download
from cbtorrent.dht import (DhtDiscovery, DhtNode, compact_nodes, compact_peer, dht_families,
                           endpoint, parse_peer)
from cbtorrent.dht_cache import DhtCache
from cbtorrent.metainfo import create
from cbtorrent.metrics import Metrics
from cbtorrent.seeder import FileSource, SeedServer


def has_ipv6_loopback():
    if not socket.has_ipv6:
        return False
    try:
        with socket.socket(socket.AF_INET6, socket.SOCK_DGRAM) as sock:
            sock.bind(("::1", 0))
        return True
    except OSError:
        return False


IPV6 = has_ipv6_loopback()


class CompactTests(unittest.TestCase):
    def test_peer_and_node_codecs_round_trip_both_families(self):
        self.assertEqual(parse_peer(compact_peer(("2001:db8::1", 6881))), ("2001:db8::1", 6881))
        self.assertEqual(len(compact_peer(("2001:db8::1", 6881))), 18)
        self.assertEqual(parse_peer(compact_peer(("192.0.2.1", 6881))), ("192.0.2.1", 6881))
        node_id = bytes(range(20))
        raw6 = node_id + compact_peer(("2001:db8::2", 1234))
        self.assertEqual(compact_nodes(raw6, 6), [(node_id, "2001:db8::2", 1234)])
        with self.assertRaises(ValueError):
            compact_nodes(raw6, 4)  # 38 bytes is not a whole number of IPv4 entries

    def test_ipv6_endpoint_rejects_unusable_addresses(self):
        for host in ("::", "ff02::1", "fe80::1", "::ffff:192.0.2.1", "fe80::1%eth0", "192.0.2.1"):
            with self.assertRaises(ValueError, msg=host):
                endpoint(host, 6881, 6)
        with self.assertRaises(ValueError):
            endpoint("2001:db8::1", 0, 6)
        self.assertEqual(endpoint("2001:0db8::0001", 1, 6), ("2001:db8::1", 1))

    def test_families_follow_the_listen_host(self):
        self.assertEqual(dht_families("0.0.0.0"), (4, 6))
        self.assertEqual(dht_families("::"), (4, 6))
        self.assertEqual(dht_families("127.0.0.1"), (4,))
        self.assertEqual(dht_families("::1"), (6,))

    def test_cache_keeps_both_families(self):
        with tempfile.TemporaryDirectory() as tmp:
            cache = DhtCache(Path(tmp) / "dht.json")
            a, b = b"a" * 20, b"b" * 20
            self.assertEqual(cache.save([(a, ("192.0.2.1", 1)), (b, ("2001:db8::1", 2)),
                                         (b"c" * 20, ("::1", 3))]), 0)  # documentation ranges are not global
            cache = DhtCache(Path(tmp) / "dht.json", allow_local=True)
            cache.save([(a, ("192.0.2.1", 1)), (b, ("2001:db8::1", 2))])
            self.assertEqual(cache.load(), [(a, ("192.0.2.1", 1)), (b, ("2001:db8::1", 2))])


class DualAnnounceTests(unittest.IsolatedAsyncioTestCase):
    async def test_merges_both_families(self):
        async def one(family):
            peer = ("2001:db8::1", 1) if family == socket.AF_INET6 else ("192.0.2.1", 1)
            return tracker.Announce((peer,), 900 if family == socket.AF_INET6 else 1800, 10)
        result = await tracker._dual(one)
        self.assertEqual(set(result.peers), {("2001:db8::1", 1), ("192.0.2.1", 1)})
        self.assertEqual((result.interval, result.response_bytes), (900, 20))

    async def test_one_failed_family_is_not_an_error(self):
        async def one(family):
            if family == socket.AF_INET6:
                raise OSError("network unreachable")
            return tracker.Announce((("192.0.2.1", 1),), 60, 5)
        self.assertEqual((await tracker._dual(one)).peers, (("192.0.2.1", 1),))

    async def test_slow_family_is_abandoned_after_grace(self):
        async def one(family):
            if family == socket.AF_INET6:
                await asyncio.sleep(60)
            return tracker.Announce((("192.0.2.1", 1),), 60, 5)
        original, tracker.FAMILY_GRACE = tracker.FAMILY_GRACE, 0.05
        try:
            result = await asyncio.wait_for(tracker._dual(one), 2)
        finally:
            tracker.FAMILY_GRACE = original
        self.assertEqual(result.peers, (("192.0.2.1", 1),))

    async def test_no_ipv6_announces_over_ipv4_only(self):
        families = []

        async def fake_http(*args, family=0):
            families.append(family)
            return tracker.Announce((), 60, 1)
        original, tracker._http = tracker._http, fake_http
        try:
            await tracker.announce("http://tracker.invalid/a", b"i" * 20, b"p" * 20, port=1, ipv6=False)
            await tracker.announce("http://tracker.invalid/a", b"i" * 20, b"p" * 20, port=1)
        finally:
            tracker._http = original
        self.assertEqual(families, [socket.AF_INET, socket.AF_INET, socket.AF_INET6])

    async def test_both_failing_raises_the_ipv4_error(self):
        async def one(family):
            raise OSError("v6 down" if family == socket.AF_INET6 else "v4 down")
        with self.assertRaisesRegex(OSError, "v4 down"):
            await tracker._dual(one)


class NoIpv6FilterTests(unittest.IsolatedAsyncioTestCase):
    async def test_no_ipv6_drops_lsd_discovered_ipv6_peers(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            src = root / "src.bin"
            src.write_bytes(bytes(range(256)) * 512)
            torrent = create(src, root / "src.torrent", piece_length=32768)
            source = FileSource(torrent, src)
            seeder = SeedServer(torrent, source, enable_utp=False)
            port = await seeder.start("127.0.0.1", 0)
            try:
                class FakeLsd:
                    def __init__(self, torrent, port, metrics, *, on_peers, **_):
                        self.on_peers, self.errors = on_peers, []
                        self.first_done = asyncio.Event()

                    def start(self):
                        self.on_peers([("2001:db8::5", 6881), ("127.0.0.1", port)])
                        self.first_done.set()

                    async def close(self):
                        pass

                with mock.patch.object(client, "LsdDiscovery", FakeLsd):
                    report = await download(torrent, [], root / "out.bin", use_trackers=False,
                                            use_dht=False, use_pex=False, use_lsd=True,
                                            port_mapping=False, listen_host="127.0.0.1", ipv6=False,
                                            timeout=5, piece_timeout=10, transport="tcp")
            finally:
                await seeder.close()
                source.close()
            self.assertTrue(report["complete"])
            self.assertEqual(report["lsd_peers"], 1)  # the IPv6 announce was dropped
            self.assertNotIn("ipv6", report["family_stats"])


@unittest.skipUnless(IPV6, "no IPv6 loopback")
class Ipv6NetworkTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def _torrent(self, size=6 * 32768):
        payload = bytes((i * 37 + 5) % 256 for i in range(size))
        src = self.root / "src.bin"
        src.write_bytes(payload)
        return src, payload, create(src, self.root / "src.torrent", piece_length=32768)

    async def test_ipv6_dht_lookup_uses_nodes6_and_finds_ipv6_peers(self):
        _, _, torrent = self._torrent(32768)
        holder = DhtNode(bootstrap=[], bind_host="::1", query_timeout=1.0, family=6)
        port = await holder.start()
        self.addAsyncCleanup(holder.close)
        holder._peers[torrent.info_hash] = {("::1", 51413): holder.clock() + 600}
        other = DhtNode(bootstrap=[], bind_host="::1", query_timeout=1.0, family=6)
        await other.start()
        self.addAsyncCleanup(other.close)
        reply = await other.query(("::1", port), b"find_node", {b"target": other.node_id})
        self.assertIn(b"nodes6", reply)
        self.assertNotIn(b"nodes", reply)

        cache = DhtCache(self.root / "dht.json", allow_local=True)
        cache.save([(holder.node_id, ("::1", port))])
        found = []
        disc = DhtDiscovery(torrent, 6881, Metrics(), bootstrap=[], timeout=3.0,
                            on_peers=found.extend, bind_host="::1", cache=cache)
        self.assertEqual(tuple(disc.nodes), (6,))
        disc.start()
        try:
            await asyncio.wait_for(disc.first_done.wait(), 4.0)
        finally:
            await disc.close()
        self.assertIn(("::1", 51413), found)
        # Announce went to the holder over IPv6 with this node's port.
        self.assertIn(("::1", 6881), holder._peers[torrent.info_hash])

    async def test_dual_family_discovery_runs_both_nodes(self):
        _, _, torrent = self._torrent(32768)
        holders = {}
        for family, host in ((4, "127.0.0.1"), (6, "::1")):
            node = DhtNode(bootstrap=[], bind_host=host, query_timeout=1.0, family=family)
            holders[family] = (node, await node.start())
            self.addAsyncCleanup(node.close)
            node._peers[torrent.info_hash] = {(host, 7000 + family): node.clock() + 600}
        found = []
        disc = DhtDiscovery(torrent, 6881, Metrics(), timeout=3.0, on_peers=found.extend,
                            bind_host="::", families=(4, 6),
                            bootstrap=[("127.0.0.1", holders[4][1]), ("::1", holders[6][1])])
        disc.start()
        try:
            await asyncio.wait_for(disc.first_done.wait(), 5.0)
        finally:
            await disc.close()
        self.assertIn(("127.0.0.1", 7004), found, disc.errors)
        self.assertIn(("::1", 7006), found, disc.errors)
        # Literal bootstrap addresses of the other family are skipped, not
        # sent to the resolver (and not reported as failures).
        self.assertFalse([e for e in disc.errors if "bootstrap" in e], disc.errors)

    async def test_udp_tracker_over_ipv6_returns_18_byte_peers(self):
        loop = asyncio.get_running_loop()
        seen = []

        class Tracker(asyncio.DatagramProtocol):
            def connection_made(self, transport):
                self.transport = transport

            def datagram_received(self, data, addr):
                seen.append(addr[0])
                action, tid = struct.unpack("!I4s", data[8:16])
                if action == 0:
                    self.transport.sendto(struct.pack("!I4sQ", 0, tid, 7), addr)
                else:
                    peers = socket.inet_pton(socket.AF_INET6, "2001:db8::7") + struct.pack("!H", 6881)
                    self.transport.sendto(struct.pack("!I4sIII", 1, tid, 1800, 0, 1) + peers, addr)

        transport, _ = await loop.create_datagram_endpoint(Tracker, local_addr=("::1", 0))
        self.addCleanup(transport.close)
        port = transport.get_extra_info("sockname")[1]
        result = await tracker.announce(f"udp://[::1]:{port}/announce", b"i" * 20, b"p" * 20,
                                        port=6881, timeout=2.0)
        self.assertEqual(result.peers, (("2001:db8::7", 6881),))
        self.assertEqual(seen, ["::1", "::1"])

    async def test_dual_stack_listener_serves_ipv6_download(self):
        src, payload, torrent = self._torrent()
        source = FileSource(torrent, src)
        self.addCleanup(source.close)
        seeder = SeedServer(torrent, source, enable_utp=False)
        port = await seeder.start("0.0.0.0", 0)
        self.addAsyncCleanup(seeder.close)
        self.assertIsNotNone(seeder.server6)
        self.assertEqual(seeder.server6.sockets[0].getsockname()[1], port)

        out = self.root / "out.bin"
        report = await download(torrent, [("::1", port)], out, use_trackers=False, use_dht=False,
                                use_pex=False, use_lsd=False, port_mapping=False, listen_host="::1",
                                timeout=5, piece_timeout=10, transport="tcp")
        self.assertTrue(report["complete"])
        self.assertEqual(out.read_bytes(), payload)
        self.assertEqual(report["native_core"], native.active())
        family = report["family_stats"]["ipv6"]
        self.assertEqual((family["connections"], family["candidates"]), (1, 1))
        self.assertGreaterEqual(family["wire_received_bytes"], len(payload))
        self.assertNotIn("ipv4", report["family_stats"])

    async def test_no_ipv6_switch_keeps_the_listener_ipv4(self):
        _, _, torrent = self._torrent(32768)
        source = FileSource(torrent, self.root / "src.bin")
        self.addCleanup(source.close)
        seeder = SeedServer(torrent, source, enable_utp=False, ipv6=False)
        await seeder.start("::", 0)
        self.addAsyncCleanup(seeder.close)
        self.assertIsNone(seeder.server6)
        self.assertEqual(seeder.server.sockets[0].family, socket.AF_INET)

    async def test_ipv6_literal_host_listens_ipv6_only(self):
        _, _, torrent = self._torrent(32768)
        source = FileSource(torrent, self.root / "src.bin")
        self.addCleanup(source.close)
        seeder = SeedServer(torrent, source, enable_utp=False)
        await seeder.start("::1", 0)
        self.addAsyncCleanup(seeder.close)
        self.assertIsNone(seeder.server6)
        self.assertEqual(seeder.server.sockets[0].family, socket.AF_INET6)


if __name__ == "__main__":
    unittest.main()
