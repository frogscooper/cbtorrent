"""Tests for offloaded SHA-1/disk Storage writes and persistent DhtCache warm-starts."""
import asyncio
import json
import os
import socket
import tempfile
import threading
import unittest
from pathlib import Path

from cbtorrent.dht import DhtDiscovery, DhtNode
from cbtorrent.dht_cache import DhtCache
from cbtorrent.metainfo import create
from cbtorrent.metrics import Metrics
from cbtorrent.storage import Storage


class AsyncStorageTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.data = bytes((i * 73) % 256 for i in range(16 * 32768))  # 512 KiB, 16 pieces
        self.src = self.root / "src.bin"
        self.src.write_bytes(self.data)
        self.torrent = create(self.src, self.root / "t.torrent", piece_length=32768)

    async def test_write_async_runs_off_event_loop_and_publishes_cleanly(self):
        out = self.root / "out.bin"
        storage = Storage(self.torrent, out)
        loop_tid = threading.get_ident()
        worker_tids = set()
        orig_write = storage.write

        def spy_write(index, data):
            worker_tids.add(threading.get_ident())
            return orig_write(index, data)

        storage.write = spy_write
        try:
            # Concurrent writes + reads of already-verified pieces must not race on seek.
            await storage.write_async(0, self.data[:32768])
            async def write_rest():
                for i in range(1, 16):
                    await storage.write_async(i, self.data[i * 32768:(i + 1) * 32768])

            async def read_zero():
                for _ in range(16):
                    block = storage.read(0, 0, 16384)
                    self.assertEqual(block, self.data[:16384])
                    await asyncio.sleep(0)

            await asyncio.gather(write_rest(), read_zero())
            await storage.publish_async()
        finally:
            storage.close()

        self.assertTrue(worker_tids)
        self.assertNotIn(loop_tid, worker_tids)
        self.assertEqual(out.read_bytes(), self.data)

    async def test_write_async_rejects_corrupt_piece_without_marking_verified(self):
        out = self.root / "corrupt.bin"
        storage = Storage(self.torrent, out)
        try:
            bad = bytes([self.data[0] ^ 1]) + self.data[1:32768]
            with self.assertRaises(ValueError):
                await storage.write_async(0, bad)
            self.assertNotIn(0, storage.verified)
        finally:
            storage.close()


class DhtCacheTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def test_save_load_bounds_ttl_and_global_ip_filtering(self):
        now = [1000.0]
        path = self.root / "dht.json"
        cache = DhtCache(path, max_nodes=4, max_age=60.0, allow_local=False, clock=lambda: now[0])
        contacts = [
            (bytes([1]) * 20, ("127.0.0.1", 6881)),        # loopback: rejected
            (bytes([2]) * 20, ("192.168.1.5", 6881)),      # private: rejected
            (bytes([3]) * 20, ("198.51.100.10", 6881)),    # RFC5737 doc/non-global -> check
            (bytes([4]) * 20, ("8.8.8.8", 6881)),          # global: kept
            (bytes([5]) * 20, ("1.1.1.1", 6882)),          # global: kept
            (bytes([6]) * 20, ("1.1.1.1", 6882)),          # duplicate: skipped
        ]
        saved = cache.save(contacts)
        self.assertEqual(saved, 2)
        loaded = cache.load()
        self.assertEqual([(nid, addr) for nid, addr in loaded], [
            (bytes([4]) * 20, ("8.8.8.8", 6881)),
            (bytes([5]) * 20, ("1.1.1.1", 6882)),
        ])
        # Expired cache returns empty.
        now[0] += 120.0
        self.assertEqual(cache.load(), [])
        # Corrupt JSON returns empty cleanly.
        path.write_text("{corrupt", encoding="utf-8")
        self.assertEqual(cache.load(), [])
        cache.close()

    async def test_warm_cache_discovers_peers_without_bootstrap_and_falls_back_when_stale(self):
        data = b"warm-dht-payload" * 1024
        src = self.root / "p.bin"
        src.write_bytes(data)
        torrent = create(src, self.root / "p.torrent", piece_length=16384)

        # Start a local loopback DHT node holding one peer for our info_hash.
        peer_holder = DhtNode(bootstrap=[], bind_host="127.0.0.1", query_timeout=1.0)
        holder_port = await peer_holder.start()
        self.addAsyncCleanup(peer_holder.close)
        peer_holder._peers[torrent.info_hash] = {("127.0.0.1", 51413): peer_holder.clock() + 600}

        # Case 1: Warm cache points to peer_holder; bootstrap is empty!
        cache_path = self.root / "warm.json"
        cache = DhtCache(cache_path, allow_local=True)
        cache.save([(peer_holder.node_id, ("127.0.0.1", holder_port))])
        found = []
        disc = DhtDiscovery(torrent, 6881, Metrics(), bootstrap=[], timeout=3.0,
                            on_peers=found.extend, bind_host="127.0.0.1", cache=cache)
        disc.start()
        try:
            await asyncio.wait_for(disc.first_done.wait(), 4.0)
        finally:
            await disc.close()
        self.assertIn(("127.0.0.1", 51413), found)

        # Case 2: Cache holds only a dead port; falls back to bootstrap=peer_holder cleanly!
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as dead_sock:
            dead_sock.bind(("127.0.0.1", 0))
            dead_port = dead_sock.getsockname()[1]
        stale_cache = DhtCache(self.root / "stale.json", allow_local=True)
        stale_cache.save([(bytes([9]) * 20, ("127.0.0.1", dead_port))])
        found2 = []
        disc2 = DhtDiscovery(torrent, 6881, Metrics(), bootstrap=[("127.0.0.1", holder_port)],
                             timeout=4.0, on_peers=found2.extend, bind_host="127.0.0.1",
                             cache=stale_cache)
        disc2.start()
        try:
            await asyncio.wait_for(disc2.first_done.wait(), 5.0)
        finally:
            await disc2.close()
        self.assertIn(("127.0.0.1", 51413), found2)


if __name__ == "__main__":
    unittest.main()
