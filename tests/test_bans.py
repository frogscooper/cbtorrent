"""Persistent peer bans: bounded storage, expiry, and download integration."""
import tempfile
import unittest
from pathlib import Path

from cbtorrent.bans import DEFAULT_TTL, MAX_ENTRIES, PeerBans
from cbtorrent.client import DownloadError, download
from cbtorrent.metainfo import create
from cbtorrent.seeder import FileSource, SeedServer


class PeerBanFileTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.path = self.root / "bans.json"

    def test_bans_roundtrip_through_the_file(self):
        bans = PeerBans(self.path)
        self.assertTrue(bans.ban(("127.0.0.1", 6881)))
        self.assertTrue(bans.ban(("::1", 6882)))
        self.assertFalse(bans.ban(("127.0.0.1", 6881)))  # already banned
        loaded = PeerBans(self.path)
        self.assertTrue(loaded.is_banned(("127.0.0.1", 6881)))
        self.assertTrue(loaded.is_banned(("::1", 6882)))
        self.assertFalse(loaded.is_banned(("127.0.0.2", 6881)))

    def test_expired_bans_are_forgotten(self):
        now = [1000.0]
        bans = PeerBans(self.path, ttl=60, clock=lambda: now[0])
        bans.ban(("127.0.0.1", 6881))
        now[0] += 59
        self.assertTrue(bans.is_banned(("127.0.0.1", 6881)))
        now[0] += 2
        self.assertFalse(bans.is_banned(("127.0.0.1", 6881)))
        self.assertEqual(len(bans), 0)
        self.assertFalse(PeerBans(self.path, clock=lambda: now[0]).is_banned(("127.0.0.1", 6881)))

    def test_the_file_is_bounded(self):
        bans = PeerBans(self.path)
        for port in range(1, MAX_ENTRIES + 50):
            bans.ban(("127.0.0.1", port % 65535 + 1))
        self.assertLessEqual(len(PeerBans(self.path)), MAX_ENTRIES)

    def test_corrupt_or_linked_files_are_ignored(self):
        self.path.write_text("{not json", encoding="utf-8")
        self.assertEqual(len(PeerBans(self.path)), 0)
        self.path.write_text('{"bans": [[1, 2, 3]]}', encoding="utf-8")
        self.assertEqual(len(PeerBans(self.path)), 0)
        target = self.root / "real.json"
        target.write_text('{"bans": [["127.0.0.1", 6881, 9999999999]]}', encoding="utf-8")
        link = self.root / "link.json"
        try:
            link.symlink_to(target)
        except OSError:
            self.skipTest("symlinks unavailable")
        self.assertEqual(len(PeerBans(link)), 0)

    def test_invalid_addresses_and_ttl_are_rejected(self):
        bans = PeerBans()
        for address in (("host", 0), ("host", 70000), ("", 1), (1, 2), "nope"):
            with self.subTest(address=address), self.assertRaises(ValueError):
                bans.ban(address)
        with self.assertRaises(ValueError):
            PeerBans(ttl=0)

    def test_clear_empties_the_file(self):
        bans = PeerBans(self.path)
        bans.ban(("127.0.0.1", 6881))
        bans.clear()
        self.assertEqual(len(PeerBans(self.path)), 0)


class PersistentBanDownloadTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def _torrent(self, size=4 * 16384, piece_length=16384):
        payload = bytes((i * 37 + 5) % 256 for i in range(size))
        src = self.root / "payload.bin"
        src.write_bytes(payload)
        torrent = create(src, self.root / "payload.torrent", piece_length=piece_length)
        return src, payload, torrent

    async def test_corrupt_peer_is_banned_and_not_dialed_again(self):
        from cbtorrent.benchmark import UnreliableSource
        src, payload, torrent = self._torrent()
        source = FileSource(torrent, src)
        self.addCleanup(source.close)
        bad = SeedServer(torrent, UnreliableSource(source))
        bad_port = await bad.start("127.0.0.1", 0)
        self.addAsyncCleanup(bad.close)
        path = self.root / "bans.json"
        bans = PeerBans(path)
        with self.assertRaises(DownloadError):
            await download(torrent, [("127.0.0.1", bad_port)], self.root / "bad.bin",
                           bans=bans, use_trackers=False, use_dht=False, use_lsd=False,
                           port_mapping=False, listen_host="127.0.0.1",
                           timeout=5, piece_timeout=10, concurrency=2, max_connections=2)
        self.assertTrue(bans.is_banned(("127.0.0.1", bad_port)))
        self.assertTrue(PeerBans(path).is_banned(("127.0.0.1", bad_port)))

        # A healthy seeder finishes the job; the banned one is never dialed,
        # which shows up as zero hash failures.
        good = SeedServer(torrent, source)
        good_port = await good.start("127.0.0.1", 0)
        self.addAsyncCleanup(good.close)
        report = await download(
            torrent, [("127.0.0.1", bad_port), ("127.0.0.1", good_port)],
            self.root / "good.bin", bans=PeerBans(path), use_trackers=False, use_dht=False,
            use_lsd=False, port_mapping=False, listen_host="127.0.0.1",
            timeout=5, concurrency=2, max_connections=2)
        self.assertTrue(report["complete"])
        self.assertEqual(report["hash_failures"], 0)
        self.assertEqual((self.root / "good.bin").read_bytes(), payload)


if __name__ == "__main__":
    unittest.main()
