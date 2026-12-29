"""Tests for sequential piece-picking mode and seed --max-upload-rate CLI flag."""
import tempfile
import unittest
from pathlib import Path

from cbtorrent.__main__ import build_parser
from cbtorrent.client import download
from cbtorrent.metainfo import create
from cbtorrent.seeder import FileSource, SeedServer


class SequentialCliTests(unittest.TestCase):
    def test_parser_accepts_sequential_and_seed_upload_cap(self):
        parser = build_parser()
        dl = parser.parse_args(["download", "a.torrent", "--output", "out", "--sequential"])
        self.assertTrue(dl.sequential)
        sd = parser.parse_args(["seed", "a.torrent", "--file", "src", "--max-upload-rate", "512K"])
        self.assertEqual(sd.max_upload_rate, 512 * 1024)


class SequentialDownloadTests(unittest.IsolatedAsyncioTestCase):
    async def test_sequential_downloads_all_pieces_in_ascending_order(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            src = root / "seq.bin"
            payload = bytes((i * 19 + 5) % 256 for i in range(6 * 16 * 1024))
            src.write_bytes(payload)
            torrent = create(src, root / "seq.torrent", piece_length=16 * 1024)
            source = FileSource(torrent, src)
            self.addCleanup(source.close)
            seeder = SeedServer(torrent, source)
            port = await seeder.start("127.0.0.1", 0)
            self.addAsyncCleanup(seeder.close)

            out = root / "out.bin"
            report = await download(
                torrent, [("127.0.0.1", port)], out,
                timeout=5.0, piece_timeout=10.0,
                concurrency=1,
                use_trackers=False, use_dht=False, use_lsd=False,
                port_mapping=False, listen_host="127.0.0.1",
                sequential=True,
            )
            self.assertTrue(report["complete"])
            self.assertEqual(out.read_bytes(), payload)
            self.assertEqual(report["wasted_payload_bytes"], 0)
