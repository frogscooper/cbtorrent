"""Tests for selective multi-file downloading (`selected_files` / `--select-files`)."""
import argparse
import tempfile
import unittest
from pathlib import Path

from cbtorrent.__main__ import parse_file_selection
from cbtorrent.client import download
from cbtorrent.metainfo import create
from cbtorrent.seeder import FileSource, SeedServer


class SelectiveParsingTests(unittest.TestCase):
    def test_parse_file_selection_valid_and_invalid(self):
        self.assertEqual(parse_file_selection("0"), [0])
        self.assertEqual(parse_file_selection("0,2-4,2"), [0, 2, 3, 4])
        for bad in ("", "3-1", "-1", "abc"):
            with self.assertRaises((ValueError, argparse.ArgumentTypeError)):
                parse_file_selection(bad)


class SelectiveDownloadTests(unittest.IsolatedAsyncioTestCase):
    def _build_multifile_torrent(self, root: Path):
        src = root / "src"
        src.mkdir()
        # 3 files spanning distinct 16 KiB piece ranges:
        # file 0: 40 KiB (pieces 0..2), file 1: 40 KiB (pieces 2..4), file 2: 32 KiB (pieces 5..6)
        a = bytes((i * 17 + 1) % 256 for i in range(40 * 1024))
        b = bytes((i * 31 + 2) % 256 for i in range(40 * 1024))
        c = bytes((i * 47 + 3) % 256 for i in range(32 * 1024))
        (src / "a.bin").write_bytes(a)
        (src / "b.bin").write_bytes(b)
        (src / "c.bin").write_bytes(c)
        dest = root / "multi.torrent"
        torrent = create(src, dest, piece_length=16 * 1024)
        return torrent, src, {"a.bin": a, "b.bin": b, "c.bin": c}

    async def test_selected_pieces_and_validation(self):
        with tempfile.TemporaryDirectory() as tmp:
            torrent, _, _ = self._build_multifile_torrent(Path(tmp))
            by_name = {"/".join(f.path): idx for idx, f in enumerate(torrent.files)}
            wanted_a = torrent.selected_pieces([by_name["a.bin"]])
            wanted_c = torrent.selected_pieces([by_name["c.bin"]])
            self.assertEqual(wanted_a, {0, 1, 2})
            self.assertEqual(wanted_c, {5, 6})
            with self.assertRaises(ValueError):
                torrent.selected_pieces([])
            with self.assertRaises(ValueError):
                torrent.selected_pieces([99])

    async def test_selective_download_fetches_only_wanted_pieces(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            torrent, src, expected = self._build_multifile_torrent(root)
            by_name = {"/".join(f.path): idx for idx, f in enumerate(torrent.files)}
            source = FileSource(torrent, src)
            self.addCleanup(source.close)
            seeder = SeedServer(torrent, source)
            port = await seeder.start("127.0.0.1", 0)
            self.addAsyncCleanup(seeder.close)

            out = root / "out"
            idx_c = by_name["c.bin"]
            wanted = torrent.selected_pieces([idx_c])
            report = await download(
                torrent, [("127.0.0.1", port)], out,
                timeout=5.0, piece_timeout=10.0,
                use_trackers=False, use_dht=False, use_lsd=False,
                port_mapping=False, listen_host="127.0.0.1",
                selected_files=[idx_c],
            )
            self.assertTrue(report["complete"])
            self.assertEqual(report["selected_files"], 1)
            self.assertEqual(report["wanted_pieces"], len(wanted))
            self.assertEqual(report["verified_bytes"], sum(torrent.piece_size(i) for i in wanted))
            self.assertEqual((out / "c.bin").read_bytes(), expected["c.bin"])
            self.assertEqual(report["wasted_payload_bytes"], 0)
