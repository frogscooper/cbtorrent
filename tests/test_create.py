"""Torrent creation: byte-identical output across hashing paths, and safety.

Every shape is created three ways (the frozen pre-change implementation in
legacy_create.py, the Python thread-pool path, and the native core when built)
and the .torrent bytes must match exactly.
"""
import os
import random
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from cbtorrent import metainfo, native
from cbtorrent.__main__ import main as cli_main
from cbtorrent.metainfo import auto_piece_length, create, piece_hashes

sys.path.insert(0, str(Path(__file__).resolve().parent))
from legacy_create import legacy_create  # noqa: E402

HAS_NATIVE = native.lib is not None


class CreateEquivalenceTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.rng = random.Random(20261201)
        self.count = 0

    def tearDown(self):
        self._tmp.cleanup()

    def write(self, path, size):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(self.rng.randbytes(size))
        return path

    def assert_identical(self, source, piece_length, **kwargs):
        self.count += 1
        out = self.root / "out" / str(self.count)
        out.mkdir(parents=True)
        legacy_create(source, out / "legacy.torrent", piece_length=piece_length, **kwargs)
        want = (out / "legacy.torrent").read_bytes()
        variants = [("python-1", False, 1), ("python-4", False, 4)]
        if HAS_NATIVE:
            variants += [("native-1", True, 1), ("native-4", True, 4)]
        for name, use_native, threads in variants:
            with mock.patch.object(native, "_enabled", use_native):
                torrent = create(source, out / f"{name}.torrent", piece_length=piece_length,
                                 threads=threads, **kwargs)
            self.assertEqual((out / f"{name}.torrent").read_bytes(), want, (source.name, piece_length, name))
            self.assertEqual(torrent.piece_length, piece_length)

    def test_single_file_shapes(self):
        for size in (0, 1, 19, 16384, 16385, 40_000, 3 * 32768, 3 * 32768 + 7, 1_000_003):
            path = self.write(self.root / f"single-{size}.bin", size)
            for plen in (16384, 32768, 40_000, 1 << 20):
                self.assert_identical(path, plen)
        self.assert_identical(self.root / "single-19.bin", 1)  # one-byte pieces

    def test_tree_with_empty_files_and_straddling_pieces(self):
        tree = self.root / "album"
        sizes = [0, 5, 0, 70_001, 1, 0, 32768, 32767, 32769, 250_000, 0]
        for i, size in enumerate(sizes):
            self.write(tree / ("deep/er" if i % 3 == 0 else "cd1" if i % 3 == 1 else ".") / f"t{i:02d}", size)
        for plen in (7, 16384, 32768, 40_000, 262_144, 4 << 20):
            self.assert_identical(tree, plen, trackers=("http://tracker.invalid/announce",))
        tiny = self.root / "tiny"
        for i, size in enumerate((0, 3, 0, 2, 5)):
            self.write(tiny / f"x{i}", size)
        self.assert_identical(tiny, 1)
        self.assert_identical(tiny, 3)

    def test_many_small_files(self):
        tree = self.root / "many"
        for i in range(600):
            self.write(tree / f"d{i % 13}" / f"f{i:04d}", self.rng.choice((0, 1, 300, 4096, 16_385, 50_000)))
        for plen in (16384, 262_144):
            self.assert_identical(tree, plen)

    def test_python_path_crosses_chunk_boundaries(self):
        tree = self.root / "chunks"
        for i, size in enumerate((100_000, 0, 333_333, 65_536, 1)):
            self.write(tree / f"p{i}", size)
        with mock.patch.object(metainfo, "HASH_CHUNK", 3 * 16384):
            for plen in (16384, 20_000, 49_152, 100_000):
                self.assert_identical(tree, plen)

    def test_native_crosses_chunk_boundaries(self):
        path = self.write(self.root / "nine.bin", 9 * 1024 * 1024 + 12_345)
        self.assert_identical(path, 262_144)


class CreateSafetyTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.tree = self.root / "tree"
        (self.tree / "sub").mkdir(parents=True)
        (self.tree / "sub" / "a").write_bytes(b"a" * 1000)
        (self.tree / "b").write_bytes(b"b" * 3000)
        self.modes = [False, True] if HAS_NATIVE else [False]

    def tearDown(self):
        self._tmp.cleanup()

    def assert_refused(self, source, pattern):
        for use_native in self.modes:
            dest = self.root / f"refused-{use_native}.torrent"
            with mock.patch.object(native, "_enabled", use_native), self.assertRaisesRegex(ValueError, pattern):
                create(source, dest, piece_length=16384)
            self.assertFalse(dest.exists())

    @unittest.skipUnless(hasattr(os, "symlink"), "symlinks unavailable")
    def test_symlinks_in_tree_are_refused(self):
        outside = self.root / "outside"
        outside.write_bytes(b"secret")
        (self.tree / "link").symlink_to(outside)
        self.assert_refused(self.tree, "symbolic link")
        (self.tree / "link").unlink()
        (self.tree / "dirlink").symlink_to(self.root, target_is_directory=True)
        self.assert_refused(self.tree, "symbolic link")
        (self.tree / "dirlink").unlink()
        (self.root / "srclink").symlink_to(self.tree / "b")
        self.assert_refused(self.root / "srclink", "symbolic link")

    @unittest.skipUnless(hasattr(os, "mkfifo"), "FIFOs unavailable")
    def test_special_files_are_refused(self):
        os.mkfifo(self.tree / "sub" / "pipe")
        self.assert_refused(self.tree, "regular file")
        self.assert_refused(self.tree / "sub" / "pipe", "regular file")

    @unittest.skipUnless(hasattr(os, "symlink"), "symlinks unavailable")
    def test_files_swapped_after_the_walk_are_refused(self):
        """piece_hashes reopens every file without following links and rechecks sizes."""
        outside = self.root / "outside"
        outside.write_bytes(b"x" * 1000)
        inputs = [(("b",), 3000), (("sub", "a"), 1000)]
        for use_native in self.modes:
            with mock.patch.object(native, "_enabled", use_native):
                self.assertEqual(len(piece_hashes(self.tree, inputs, 16384)), 20)
                with self.assertRaisesRegex(ValueError, "source changed"):
                    piece_hashes(self.tree, [(("b",), 2999), (("sub", "a"), 1000)], 16384)
                with self.assertRaisesRegex(ValueError, "source changed"):
                    piece_hashes(self.tree, [(("b",), 3001)], 16384)
                with self.assertRaisesRegex(ValueError, "source changed"):
                    piece_hashes(self.tree, [(("gone",), 10)], 16384)
        (self.tree / "sub" / "a").unlink()
        (self.tree / "sub" / "a").symlink_to(outside)
        (self.tree / "dir").symlink_to(self.tree / "sub", target_is_directory=True)
        for use_native in self.modes:
            with mock.patch.object(native, "_enabled", use_native):
                with self.assertRaises(ValueError):
                    piece_hashes(self.tree, inputs, 16384)
                with self.assertRaises(ValueError):
                    piece_hashes(self.tree, [(("b",), 3000), (("dir", "a"), 1000)], 16384)

    def test_too_many_hashes_is_refused_before_reading(self):
        big = self.root / "sparse.bin"
        with big.open("wb") as stream:
            stream.truncate(16 * 1024 * 1024 // 20 * 2 + 2)
        with self.assertRaisesRegex(ValueError, "exceed metainfo size limit"):
            create(big, self.root / "x.torrent", piece_length=1)


class AutoPieceLengthTests(unittest.TestCase):
    def test_auto_piece_length(self):
        self.assertEqual(auto_piece_length(0), 256 << 10)
        self.assertEqual(auto_piece_length(500 << 20), 256 << 10)  # matches the old fixed default
        self.assertEqual(auto_piece_length((500 << 20) + 1), 512 << 10)
        self.assertEqual(auto_piece_length(4 << 30), 4 << 20)
        self.assertEqual(auto_piece_length(1 << 50), 16 << 20)
        for total in (1, 10 << 20, 3 << 30, 50 << 30):
            plen = auto_piece_length(total)
            self.assertEqual(plen & (plen - 1), 0)
            self.assertTrue(-(-total // plen) <= 2000 or plen == 16 << 20)

    def test_cli_accepts_auto_and_keeps_fixed_default(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            src = root / "payload.bin"
            src.write_bytes(random.Random(3).randbytes(100_000))
            with mock.patch("sys.stdout"):
                self.assertEqual(cli_main(["create", str(src), "--output", str(root / "auto.torrent"),
                                           "--piece-length", "auto"]), 0)
                self.assertEqual(cli_main(["create", str(src), "--output", str(root / "default.torrent")]), 0)
                self.assertEqual(cli_main(["create", str(src), "--output", str(root / "fixed.torrent"),
                                           "--piece-length", "32768"]), 0)
            legacy_create(src, root / "legacy.torrent")
            self.assertEqual((root / "default.torrent").read_bytes(), (root / "legacy.torrent").read_bytes())
            self.assertEqual((root / "auto.torrent").read_bytes(), (root / "legacy.torrent").read_bytes())
            self.assertEqual(metainfo.Torrent.load(root / "fixed.torrent").piece_length, 32768)


if __name__ == "__main__":
    unittest.main()
