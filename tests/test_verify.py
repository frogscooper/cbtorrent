"""Read-only `verify` command: piece/file classification, safety, and exit codes."""
import contextlib
import io
import json
import os
import tempfile
import unittest
from pathlib import Path

from cbtorrent import native
from cbtorrent.__main__ import main
from cbtorrent.metainfo import Torrent, create
from cbtorrent.verify import piece_ranges, verify_payload

PIECE = 16384
NEEDS_NATIVE = unittest.skipUnless(native.active(), "native core inactive")


def payload(size, seed):
    return bytes((i * 31 + seed * 7 + i // 251) % 256 for i in range(size))


def run_cli(*argv):
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        code = main(["verify", *map(str, argv)])
    return code, out.getvalue(), err.getvalue()


def snapshot(root):
    """Every path under root with its size and bytes, to prove nothing changed."""
    root = Path(root)
    if root.is_file():
        return {root.name: root.read_bytes()}
    return {str(p.relative_to(root)): (p.read_bytes() if p.is_file() else None)
            for p in sorted(root.rglob("*"))}


class VerifyTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        # Single file: 5 full pieces plus a short tail piece.
        self.single = self.root / "movie.bin"
        self.single.write_bytes(payload(PIECE * 5 + 1000, 1))
        self.single_torrent = create(self.single, self.root / "movie.torrent", piece_length=PIECE)
        # Multi-file: sizes chosen so pieces straddle file boundaries.
        self.album = self.root / "album"
        (self.album / "disc").mkdir(parents=True)
        (self.album / "a.bin").write_bytes(payload(PIECE * 2 + 500, 2))      # pieces 0..2
        (self.album / "disc" / "b.bin").write_bytes(payload(PIECE * 3, 3))  # pieces 2..5
        (self.album / "empty.txt").write_bytes(b"")
        (self.album / "z.bin").write_bytes(payload(PIECE + 100, 4))         # pieces 5..6
        self.multi_torrent = create(self.album, self.root / "album.torrent", piece_length=PIECE)

    def tearDown(self):
        self.tmp.cleanup()

    def engines(self):
        return ("python", "native") if native.active() else ("python",)

    def check(self, torrent, path):
        """Run every available engine; they must agree on all but engine and timing."""
        reports = [verify_payload(torrent, path, engine=engine) for engine in self.engines()]
        strip = lambda r: {k: v for k, v in r.items() if k not in ("engine", "elapsed_seconds", "mib_per_second")}
        for other in reports[1:]:
            self.assertEqual(strip(reports[0]), strip(other))
        return reports[0]

    def test_piece_ranges(self):
        self.assertEqual(piece_ranges([7, 1, 3, 2]), [[1, 3], [7, 7]])
        self.assertEqual(piece_ranges([]), [])

    def test_complete_single_and_multi_file(self):
        for torrent, path in ((self.single_torrent, self.single), (self.multi_torrent, self.album)):
            before = snapshot(path)
            report = self.check(torrent, path)
            self.assertTrue(report["complete"])
            self.assertEqual(report["pieces"], dict(total=len(torrent.hashes), ok=len(torrent.hashes), bad=0, missing=0))
            self.assertEqual(report["bytes"]["ok"], torrent.length)
            self.assertEqual(report["files"], [])
            self.assertEqual(snapshot(path), before)
            self.assertEqual(run_cli(self.root / f"{'movie' if path == self.single else 'album'}.torrent",
                                     "--file", path)[0], 0)

    def test_one_corrupted_byte_names_piece_and_file(self):
        target = self.album / "disc" / "b.bin"
        data = bytearray(target.read_bytes())
        # b.bin starts at PIECE*2+500; byte PIECE*2 of b.bin is absolute PIECE*4+500: piece 4 only.
        data[PIECE * 2] ^= 0xFF
        target.write_bytes(bytes(data))
        report = self.check(self.multi_torrent, self.album)
        self.assertFalse(report["complete"])
        self.assertEqual(report["pieces"]["bad"], 1)
        self.assertEqual(report["bad_pieces"], [[4, 4]])
        self.assertEqual(report["missing_pieces"], [])
        self.assertEqual(report["bytes"]["bad"], PIECE)
        self.assertEqual([f["path"] for f in report["files"]], ["disc/b.bin"])
        self.assertEqual(report["files"][0]["status"], "ok")
        self.assertEqual(report["files"][0]["bad_pieces"], [[4, 4]])

    def test_truncated_single_file(self):
        with self.single.open("r+b") as stream:
            stream.truncate(PIECE * 3 + 10)
        report = self.check(self.single_torrent, self.single)
        self.assertFalse(report["complete"])
        self.assertEqual(report["pieces"], dict(total=6, ok=3, bad=0, missing=3))
        self.assertEqual(report["missing_pieces"], [[3, 5]])
        self.assertEqual(report["bytes"]["missing"], PIECE * 2 + 1000)
        self.assertEqual(report["files"], [dict(path="movie.bin", length=PIECE * 5 + 1000,
                                                size=PIECE * 3 + 10, status="size_mismatch",
                                                bad_pieces=[], missing_pieces=[[3, 5]])])
        self.assertEqual(self.single.stat().st_size, PIECE * 3 + 10)  # never extended
        self.assertEqual(run_cli(self.root / "movie.torrent", "--file", self.single)[0], 1)

    def test_long_file_is_reported_but_pieces_still_hash(self):
        with self.single.open("ab") as stream:
            stream.write(b"extra")
        report = self.check(self.single_torrent, self.single)
        self.assertEqual(report["pieces"]["ok"], 6)
        self.assertFalse(report["complete"])
        self.assertEqual(report["files"][0]["status"], "size_mismatch")

    def test_missing_file_in_multi_file(self):
        (self.album / "disc" / "b.bin").unlink()
        (self.album / "empty.txt").unlink()
        report = verify_payload(self.multi_torrent, self.album, engine="python")
        auto = verify_payload(self.multi_torrent, self.album)
        self.assertEqual(auto["engine"], "python")  # the native store needs every file
        self.assertEqual(auto["pieces"], report["pieces"])
        self.assertEqual(report["missing_pieces"], [[2, 5]])
        self.assertEqual(report["pieces"], dict(total=7, ok=3, bad=0, missing=4))
        files = {f["path"]: f for f in report["files"]}
        self.assertEqual(set(files), {"a.bin", "disc/b.bin", "empty.txt", "z.bin"})
        self.assertEqual(files["disc/b.bin"]["status"], "missing")
        self.assertIsNone(files["disc/b.bin"]["size"])
        self.assertEqual(files["empty.txt"]["status"], "missing")
        self.assertEqual(files["empty.txt"]["missing_pieces"], [])
        self.assertEqual(files["a.bin"]["status"], "ok")
        self.assertEqual(files["a.bin"]["missing_pieces"], [[2, 2]])  # shares piece 2 with b.bin
        self.assertEqual(files["z.bin"]["missing_pieces"], [[5, 5]])
        self.assertFalse((self.album / "disc" / "b.bin").exists())  # nothing created
        self.assertEqual(run_cli(self.root / "album.torrent", "--file", self.album)[0], 1)

    def test_symlinks_are_rejected(self):
        outside = self.root / "outside.bin"
        target = self.album / "z.bin"
        outside.write_bytes(target.read_bytes())
        target.unlink()
        target.symlink_to(outside)
        code, out, err = run_cli(self.root / "album.torrent", "--file", self.album)
        self.assertEqual(code, 2)
        self.assertIn("symbolic link", err)
        self.assertEqual(out, "")
        link_dir = self.root / "album-link"
        link_dir.symlink_to(self.album, target_is_directory=True)
        target.unlink()
        target.write_bytes(outside.read_bytes())
        self.assertEqual(run_cli(self.root / "album.torrent", "--file", link_dir)[0], 2)
        single_link = self.root / "movie-link.bin"
        single_link.symlink_to(self.single)
        self.assertEqual(run_cli(self.root / "movie.torrent", "--file", single_link)[0], 2)

    def test_special_file_rejected(self):
        if not hasattr(os, "mkfifo"):
            self.skipTest("no FIFOs")
        target = self.album / "z.bin"
        target.unlink()
        os.mkfifo(target)
        self.assertEqual(run_cli(self.root / "album.torrent", "--file", self.album)[0], 2)

    def test_json_output_and_exclusive_report(self):
        report_path = self.root / "verify.json"
        code, out, err = run_cli(self.root / "album.torrent", "--file", self.album,
                                 "--json", "--report", report_path, "--progress")
        self.assertEqual(code, 0)
        printed = json.loads(out)
        self.assertEqual(json.loads(report_path.read_text()), printed)
        self.assertEqual(set(printed), {"name", "info_hash", "path", "engine", "complete", "pieces",
                                        "bytes", "bad_pieces", "missing_pieces", "files",
                                        "elapsed_seconds", "mib_per_second"})
        self.assertEqual(set(printed["pieces"]), {"total", "ok", "bad", "missing"})
        self.assertEqual(set(printed["bytes"]), {"total", "ok", "bad", "missing", "hashed"})
        self.assertEqual(printed["info_hash"], self.multi_torrent.info_hash.hex())
        self.assertIn("verify:", err)
        # Exclusive: an existing report is a usage error and is left untouched.
        code, out, err = run_cli(self.root / "album.torrent", "--file", self.album, "--report", report_path)
        self.assertEqual(code, 2)
        self.assertIn("already exists", err)
        self.assertEqual(json.loads(report_path.read_text()), printed)
        # Never creates parent directories for the report.
        nested = self.root / "new-dir" / "r.json"
        self.assertEqual(run_cli(self.root / "album.torrent", "--file", self.album, "--report", nested)[0], 2)
        self.assertFalse(nested.parent.exists())

    def test_usage_and_io_errors_exit_2(self):
        self.assertEqual(run_cli(self.root / "nope.torrent", "--file", self.single)[0], 2)
        self.assertEqual(run_cli(self.root / "movie.torrent", "--file", self.root / "gone.bin")[0], 2)
        self.assertEqual(run_cli(self.root / "album.torrent", "--file", self.single)[0], 2)  # not a dir
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as exit_:
            main(["verify", str(self.root / "movie.torrent")])  # --file is required
        self.assertEqual(exit_.exception.code, 2)

    def test_text_summary_names_bad_file(self):
        with (self.album / "z.bin").open("r+b") as stream:
            stream.seek(PIECE)
            stream.write(b"\0")
        code, out, _ = run_cli(self.root / "album.torrent", "--file", self.album)
        self.assertEqual(code, 1)
        self.assertIn("INCOMPLETE", out)
        self.assertIn("z.bin: ok; bad pieces 6", out)

    @NEEDS_NATIVE
    def test_native_engine_used_when_active(self):
        self.assertEqual(verify_payload(self.multi_torrent, self.album)["engine"], "native")
        with (self.album / "a.bin").open("r+b") as stream:
            stream.truncate(100)
        report = verify_payload(self.multi_torrent, self.album)
        self.assertEqual(report["engine"], "native")
        self.assertEqual(report["missing_pieces"], [[0, 2]])

    def test_native_engine_request_without_core(self):
        if native.active():
            self.skipTest("native core active")
        with self.assertRaises(ValueError):
            verify_payload(self.single_torrent, self.single, engine="native")


if __name__ == "__main__":
    unittest.main()
