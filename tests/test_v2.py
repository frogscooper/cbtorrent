"""BEP 52 metainfo handling: hybrid torrents load through their v1 layout."""
import copy
import tempfile
import unittest
from hashlib import sha1, sha256
from pathlib import Path

from cbtorrent.bencode import decode, encode
from cbtorrent.metainfo import Torrent, create


class HybridTorrentTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def _single(self, payload=b"hello world " * 3000):
        with tempfile.NamedTemporaryFile(dir=self.root, suffix=".torrent", delete=False) as out:
            target = Path(out.name)
        target.unlink()
        src = self.root / "file.bin"
        src.write_bytes(payload)
        torrent = create(src, target, piece_length=16384)
        return decode(target.read_bytes()), torrent

    @staticmethod
    def _hybrid(root, tree=None, layers=None):
        info = root[b"info"]
        info[b"meta version"] = 2
        if tree is None:
            tree = {info[b"name"]: {b"": {b"length": info.get(b"length"),
                                          b"pieces root": b"\x11" * 32}}}
        info[b"file tree"] = tree
        if layers is not None:
            root[b"piece layers"] = layers
        return encode(root)

    def _multi(self):
        piece_length = 32768
        a, b = b"A" * 20000, b"B" * 20000
        pad = piece_length - len(a)
        stream = a + bytes(pad) + b
        tail = -len(stream) % piece_length
        stream += bytes(tail)
        pieces = b"".join(sha1(stream[i:i + piece_length]).digest()
                          for i in range(0, len(stream), piece_length))
        files = [
            {b"length": len(a), b"path": [b"a"]},
            {b"length": pad, b"path": [b".pad", b"1"], b"attr": b"p"},
            {b"length": len(b), b"path": [b"b"]},
        ]
        if tail:
            files.append({b"length": tail, b"path": [b".pad", b"2"], b"attr": b"p"})
        info = {b"name": b"tree", b"piece length": piece_length,
                b"pieces": pieces, b"files": files}
        tree = {b"tree": {
            b"a": {b"": {b"length": len(a), b"pieces root": b"\x01" * 32}},
            b"b": {b"": {b"length": len(b), b"pieces root": b"\x02" * 32}},
        }}
        return {b"info": info}, tree

    def test_hybrid_single_file_keeps_v1_identity(self):
        root, v1 = self._single()
        raw = self._hybrid(root)
        torrent = Torrent.from_bytes(raw)
        self.assertEqual(torrent.meta_version, 2)
        self.assertTrue(torrent.hybrid)
        self.assertEqual(torrent.info_hash, sha1(encode(root[b"info"])).digest())
        self.assertEqual(torrent.v2_info_hash, sha256(encode(root[b"info"])).digest())
        self.assertEqual(torrent.hashes, v1.hashes)
        self.assertEqual(torrent.name, v1.name)
        self.assertEqual(torrent.length, v1.length)

    def test_hybrid_multi_file_with_padding_files(self):
        root, tree = self._multi()
        torrent = Torrent.from_bytes(self._hybrid(root, tree=tree))
        self.assertTrue(torrent.hybrid)
        self.assertEqual([f.path for f in torrent.files],
                         [("a",), (".pad", "1"), ("b",), (".pad", "2")])
        self.assertEqual([f.padding for f in torrent.files], [False, True, False, True])
        self.assertEqual(torrent.length, 65536)

    def test_rootless_v2_tree_is_accepted(self):
        root, tree = self._multi()
        torrent = Torrent.from_bytes(self._hybrid(root, tree=tree[b"tree"]))
        self.assertTrue(torrent.hybrid)

    def test_v2_only_torrent_is_rejected_clearly(self):
        root, _ = self._single()
        info = root[b"info"]
        info[b"meta version"] = 2
        info[b"file tree"] = {info[b"name"]: {b"": {b"length": info[b"length"],
                                                   b"pieces root": b"\x11" * 32}}}
        del info[b"pieces"]
        del info[b"length"]
        with self.assertRaisesRegex(ValueError, "v2-only"):
            Torrent.from_bytes(encode(root))

    def test_mismatched_file_tree_is_rejected(self):
        root, _ = self._single()
        tree = {root[b"info"][b"name"]: {b"": {b"length": 1, b"pieces root": b"\x11" * 32}}}
        with self.assertRaisesRegex(ValueError, "different content"):
            Torrent.from_bytes(self._hybrid(root, tree=tree))

    def test_misaligned_v1_files_are_rejected(self):
        root, tree = self._multi()
        del root[b"info"][b"files"][1]  # drop the padding between a and b
        with self.assertRaisesRegex(ValueError, "different content"):
            Torrent.from_bytes(self._hybrid(root, tree=tree))

    def test_invalid_file_tree_shapes_are_rejected(self):
        cases = [
            {b"": {b"length": 1}},                              # root as a file
            {b"x": {b"": {b"length": 1, b"pieces root": b"short"}}},  # bad root
            {b"x": {b"": {b"length": 1}}},                      # missing pieces root
            {b"x": {b"": {b"length": 1, b"pieces root": b"\x11" * 32}, b"y": {}}},
            {b"x": {b"": {b"length": 1, b"attr": b"p", b"pieces root": b"\x11" * 32}}},
        ]
        for tree in cases:
            root, _ = self._single()
            with self.subTest(tree=tree), self.assertRaises(ValueError):
                Torrent.from_bytes(self._hybrid(root, tree=tree))

    def test_piece_layers_are_validated(self):
        root, _ = self._single()
        name = root[b"info"][b"name"]
        root32 = b"\x11" * 32
        tree = {name: {b"": {b"length": root[b"info"][b"length"], b"pieces root": root32}}}
        length = root[b"info"][b"length"]
        piece_length = root[b"info"][b"piece length"]
        count = -(-length // piece_length)
        Torrent.from_bytes(self._hybrid(root, tree=tree, layers={root32: b"\x22" * 32 * count}))
        with self.assertRaisesRegex(ValueError, "hash count"):
            Torrent.from_bytes(self._hybrid(root, tree=tree, layers={root32: b"\x22" * 32}))
        with self.assertRaisesRegex(ValueError, "missing"):
            Torrent.from_bytes(self._hybrid(root, tree=tree, layers={}))

    def test_unknown_meta_version_is_rejected(self):
        root, _ = self._single()
        root[b"info"][b"meta version"] = 3
        with self.assertRaisesRegex(ValueError, "meta version"):
            Torrent.from_bytes(encode(root))

    def test_v1_torrents_are_unchanged(self):
        root, v1 = self._single()
        loaded = Torrent.from_bytes(encode(root))
        self.assertEqual(loaded.meta_version, 1)
        self.assertFalse(loaded.hybrid)
        self.assertEqual(loaded.v2_info_hash, b"")
        self.assertEqual(loaded.hashes, v1.hashes)


if __name__ == "__main__":
    unittest.main()
