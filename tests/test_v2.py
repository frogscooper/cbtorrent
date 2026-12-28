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

    def test_v2_only_magnet_metadata_needs_piece_layers(self):
        root, _ = self._single()
        info = root[b"info"]
        info[b"meta version"] = 2
        info[b"file tree"] = {info[b"name"]: {b"": {b"length": info[b"length"],
                                                   b"pieces root": b"\x11" * 32}}}
        del info[b"pieces"]
        del info[b"length"]
        with self.assertRaisesRegex(ValueError, "piece layers missing"):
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


def _v2_file(payload, piece_length, block=16 * 1024):
    """(Merkle root, piece layer hashes) for one file, per BEP 52."""
    leaves = [sha256(payload[i:i + block]).digest() for i in range(0, len(payload), block)]
    size = 1
    while size < len(leaves):
        size *= 2
    leaves += [bytes(32)] * (size - len(leaves))
    levels = [leaves]
    while len(levels[-1]) > 1:
        cur = levels[-1]
        levels.append([sha256(cur[i] + cur[i + 1]).digest() for i in range(0, len(cur), 2)])
    root = levels[-1][0]
    if len(payload) <= piece_length:
        return root, []
    depth = (piece_length // block).bit_length() - 1
    return root, levels[depth][:-(-len(payload) // piece_length)]


def v2_torrent(name, files, piece_length=16 * 1024):
    """Bencode a v2-only metainfo: files is [(path components, payload)]."""
    tree, layers = {name: {}}, {}
    for parts, payload in files:
        root, layer = _v2_file(payload, piece_length)
        if layer:
            layers[root] = b"".join(layer)
        node = tree[name]
        for part in parts[:-1]:
            node = node.setdefault(part, {})
        if parts:
            node[parts[-1]] = {b"": {b"length": len(payload), b"pieces root": root}}
        else:  # single-file torrent: the one entry is the torrent name itself
            node[b""] = {b"length": len(payload), b"pieces root": root}
    info = {b"name": name, b"piece length": piece_length, b"meta version": 2,
            b"file tree": tree}
    root = {b"info": info}
    if layers:
        root[b"piece layers"] = layers
    return encode(root)


class V2OnlyTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def _payload(self, size, seed=1):
        return bytes((i * 131 + seed * 17) % 256 for i in range(size))

    def test_single_file_v2_only_loads_and_verifies(self):
        payload = self._payload(100_000)
        torrent = Torrent.from_bytes(v2_torrent(b"data.bin", [((), payload)]))
        self.assertTrue(torrent.v2_only)
        self.assertFalse(torrent.hybrid)
        self.assertEqual(torrent.meta_version, 2)
        self.assertEqual(torrent.length, len(payload))
        self.assertEqual(torrent.info_hash, torrent.v2_info_hash[:20])
        self.assertEqual(len(torrent.hashes), -(-len(payload) // torrent.piece_length))
        self.assertTrue(all(len(h) == 32 for h in torrent.hashes))
        for index in range(len(torrent.hashes)):
            start = index * torrent.piece_length
            piece = payload[start:start + torrent.piece_size(index)]
            self.assertTrue(torrent.matches_piece(index, piece))
            self.assertFalse(torrent.matches_piece(index, bytes([piece[0] ^ 1]) + piece[1:]))

    def test_single_file_storage_roundtrip(self):
        from cbtorrent.storage import Storage
        payload = self._payload(37_000, seed=2)
        torrent = Torrent.from_bytes(v2_torrent(b"data.bin", [((), payload)]))
        out = self.root / "out.bin"
        store = Storage(torrent, out)
        try:
            for index in range(len(torrent.hashes)):
                start = index * torrent.piece_length
                store.write(index, payload[start:start + torrent.piece_size(index)])
            store.publish()
        finally:
            store.close()
        self.assertEqual(out.read_bytes(), payload)
        from cbtorrent.verify import verify_payload
        self.assertTrue(verify_payload(torrent, out, engine="python")["complete"])

    def test_multi_file_layout_skips_padding(self):
        a, b = self._payload(20_000, 3), self._payload(17_000, 4)
        torrent = Torrent.from_bytes(v2_torrent(
            b"tree", [((b"a.bin",), a), ((b"b.bin",), b)]))
        self.assertTrue(torrent.multi_file)
        self.assertEqual([f.path for f in torrent.files if not f.padding],
                         [("a.bin",), ("b.bin",)])
        self.assertEqual([f.path for f in torrent.files if f.padding],
                         [(".pad", "1"), (".pad", "3")])
        self.assertEqual([torrent.piece_size(i) for i in range(4)],
                         [16384, 3616, 16384, 616])
        for index in range(4):
            start = index * torrent.piece_length
            if index < 2:
                piece = a[start:start + torrent.piece_size(index)]
            else:
                piece = b[start - 32768:start - 32768 + torrent.piece_size(index)]
            self.assertTrue(torrent.matches_piece(index, piece), index)

    def test_multi_file_storage_roundtrip(self):
        from cbtorrent.storage import Storage
        a, b = self._payload(20_000, 5), self._payload(17_000, 6)
        torrent = Torrent.from_bytes(v2_torrent(
            b"tree", [((b"a.bin",), a), ((b"b.bin",), b)]))
        out = self.root / "out"
        store = Storage(torrent, out)
        try:
            for index in range(len(torrent.hashes)):
                start = index * torrent.piece_length
                source = a if index < 2 else b
                offset = start if index < 2 else start - 32768
                store.write(index, source[offset:offset + torrent.piece_size(index)])
            store.publish()
        finally:
            store.close()
        self.assertEqual((out / "a.bin").read_bytes(), a)
        self.assertEqual((out / "b.bin").read_bytes(), b)
        self.assertFalse((out / ".pad").exists())


class V2OnlyDownloadTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    async def test_v2_only_download_from_a_local_seeder(self):
        from cbtorrent.client import download
        from cbtorrent.seeder import FileSource, SeedServer
        payload = bytes((i * 131 + 9) % 256 for i in range(50_000))
        torrent = Torrent.from_bytes(v2_torrent(b"data.bin", [((), payload)]))
        src = self.root / "seed.bin"
        src.write_bytes(payload)
        source = FileSource(torrent, src)
        self.addCleanup(source.close)
        seeder = SeedServer(torrent, source)
        port = await seeder.start("127.0.0.1", 0)
        self.addAsyncCleanup(seeder.close)
        out = self.root / "out.bin"
        report = await download(torrent, [("127.0.0.1", port)], out, use_trackers=False,
                                use_dht=False, use_pex=False, use_lsd=False, port_mapping=False,
                                listen_host="127.0.0.1", concurrency=2, max_connections=2)
        self.assertTrue(report["complete"])
        self.assertEqual(report["hash_failures"], 0)
        self.assertEqual(out.read_bytes(), payload)


class HashMessageTests(unittest.TestCase):
    """BEP 52 hash request/hashes/reject codec bounds."""

    root = b"\x11" * 32

    def test_hash_request_roundtrip(self):
        from cbtorrent.wire import hash_request, parse_hash_request
        payload = hash_request(self.root, 0, 128, 64, 3)
        self.assertEqual(parse_hash_request(payload), (self.root, 0, 128, 64, 3))

    def test_hashes_roundtrip(self):
        from cbtorrent.wire import hashes_message, parse_hashes
        hashes = tuple(bytes([i]) * 32 for i in range(4))
        proof = (b"\xaa" * 32, b"\xbb" * 32)  # 4 hashes imply 2 layers, 3 requested
        payload = hashes_message(self.root, 0, 4, 4, 3, hashes, proof)
        fields, got_hashes, got_proof = parse_hashes(payload)
        self.assertEqual(fields, (self.root, 0, 4, 4, 3))
        self.assertEqual(got_hashes, hashes)
        self.assertEqual(got_proof, proof)

    def test_invalid_requests_are_rejected(self):
        from cbtorrent.wire import hash_request
        cases = [
            (self.root, 0, 0, 1, 0),     # length below two
            (self.root, 0, 0, 3, 0),     # not a power of two
            (self.root, 0, 1, 2, 0),     # index not a multiple of length
            (self.root, 0, 0, 1024, 0),  # above the 512 hash limit
            (self.root, 0, 0, 2, 33),    # too many proof layers
            (b"short", 0, 0, 2, 0),      # bad pieces root
        ]
        for fields in cases:
            with self.subTest(fields=fields), self.assertRaises(ValueError):
                hash_request(*fields)

    def test_malformed_and_mismatched_payloads_are_rejected(self):
        from cbtorrent.wire import hash_request, hashes_message, parse_hashes, parse_hash_request
        with self.assertRaises(ValueError):
            parse_hash_request(b"short")
        request = hash_request(self.root, 0, 0, 2, 1)
        with self.assertRaises(ValueError):
            parse_hashes(request)  # a request is not a hashes message
        with self.assertRaises(ValueError):
            hashes_message(self.root, 0, 0, 2, 1, (b"\x00" * 32,), ())  # missing proof
        with self.assertRaises(ValueError):
            hashes_message(self.root, 0, 0, 2, 1, (b"\x00" * 32, b"\x00" * 32), (b"\x00" * 31,))


class V2HashServingTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def test_seeder_answers_leaf_and_piece_layers(self):
        from cbtorrent.seeder import FileSource
        payload = bytes((i * 131 + 11) % 256 for i in range(200_000))
        torrent = Torrent.from_bytes(v2_torrent(b"data.bin", [((), payload)], piece_length=32768))
        self.assertTrue(torrent.v2_layers)
        pieces_root = torrent.v2_files[0][0]
        src = self.root / "seed.bin"
        src.write_bytes(payload)
        source = FileSource(torrent, src)
        self.addCleanup(source.close)
        leaves = [sha256(payload[i:i + 16384]).digest() for i in range(0, len(payload), 16384)]
        leaves += [bytes(32)] * (-len(leaves) % (1 << (len(leaves) - 1).bit_length()))
        hashes, proof = source.hash_block(pieces_root, 0, 0, 8, 3)
        self.assertEqual(hashes, tuple(leaves[:8]))
        self.assertEqual(len(proof), 1)  # the range root's sibling at layer 3
        piece_layer = (torrent.piece_length // 16384).bit_length() - 1
        hashes, _proof = source.hash_block(pieces_root, piece_layer, 0, 2, 0)
        self.assertEqual(b"".join(hashes), torrent.v2_layers[pieces_root][:64])
        self.assertIsNone(source.hash_block(b"\x99" * 32, 0, 0, 8, 0))
        self.assertIsNone(source.hash_block(pieces_root, 2, 0, 2, 0))
        self.assertIsNone(source.hash_block(pieces_root, 0, 8, 512, 0))


class V2MagnetTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def test_reserved_v2_bit(self):
        from cbtorrent.extensions import reserved
        self.assertFalse(reserved()[-1] & 0x10)
        self.assertTrue(reserved(True)[-1] & 0x10)
        self.assertEqual(reserved(True)[:-1], reserved()[:-1])

    def test_metadata_cache_accepts_v2_digests(self):
        from cbtorrent.metadata_cache import MetadataCache
        payload = bytes((i * 131 + 5) % 256 for i in range(40_000))
        torrent = Torrent.from_bytes(v2_torrent(b"data.bin", [((), payload)], piece_length=16384))
        cache = MetadataCache(self.root / "metadata")
        cache.put(torrent)
        cached = cache.get(torrent.v2_info_hash)
        self.assertEqual(cached.info_bytes, torrent.info_bytes)
        self.assertTrue(cached.needs_v2_layers)
        self.assertIsNone(cache.get(torrent.info_hash))

    def test_btmh_magnet_parses_the_v2_hash(self):
        from cbtorrent.magnet import Magnet
        digest = bytes(range(32))
        magnet = Magnet.parse(f"magnet:?xt=urn:btmh:1220{digest.hex()}&dn=file")
        self.assertEqual(magnet.v2_info_hash, digest)
        self.assertEqual(magnet.info_hash, digest[:20])
        self.assertEqual(magnet.name, "file")
        for uri in ("magnet:?xt=urn:btmh:1221" + "00" * 32,
                    "magnet:?xt=urn:btmh:1220" + "00" * 31,
                    "magnet:?xt=urn:btmh:"):
            with self.subTest(uri=uri), self.assertRaises(ValueError):
                Magnet.parse(uri)

    async def test_v2_magnet_download_from_a_local_seeder(self):
        from cbtorrent.bencode import decode, encode
        from cbtorrent.magnet import Magnet, download_magnet
        from cbtorrent.seeder import FileSource, SeedServer
        payload = bytes((i * 131 + 13) % 256 for i in range(200_000))
        raw = v2_torrent(b"data.bin", [((), payload)], piece_length=32768)
        torrent = Torrent.from_bytes(raw)
        src = self.root / "seed.bin"
        src.write_bytes(payload)
        source = FileSource(torrent, src)
        self.addCleanup(source.close)
        seeder = SeedServer(torrent, source)
        port = await seeder.start("127.0.0.1", 0)
        self.addAsyncCleanup(seeder.close)
        digest = sha256(encode(decode(raw)[b"info"])).hexdigest()
        magnet = Magnet.parse(f"magnet:?xt=urn:btmh:1220{digest}&dn=data.bin")
        out = self.root / "out.bin"
        report = await download_magnet(
            magnet, [("127.0.0.1", port)], out, metadata_timeout=10.0, timeout=5.0,
            piece_timeout=10.0, use_dht=False, use_trackers=False, use_lsd=False,
            port_mapping=False, listen_host="127.0.0.1")
        self.assertTrue(report["complete"])
        self.assertEqual(report["hash_failures"], 0)
        self.assertEqual(out.read_bytes(), payload)
