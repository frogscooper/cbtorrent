from bisect import bisect_right
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from hashlib import sha1, sha256
from pathlib import Path
import errno as errno_mod
import os
import stat
import threading

from . import native

from .bencode import decode, encode
from .filepaths import component, open_payload, path_key, reject_symlinks

MAX_FILES = 10_000
MAX_LENGTH = (1 << 63) - 1
MAX_V2_PIECES = 1 << 20  # placeholders allowed before peer-fetched piece layers
V2_BLOCK = 16 * 1024


@dataclass(frozen=True)
class TorrentFile:
    path: tuple[str, ...]
    length: int
    offset: int
    padding: bool = False


def manifest(entries):
    if not isinstance(entries, list) or not 1 <= len(entries) <= MAX_FILES:
        raise ValueError("torrent requires 1..10000 files")
    files, targets, directories = [], set(), set()
    offset = 0
    for entry in entries:
        if not isinstance(entry, dict):
            raise ValueError("invalid file entry")
        length, path = entry.get(b"length"), entry.get(b"path")
        if type(length) is not int or not 0 <= length <= MAX_LENGTH - offset:
            raise ValueError("invalid file length")
        if not isinstance(path, list) or not 1 <= len(path) <= 64:
            raise ValueError("file path requires 1..64 components")
        attr = entry.get(b"attr", b"")
        if not isinstance(attr, bytes):
            raise ValueError("invalid file attributes")
        if b"symlink path" in entry or b"l" in attr:
            raise ValueError("symlink entries are not supported")
        parts = tuple(component(p) for p in path)
        key = path_key(parts)
        parents = {key[:n] for n in range(1, len(key))}
        if key in targets or key in directories or parents & targets:
            raise ValueError("duplicate or conflicting torrent paths")
        targets.add(key)
        directories.update(parents)
        files.append(TorrentFile(parts, length, offset, padding=b"p" in attr))
        offset += length
    return tuple(files), offset


def _v2_tree(entries, prefix, out, total):
    """Collect BEP 52 file tree leaves as (path, length, pieces root, padding)."""
    if not isinstance(entries, dict):
        raise ValueError("invalid v2 file tree")
    for name, node in entries.items():
        if not isinstance(name, bytes) or not name:
            raise ValueError("invalid v2 file tree")
        parts = prefix + (component(name),)
        if len(parts) > 64 + 1:  # the tree may repeat the torrent name as its root
            raise ValueError("file path requires 1..64 components")
        if not isinstance(node, dict):
            raise ValueError("invalid v2 file tree")
        if b"" not in node:
            _v2_tree(node, parts, out, total)
            continue
        if len(node) != 1:
            raise ValueError("invalid v2 file entry")
        entry = node[b""]
        if not isinstance(entry, dict):
            raise ValueError("invalid v2 file entry")
        length = entry.get(b"length")
        attr = entry.get(b"attr", b"")
        pieces_root = entry.get(b"pieces root")
        if type(length) is not int or not 0 <= length <= MAX_LENGTH - total[0]:
            raise ValueError("invalid v2 file length")
        if not isinstance(attr, bytes):
            raise ValueError("invalid v2 file attributes")
        if b"l" in attr:
            raise ValueError("symlink entries are not supported")
        if pieces_root is not None and (not isinstance(pieces_root, bytes) or len(pieces_root) != 32):
            raise ValueError("invalid v2 pieces root")
        if length and pieces_root is None:
            raise ValueError("v2 file requires a pieces root")
        if b"p" in attr and pieces_root is not None:
            raise ValueError("v2 padding file must not have a pieces root")
        if len(out) >= MAX_FILES:
            raise ValueError("torrent requires 1..10000 files")
        total[0] += length
        out.append((parts, length, pieces_root, b"p" in attr))


def _v2_manifest(tree):
    entries, total = [], [0]
    _v2_tree(tree, (), entries, total)
    targets, directories = set(), set()
    for parts, *_rest in entries:
        key = path_key(parts)
        parents = {key[:n] for n in range(1, len(key))}
        if key in targets or key in directories or parents & targets:
            raise ValueError("duplicate or conflicting torrent paths")
        targets.add(key)
        directories.update(parents)
    return tuple(entries), total[0]


def _check_piece_layers(root, files, piece_length, *, required=True):
    """Validate BEP 52 piece layers against the file tree when the torrent has them.

    With required=False (magnet metadata before peer hash exchange) a missing or
    partial layer set is allowed; every present entry is still fully validated.
    """
    layers = root.get(b"piece layers")
    if layers is None:
        return {}
    if not isinstance(layers, dict) or len(layers) > MAX_FILES:
        raise ValueError("invalid piece layers")
    roots = {}
    for _path, length, pieces_root, _padding in files:
        if pieces_root is not None and length > piece_length:
            roots[pieces_root] = length
    for key, value in layers.items():
        if not isinstance(key, bytes) or len(key) != 32 or not isinstance(value, bytes):
            raise ValueError("invalid piece layers")
        length = roots.get(key)
        if length is None:
            raise ValueError("piece layers do not match any pieces root")
        if len(value) != -(-length // piece_length) * 32:
            raise ValueError("piece layers hash count does not match file length")
    if required and len(layers) != len(roots):
        raise ValueError("piece layers missing for a file")
    return layers


def _merkle_root(leaves):
    while len(leaves) > 1:
        leaves = [sha256(leaves[i] + leaves[i + 1]).digest() for i in range(0, len(leaves), 2)]
    return leaves[0]


def merkle_levels(leaves):
    """BEP 52 Merkle layers from leaf hashes, zero-padded to a power of two.

    Level 0 is the (padded) leaf layer and the last level is the root. An empty
    file has a single all-zero leaf, matching its pieces root.
    """
    leaves = list(leaves) or [bytes(32)]
    size = 1
    while size < len(leaves):
        size *= 2
    leaves.extend([bytes(32)] * (size - len(leaves)))
    levels = [leaves]
    while len(levels[-1]) > 1:
        current = levels[-1]
        levels.append([sha256(current[i] + current[i + 1]).digest()
                       for i in range(0, len(current), 2)])
    return levels


def merkle_proof(levels, base, index, length, proof_layers):
    """BEP 52 uncle hashes for a range, or None when it cannot be proven.

    The first log2(length)-1 proof layers are implied by the requested range
    itself, so hashes start at the range root's sibling and climb to the root.
    """
    if base >= len(levels) or length < 2 or length & (length - 1) or index % length:
        return None
    layer = levels[base]
    if index + length > len(layer):
        return None
    proof = []
    for layer_index in range(length.bit_length() - 1, proof_layers + 1):
        sibling = (index >> layer_index) ^ 1
        level = base + layer_index
        if level >= len(levels) or sibling >= len(levels[level]):
            return None
        proof.append(levels[level][sibling])
    return tuple(proof)


def _file_root(data, block=V2_BLOCK):
    """BEP 52 Merkle root of a file: 16 KiB leaves, zero hashes to a power of two."""
    leaves = [sha256(data[i:i + block]).digest() for i in range(0, len(data), block)]
    if not leaves:
        return bytes(32)
    size = 1
    while size < len(leaves):
        size *= 2
    leaves.extend([bytes(32)] * (size - len(leaves)))
    return _merkle_root(leaves)


def _piece_root(data, piece_length, block=V2_BLOCK):
    """Merkle root of one piece: leaves past the data are zero hashes."""
    leaves = []
    for i in range(piece_length // block):
        chunk = data[i * block:(i + 1) * block]
        leaves.append(sha256(chunk).digest() if chunk else bytes(32))
    return _merkle_root(leaves)


def _v2_layout(name, files, piece_length, layers, *, required=True):
    """Virtual v1-style layout and piece hashes for a v2-only torrent.

    Every file starts on a piece boundary; the gap after a short last piece
    becomes a padding entry that storage never writes to. With required=False
    a file without its piece layer gets placeholder piece hashes so magnet
    metadata can be parsed before the hashes are fetched from peers.
    """
    real = [(path, length, pieces_root) for path, length, pieces_root, pad in files if not pad]
    single = len(real) == 1 and real[0][0] == (name,)
    # A tree rooted in the torrent name repeats it; paths are relative to it,
    # like v1's `files` paths (the output directory already carries the name).
    if not single and real and all(len(path) > 1 and path[0] == name for path, _, _ in real):
        real = [(path[1:], length, root) for path, length, root in real]
    layout, hashes, pieces, roots = [], [], [], []
    offset = 0
    for path, length, pieces_root in real:
        if length == 0:
            layout.append(TorrentFile(path, 0, offset))
            continue
        npieces = -(-length // piece_length)
        if length > piece_length:
            layer = layers.get(pieces_root)
            if layer is None:
                if required:
                    raise ValueError("piece layers missing for a v2 file")
                if len(hashes) + npieces > MAX_V2_PIECES:
                    raise ValueError("v2 torrent has too many pieces to resolve")
                layer = pieces_root * npieces
            hashes.extend(layer[i:i + 32] for i in range(0, len(layer), 32))
        else:
            hashes.append(pieces_root)
        file_index = len(layout)
        layout.append(TorrentFile(path, length, offset))
        roots.append((pieces_root, offset, length))
        for i in range(npieces):
            pieces.append((file_index, i * piece_length))
        padded = npieces * piece_length
        if padded > length:
            layout.append(TorrentFile((".pad", str(len(layout))), padded - length,
                                      offset + length, padding=True))
        offset += padded
    if single:
        return (), hashes, real[0][1], (), tuple(roots)
    return tuple(layout), hashes, sum(length for _, length, _ in real), tuple(pieces), tuple(roots)


@dataclass(frozen=True)
class Torrent:
    name: str
    length: int
    piece_length: int
    hashes: tuple[bytes, ...]
    info_hash: bytes
    trackers: tuple[str, ...] = ()
    private: bool = False
    nodes: tuple[tuple[str, int], ...] = ()
    files: tuple[TorrentFile, ...] = ()
    info_bytes: bytes = b""
    webseeds: tuple[str, ...] = ()
    meta_version: int = 1
    # Full SHA-256 info hash for v2/hybrid torrents; the v1 SHA-1 stays in info_hash.
    v2_info_hash: bytes = b""
    # V2-only: piece hashes are 32-byte Merkle roots and files are piece-aligned.
    v2_only: bool = False
    # (file index, offset in file) for each piece of a v2-only multi-file torrent.
    v2_pieces: tuple = ()
    # BEP 52 piece layers: pieces root -> concatenated piece-layer hashes.
    v2_layers: dict = field(default_factory=dict)
    # V2-only: (pieces root, payload offset, file length) for each non-empty file.
    v2_files: tuple = ()

    @property
    def multi_file(self):
        return bool(self.files)

    @property
    def hybrid(self):
        return self.meta_version == 2 and not self.v2_only

    @property
    def needs_v2_layers(self):
        """True when a v2-only torrent is missing a piece layer for a file."""
        return self.v2_only and any(
            length > self.piece_length and root not in self.v2_layers
            for root, _offset, length in self.v2_files)

    @classmethod
    def from_bytes(cls, data: bytes, *, strict_layers=True):
        """Parse metainfo; strict_layers=False allows v2 layers to arrive later.

        Magnet metadata carries no `piece layers` (they live outside the info
        dictionary), so the resolver parses it leniently, fetches the hashes
        from peers, and parses again strictly before downloading.
        """
        root = decode(data)
        info = root.get(b"info") if isinstance(root, dict) else None
        if not isinstance(info, dict):
            raise ValueError("torrent requires an info dictionary")
        meta_version = info.get(b"meta version", 1)
        if type(meta_version) is not int or meta_version not in (1, 2):
            raise ValueError(f"unsupported BitTorrent meta version {meta_version!r}")
        v2 = meta_version == 2
        if v2 and b"file tree" not in info:
            raise ValueError("v2 torrent requires a file tree")
        if not v2 and b"file tree" in info:
            raise ValueError("file tree requires meta version 2")
        if not v2 and b"piece layers" in root:
            raise ValueError("piece layers require meta version 2")
        name, piece_length = info.get(b"name"), info.get(b"piece length")
        if type(piece_length) is not int or not 1 <= piece_length <= 16 * 1024 * 1024:
            raise ValueError("piece length must be between 1 byte and 16 MiB")
        safe_name = component(name)
        v2_hash = b""
        v2_files, v2_total, layers = (), 0, {}
        if v2:
            if piece_length < V2_BLOCK or piece_length & (piece_length - 1):
                raise ValueError("v2 piece length must be a power of two of at least 16 KiB")
            v2_files, v2_total = _v2_manifest(info[b"file tree"])
            layers = _check_piece_layers(root, v2_files, piece_length, required=strict_layers)
            v2_hash = sha256(encode(info)).digest()

        v2_only = v2 and b"pieces" not in info
        v2_pieces, v2_roots = (), ()
        if v2_only:
            if b"files" in info or b"length" in info:
                raise ValueError("v2-only torrent must not carry v1 file fields")
            files, v1_hashes, length, v2_pieces, v2_roots = _v2_layout(
                safe_name, v2_files, piece_length, layers, required=strict_layers)
            hashes = b"".join(v1_hashes)
            info_hash = v2_hash[:20]  # the peer/tracker identifier is truncated
        else:
            if (b"files" in info) == (b"length" in info):
                raise ValueError("torrent requires exactly one of length or files")
            length, hashes = info.get(b"length"), info.get(b"pieces")
            files = ()
            if b"files" in info:
                files, length = manifest(info[b"files"])
            if type(length) is not int or not 0 <= length <= MAX_LENGTH:
                raise ValueError("invalid file length")
            count = (length + piece_length - 1) // piece_length
            if not isinstance(hashes, bytes) or len(hashes) != count * 20:
                raise ValueError("piece hash count does not match file length")
            info_hash = sha1(encode(info)).digest()
            if v2:
                real = ([(f.path, f.length) for f in files if not f.padding] if files
                        else [((safe_name,), length)])
                v2_real = [(path, size) for path, size, _r, pad in v2_files if not pad]
                padding = sum(f.length for f in files if f.padding)
                rooted = [((safe_name,) + path, size) for path, size in real]
                if (v2_real not in (real, rooted)
                        or v2_total + padding != length
                        or any(f.offset % piece_length for f in files if not f.padding and f.length)):
                    raise ValueError("v1 and v2 file trees describe different content")
        private = info.get(b"private", 0)
        if type(private) is not int or private not in (0, 1):
            raise ValueError("private flag must be 0 or 1")
        nodes = root.get(b"nodes", [])
        if not isinstance(nodes, list) or len(nodes) > 8:
            raise ValueError("torrent nodes must contain at most 8 bootstrap endpoints")
        contacts = []
        for node in nodes:
            if (not isinstance(node, list) or len(node) != 2
                    or not isinstance(node[0], bytes) or not 1 <= len(node[0]) <= 253
                    or type(node[1]) is not int or not 1 <= node[1] <= 65535):
                raise ValueError("invalid torrent bootstrap node")
            contacts.append((node[0].decode("utf-8"), node[1]))
        trackers = []
        announce = root.get(b"announce")
        tiers = root.get(b"announce-list", [])
        if not isinstance(tiers, list):
            raise ValueError("invalid announce-list")
        for tier in tiers:
            if not isinstance(tier, list):
                raise ValueError("invalid tracker tier")
            for url in tier:
                if not isinstance(url, bytes):
                    raise ValueError("tracker URLs must be strings")
                trackers.append(url.decode("utf-8"))
        if announce is not None:
            if not isinstance(announce, bytes):
                raise ValueError("invalid announce URL")
            trackers.append(announce.decode("utf-8"))
        webseeds = []
        raw_urls = root.get(b"url-list")
        if isinstance(raw_urls, bytes):
            raw_urls = [raw_urls]
        if isinstance(raw_urls, list):
            for entry in raw_urls:
                if not isinstance(entry, bytes) or len(entry) > 2048:
                    continue
                try:
                    url = entry.decode("utf-8").strip()
                except UnicodeDecodeError:
                    continue
                if url.startswith(("http://", "https://")) and url not in webseeds:
                    webseeds.append(url)
                    if len(webseeds) >= 8:
                        break
        hash_size = 32 if v2_only else 20
        return cls(safe_name, length, piece_length,
                   tuple(hashes[i:i + hash_size] for i in range(0, len(hashes), hash_size)),
                   info_hash, tuple(dict.fromkeys(trackers)),
                   private=bool(private), nodes=tuple(dict.fromkeys(contacts)), files=files,
                   info_bytes=encode(info), webseeds=tuple(webseeds),
                   meta_version=meta_version, v2_info_hash=v2_hash,
                   v2_only=v2_only, v2_pieces=v2_pieces, v2_layers=layers,
                   v2_files=v2_roots)

    @classmethod
    def load(cls, path: Path):
        with path.open("rb") as stream:
            return cls.from_bytes(stream.read(16 * 1024 * 1024 + 1))

    def piece_size(self, index: int) -> int:
        if not 0 <= index < len(self.hashes):
            raise ValueError("invalid piece index")
        if self.v2_pieces:
            file_index, offset = self.v2_pieces[index]
            return min(self.piece_length, self.files[file_index].length - offset)
        return min(self.piece_length, self.length - index * self.piece_length)

    def selected_pieces(self, selected_files) -> set[int]:
        """Return piece indices overlapping the given 0-based file indices.

        Handles both v1 byte-offset layout and v2 piece-aligned per-file layout.
        Padding files are ignored; raises ValueError on invalid or empty selection.
        """
        indices = sorted({int(i) for i in selected_files})
        if not indices:
            raise ValueError("no files selected")
        file_count = len(self.files)
        for i in indices:
            if not 0 <= i < file_count:
                raise ValueError(f"invalid file index: {i}")
        chosen = {i for i in indices if not self.files[i].padding and self.files[i].length > 0}
        if not chosen:
            raise ValueError("selected files contain no payload data")
        if self.v2_pieces:
            return {p for p, (fi, _off) in enumerate(self.v2_pieces) if fi in chosen}
        wanted = set()
        plen = self.piece_length
        for i in chosen:
            f = self.files[i]
            first = f.offset // plen
            last = (f.offset + f.length - 1) // plen
            wanted.update(range(first, last + 1))
        return wanted

    def matches_piece(self, index: int, data: bytes) -> bool:
        """True when data hashes to this piece (v1 SHA-1, or a v2 Merkle root)."""
        if len(data) != self.piece_size(index):
            return False
        if not self.v2_only:
            return sha1(data).digest() == self.hashes[index]
        if self.v2_pieces:
            file_index, offset = self.v2_pieces[index]
            file_length = self.files[file_index].length
        else:
            file_length = self.length
        if file_length <= self.piece_length:
            return _file_root(data) == self.hashes[index]
        return _piece_root(data, self.piece_length) == self.hashes[index]


AUTO_MIN_PIECE = 256 * 1024
AUTO_MAX_PIECE = 16 * 1024 * 1024
AUTO_TARGET_PIECES = 2000
HASH_CHUNK = 8 * 1024 * 1024  # bytes read per hashing work unit (whole pieces)


def auto_piece_length(total):
    """Smallest power of two >= 256 KiB giving at most ~2000 pieces (max 16 MiB).

    Equals the fixed 256 KiB default for payloads up to 500 MiB.
    """
    length = AUTO_MIN_PIECE
    while length < AUTO_MAX_PIECE and total > length * AUTO_TARGET_PIECES:
        length *= 2
    return length


def _hash_threads():
    # Each worker holds one HASH_CHUNK (or one piece, if larger) in memory.
    return max(1, min(8, os.cpu_count() or 1))


def _is_link(info):
    return stat.S_ISLNK(info.st_mode) or bool(
        getattr(info, "st_file_attributes", 0) & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0))


_DIR_FD = os.open in os.supports_dir_fd and hasattr(os, "O_NOFOLLOW") and hasattr(os, "O_DIRECTORY")
_READ_FLAGS = (os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
               | getattr(os, "O_NONBLOCK", 0) | getattr(os, "O_CLOEXEC", 0))


def _open_below(root, parts, length):
    """Open root/parts without following links; it must be a regular file of `length` bytes."""
    if _DIR_FD:
        dir_flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | getattr(os, "O_CLOEXEC", 0)
        directory = os.open(root, dir_flags)
        try:
            for part in parts[:-1]:
                child = os.open(part, dir_flags, dir_fd=directory)
                os.close(directory)
                directory = child
            fd = os.open(parts[-1], _READ_FLAGS, dir_fd=directory)
        finally:
            os.close(directory)
    else:
        path = Path(root).joinpath(*parts)
        reject_symlinks(path)
        fd = os.open(path, _READ_FLAGS)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise ValueError(f"payload must be a regular file: {Path(root).joinpath(*parts)}")
        if info.st_size != length:
            raise ValueError("source changed while creating torrent")
        return os.fdopen(fd, "rb", buffering=0)
    except BaseException:
        os.close(fd)
        raise


def _python_hashes(root, inputs, piece_length, threads):
    """Piece SHA-1s over files laid end to end, hashed on a thread pool.

    Workers take chunks of whole pieces, fill a reused per-thread buffer with
    large readinto calls that cross file boundaries, and hash memoryview slices;
    hashlib and file reads release the GIL, so chunks run in parallel.
    """
    total = sum(length for _, length in inputs)
    per_chunk = max(1, HASH_CHUNK // piece_length) * piece_length
    starts, offset = [], 0
    for _, length in inputs:
        starts.append(offset)
        offset += length
    ends = [s + length for s, (_, length) in zip(starts, inputs)]
    local = threading.local()

    def work(chunk):
        start = chunk * per_chunk
        size = min(per_chunk, total - start)
        buffer = getattr(local, "buffer", None)
        if buffer is None:
            buffer = local.buffer = bytearray(min(per_chunk, total))
        view = memoryview(buffer)[:size]
        pos, index = 0, bisect_right(ends, start)
        while pos < size:
            parts, length = inputs[index]
            take = min(size - pos, ends[index] - start - pos)
            if take:
                with _open_below(root, parts, length) as stream:
                    stream.seek(start + pos - starts[index])
                    done = 0
                    while done < take:
                        n = stream.readinto(view[pos + done:pos + take])
                        if not n:
                            raise ValueError("source changed while creating torrent")
                        done += n
                pos += take
            index += 1
        return b"".join(sha1(view[i:i + piece_length]).digest() for i in range(0, size, piece_length))

    chunks = range(-(-total // per_chunk))
    if threads <= 1 or len(chunks) <= 1:
        return b"".join(map(work, chunks))
    pool = ThreadPoolExecutor(max_workers=min(threads, len(chunks)), thread_name_prefix="cbtorrent-create")
    try:
        return b"".join(pool.map(work, chunks))
    finally:
        pool.shutdown(wait=True, cancel_futures=True)


def _source_error(error):
    """Map an OSError from reopening a payload file to the create() error, or None."""
    code = getattr(error, "errno", None)
    # ELOOP on POSIX; ERROR_CANT_ACCESS_FILE when the Win32 walk hits a reparse point.
    if code == errno_mod.ELOOP or getattr(error, "winerror", None) == 1920:
        return ValueError("payload path must not be a symbolic link")
    if code in (errno_mod.ENOTDIR, errno_mod.ENOENT) or str(error) == native.SHORT_ERROR:
        return ValueError("source changed while creating torrent")
    return None


def _native_hashes(root, inputs, piece_length, threads):
    try:
        return native.create_hashes(root, ["/".join(parts) for parts, _ in inputs],
                                    [length for _, length in inputs], piece_length, threads)
    except OSError as error:
        mapped = _source_error(error)
        if mapped is None:
            raise
        raise mapped from error


def piece_hashes(root, inputs, piece_length, *, threads=None):
    """Concatenated piece hashes of `inputs` ((path parts, length) below `root`)."""
    if not sum(length for _, length in inputs):
        return b""
    threads = _hash_threads() if threads is None else max(1, threads)
    if native.active():
        return _native_hashes(root, inputs, piece_length, threads)
    try:
        return _python_hashes(root, inputs, piece_length, threads)
    except OSError as error:
        mapped = _source_error(error)
        if mapped is None:
            raise
        raise mapped from error


def create(source: Path, destination: Path, *, piece_length=256 * 1024, trackers=(), nodes=(), webseeds=(),
           threads=None):
    """Create v1 metainfo for a file or directory.

    `piece_length` may be "auto" (see auto_piece_length). Pieces are hashed in
    parallel (native core if active, else a hashlib thread pool) with bounded
    buffers; the output is byte-identical to sequential hashing.
    """
    if piece_length != "auto" and not 1 <= piece_length <= 16 * 1024 * 1024:
        raise ValueError("piece length must be between 1 byte and 16 MiB")
    source, destination = Path(source), Path(destination)
    reject_symlinks(source)
    component(source.name.encode("utf-8"))
    entries = []
    if source.is_dir():
        directory_count = 0
        def walk_error(error):
            raise error
        for directory, dirs, names in os.walk(source, followlinks=False, onerror=walk_error):
            directory_count += 1
            if directory_count + len(dirs) > MAX_FILES:
                raise ValueError("source has too many directories")
            sizes = {}
            for name in dirs + names:
                candidate = Path(directory) / name
                info = os.lstat(candidate)
                if _is_link(info):
                    raise ValueError(f"payload path must not be a symbolic link: {candidate.absolute()}")
                component(name.encode("utf-8"))
                sizes[name] = info
            for name in names:
                candidate = Path(directory) / name
                if not stat.S_ISREG(sizes[name].st_mode):
                    raise ValueError(f"payload must be a regular file: {candidate}")
                entries.append({b"length": sizes[name].st_size,
                                b"path": [p.encode("utf-8") for p in candidate.relative_to(source).parts]})
                if len(entries) > MAX_FILES:
                    raise ValueError("source has too many files")
        entries.sort(key=lambda e: e[b"path"])
        files, length = manifest(entries)
        root, inputs = source, [(f.path, f.length) for f in files]
        layout = {b"files": entries}
    else:
        with open_payload(source) as stream:
            length = os.fstat(stream.fileno()).st_size
        root, inputs = source.parent, [((source.name,), length)]
        layout = {b"length": length}
    if piece_length == "auto":
        piece_length = auto_piece_length(length)
    if (length + piece_length - 1) // piece_length > (16 * 1024 * 1024) // 20:
        raise ValueError("piece hashes exceed metainfo size limit")
    pieces = piece_hashes(root, inputs, piece_length, threads=threads)
    info = {b"name": source.name.encode("utf-8"), **layout,
            b"piece length": piece_length, b"pieces": pieces}
    root = {b"info": info, b"created by": b"cbtorrent/0.2"}
    if trackers:
        root[b"announce"] = trackers[0].encode("utf-8")
        root[b"announce-list"] = [[url.encode("utf-8")] for url in trackers]
    if nodes:
        root[b"nodes"] = [[host.encode("utf-8"), port] for host, port in nodes]
    if webseeds:
        root[b"url-list"] = [url.encode("utf-8") for url in webseeds]
    raw = encode(root)
    torrent = Torrent.from_bytes(raw)
    with destination.open("xb") as stream:
        stream.write(raw)
    return torrent
