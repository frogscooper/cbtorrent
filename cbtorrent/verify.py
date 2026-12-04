"""Read-only check of a completed download against its torrent.

`verify_payload` never creates, truncates, or writes payload files. It first
scans the layout (refusing links and special files, as storage and seeding do),
then hashes every piece whose bytes are all present: on the native store's
parallel rehash when the Zig core is active and every file exists, otherwise in
Python. A piece is *missing* when any of its bytes lie past the end of a short
or absent file, *bad* when its bytes are present but the SHA-1 differs.
"""
from bisect import bisect_right
from collections import OrderedDict
import os
from pathlib import Path
import stat
import sys
import time

from . import native
from .filepaths import open_payload, reject_symlinks
from .metainfo import TorrentFile

MAX_OPEN_FILES = 64
PROGRESS_INTERVAL = 1.0


def piece_ranges(indices):
    """Sorted indices as inclusive [first, last] runs: [1, 2, 3, 7] -> [[1, 3], [7, 7]]."""
    runs = []
    for index in sorted(indices):
        if runs and runs[-1][1] == index - 1:
            runs[-1][1] = index
        else:
            runs.append([index, index])
    return runs


class _Layout:
    """Where each torrent file lives and how many of its bytes exist on disk."""

    def __init__(self, torrent, path):
        self.torrent = torrent
        # A single-file torrent has no file list; treat it as one entry at offset 0.
        self.files = torrent.files or (TorrentFile((torrent.name,), torrent.length, 0),)
        path = Path(path)
        reject_symlinks(path)
        if torrent.multi_file:
            if not path.is_dir():
                raise ValueError(f"multi-file payload must be a directory: {path}")
            self.root = Path(os.path.abspath(path))
            self.paths = [None if f.padding else self.root.joinpath(*f.path) for f in torrent.files]
            self.names = ["/".join(f.path) for f in torrent.files]
        else:
            self.root = Path(os.path.abspath(path)).parent
            self.paths = [Path(os.path.abspath(path))]
            self.names = [torrent.name]
        self.sizes = []  # actual size on disk, or None when the file is absent
        for target, file in zip(self.paths, self.files):
            if target is None:  # padding is a hole, always accounted for
                self.sizes.append(file.length)
                continue
            reject_symlinks(target)
            try:
                info = target.lstat()
            except FileNotFoundError:
                if not torrent.multi_file:
                    raise
                self.sizes.append(None)
                continue
            if not stat.S_ISREG(info.st_mode):
                raise ValueError(f"payload must be a regular file: {target}")
            self.sizes.append(info.st_size)
        self.offsets = tuple(f.offset for f in self.files)
        self.ends = tuple(f.offset + f.length for f in self.files)
        # Bytes of each file that can be read: a long file still only supplies its length.
        self.available = [0 if size is None else min(size, f.length)
                          for size, f in zip(self.sizes, self.files)]

    def overlapping(self, index):
        """Indices of files holding at least one byte of piece `index`."""
        start = index * self.torrent.piece_length
        end = start + self.torrent.piece_size(index)
        found = []
        position = bisect_right(self.ends, start)
        while position < len(self.ends) and self.offsets[position] < end:
            if self.ends[position] > self.offsets[position]:
                found.append(position)
            position += 1
        return found

    def present(self, index):
        start = index * self.torrent.piece_length
        end = start + self.torrent.piece_size(index)
        for position in self.overlapping(index):
            need = min(end, self.ends[position]) - self.offsets[position]
            if self.available[position] < need:
                return False
        return True


class _PythonReader:
    """Bounded cache of checked read-only handles; reads stop at a short file."""

    def __init__(self, layout):
        self.layout = layout
        self.handles = OrderedDict()

    def _handle(self, position):
        handle = self.handles.get(position)
        if handle is not None:
            self.handles.move_to_end(position)
            return handle
        if len(self.handles) >= MAX_OPEN_FILES:
            self.handles.popitem(last=False)[1].close()
        handle = open_payload(self.layout.paths[position])
        self.handles[position] = handle
        return handle

    def piece(self, index):
        torrent = self.layout.torrent
        start = index * torrent.piece_length
        remaining = torrent.piece_size(index)
        out = bytearray()
        for position in self.layout.overlapping(index):
            offset = start - self.layout.offsets[position]
            take = min(remaining, self.layout.ends[position] - start)
            if self.layout.files[position].padding:
                out += bytes(take)
                start += take
                remaining -= take
                continue
            handle = self._handle(position)
            handle.seek(offset)
            chunk = handle.read(take)
            out += chunk
            if len(chunk) != take:
                return None
            start += take
            remaining -= take
        return bytes(out)

    def close(self):
        while self.handles:
            self.handles.popitem()[1].close()


def _hash_python(layout, candidates, progress):
    verified = set()
    reader = _PythonReader(layout)
    torrent = layout.torrent
    try:
        done_bytes = 0
        next_report = time.monotonic() + PROGRESS_INTERVAL
        for count, index in enumerate(candidates, 1):
            data = reader.piece(index)
            if data is not None and torrent.matches_piece(index, data):
                verified.add(index)
            done_bytes += torrent.piece_size(index)
            if progress is not None and (time.monotonic() >= next_report or count == len(candidates)):
                progress(count, len(candidates), done_bytes)
                next_report = time.monotonic() + PROGRESS_INTERVAL
    finally:
        reader.close()
    return verified


def _hash_native(layout, progress):
    torrent = layout.torrent
    rels = layout.names if torrent.multi_file else [layout.paths[0].name]
    store = native.NativeStore(layout.root, rels, [f.length for f in layout.files],
                               torrent.piece_length, torrent.hashes,
                               writable=False, check_size=False)
    try:
        if progress is not None:
            progress(0, len(torrent.hashes), 0)
        # Short reads count as unverified, not errors; the layout classifies them.
        verified, _ = store.rehash()
        if progress is not None:
            progress(len(torrent.hashes), len(torrent.hashes), torrent.length)
        return verified
    finally:
        store.close()


def verify_payload(torrent, path, *, engine="auto", progress=None):
    """Check `path` against `torrent` without modifying it; return a JSON-ready report.

    engine is "auto" (native when active), "native", or "python". The native
    store needs every file to exist; with a file absent auto uses Python.
    """
    if engine not in ("auto", "native", "python"):
        raise ValueError("engine must be auto, native, or python")
    if engine == "native" and not native.active():
        raise ValueError("native core is not active")
    began = time.perf_counter()
    layout = _Layout(torrent, path)
    npieces = len(torrent.hashes)
    present = [index for index in range(npieces) if layout.present(index)]
    use_native = (engine == "native" or (engine == "auto" and native.active())) \
        and None not in layout.sizes and not torrent.v2_only
    if engine == "native" and torrent.v2_only:
        raise ValueError("native verification does not support v2-only torrents")
    if engine == "native" and not use_native:
        raise ValueError("native verification needs every payload file to exist")
    if use_native:
        verified = _hash_native(layout, progress) & set(present)
    else:
        verified = _hash_python(layout, present, progress)
    elapsed = time.perf_counter() - began

    present_set = set(present)
    missing = [i for i in range(npieces) if i not in present_set]
    bad = [i for i in present if i not in verified]
    size = torrent.piece_size
    hashed_bytes = sum(size(i) for i in present)
    files = []
    bad_by_file, missing_by_file = {}, {}
    for kind, indices in ((bad_by_file, bad), (missing_by_file, missing)):
        for index in indices:
            for position in layout.overlapping(index):
                kind.setdefault(position, []).append(index)
    for position, file in enumerate(layout.files):
        actual = layout.sizes[position]
        status = ("missing" if actual is None else
                  "size_mismatch" if actual != file.length else "ok")
        if status == "ok" and position not in bad_by_file and position not in missing_by_file:
            continue
        files.append(dict(path=layout.names[position], length=file.length, size=actual,
                          status=status,
                          bad_pieces=piece_ranges(bad_by_file.get(position, ())),
                          missing_pieces=piece_ranges(missing_by_file.get(position, ()))))
    complete = not bad and not missing and not files
    return dict(
        name=torrent.name, info_hash=torrent.info_hash.hex(), path=str(path),
        engine="native" if use_native else "python",
        complete=complete,
        pieces=dict(total=npieces, ok=len(verified), bad=len(bad), missing=len(missing)),
        bytes=dict(total=torrent.length, ok=sum(size(i) for i in verified),
                   bad=sum(size(i) for i in bad), missing=sum(size(i) for i in missing),
                   hashed=hashed_bytes),
        bad_pieces=piece_ranges(bad), missing_pieces=piece_ranges(missing),
        files=files,
        elapsed_seconds=round(elapsed, 6),
        mib_per_second=round(hashed_bytes / (1 << 20) / elapsed, 3) if elapsed > 0 else None,
    )


def format_report(report):
    pieces, sizes = report["pieces"], report["bytes"]
    lines = [
        f"{report['name']} ({report['info_hash']})",
        f"{'COMPLETE' if report['complete'] else 'INCOMPLETE'}: "
        f"{pieces['ok']}/{pieces['total']} pieces ok, {pieces['bad']} bad, {pieces['missing']} missing",
        f"bytes: {sizes['ok']} ok, {sizes['bad']} bad, {sizes['missing']} missing of {sizes['total']}",
    ]
    def runs(value):
        return ", ".join(str(a) if a == b else f"{a}-{b}" for a, b in value)
    for file in report["files"]:
        detail = [file["status"]]
        if file["status"] == "size_mismatch":
            detail.append(f"size {file['size']} != {file['length']}")
        if file["bad_pieces"]:
            detail.append(f"bad pieces {runs(file['bad_pieces'])}")
        if file["missing_pieces"]:
            detail.append(f"missing pieces {runs(file['missing_pieces'])}")
        lines.append(f"  {file['path']}: {'; '.join(detail)}")
    rate = report["mib_per_second"]
    lines.append(f"{report['engine']} hash: {report['elapsed_seconds']:.3f}s"
                 + (f", {rate:.1f} MiB/s" if rate is not None else ""))
    return "\n".join(lines)


def stderr_progress(done, total, done_bytes):
    print(f"verify: {done}/{total} pieces ({done_bytes} bytes)", file=sys.stderr, flush=True)
