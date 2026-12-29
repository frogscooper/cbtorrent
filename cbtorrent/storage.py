"""Verified partial-file & direct sparse multi-file storage.

Resume trusts SHA-1 piece hashes, never saved flags. Single-file torrents write
into `<output>.part` and publish via hard link + unlink; multi-file torrents
write verified pieces directly into sparse files inside `<output>.part/` using a
bounded LRU FD cache and publish atomically in O(1) via `os.rename` with zero
extra disk space or copy pass.

When the Zig core is built (native.py), Python still creates, checks, and
publishes the files; the native store then performs SHA-1 verification and
positional reads/writes without the GIL, and resume rehashes pieces on several
threads. The verified set is only updated after a native verify-and-write.
"""
import asyncio
from bisect import bisect_right
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha1
import os
from pathlib import Path
import stat
import threading

from . import native
from .filepaths import reject_symlinks

MAX_OPEN_FILES = 64


def _preallocate(fh, length: int) -> None:
    """Reserve contiguous extents on POSIX (posix_fallocate) and Windows (NTFS FileAllocationInfo)."""
    if length <= 0:
        return
    if (1 << 20) <= length <= (64 << 30):
        if hasattr(os, "posix_fallocate"):
            try:
                os.posix_fallocate(fh.fileno(), 0, length)
                return
            except OSError:
                pass
        elif native.active() and native.preallocate_file(fh, length):
            return
    fh.truncate(length)


class Storage:
    def __init__(self, torrent, output, *, resume=False):
        self.torrent = torrent
        self.output = Path(output)
        self.part = self.output.with_name(self.output.name + ".part")
        self.verified = set()
        self.stream = None
        self._fds: OrderedDict[int, object] = OrderedDict()
        self._dirty_files: set[int] = set()
        self._ends = tuple(f.offset + f.length for f in torrent.files) if torrent.multi_file else ()
        self._closed = False
        self._io_lock = threading.Lock()
        self._executor = None
        self._hash_executor = None
        self.native_store = None

        reject_symlinks(self.output)
        reject_symlinks(self.part)
        if self.output.exists() or self.output.is_symlink():
            raise FileExistsError(self.output)
        if self.part.is_symlink():
            raise ValueError("partial path must not be a symbolic link")

        try:
            if torrent.multi_file:
                self._init_multifile(resume=resume)
            else:
                self._init_singlefile(resume=resume)
        except BaseException:
            self.close()
            raise

    def _init_singlefile(self, *, resume: bool):
        if self.part.exists():
            saved = self.part.stat()
            if not stat.S_ISREG(saved.st_mode) or saved.st_nlink != 1:
                raise ValueError("partial payload must be a regular file with no hard links")
        creating = not (resume and self.part.exists())
        self.stream = self.part.open("x+b" if creating else "r+b", buffering=0)
        if native.active() and not self.torrent.v2_only:
            # Size first, then hash: bytes past the old end read as zeros and fail
            # verification unless the torrent's piece really is all zeros.
            if creating:
                _preallocate(self.stream, self.torrent.length)
            else:
                self.stream.truncate(self.torrent.length)
            self.stream.close()
            self.stream = None
            self._open_native([self.part.name], [self.torrent.length], self.part.parent, resume)
            return
        if resume:
            for index, _expected in enumerate(self.torrent.hashes):
                self.stream.seek(index * self.torrent.piece_length)
                data = self.stream.read(self.torrent.piece_size(index))
                if self.torrent.matches_piece(index, data):
                    self.verified.add(index)
        if creating:
            _preallocate(self.stream, self.torrent.length)
        else:
            self.stream.truncate(self.torrent.length)

    def _init_multifile(self, *, resume: bool):
        if self.part.exists():
            if not resume:
                raise FileExistsError(self.part)
            if not self.part.is_dir():
                raise ValueError("partial multi-file staging path must be a directory")
        else:
            self.part.mkdir()

        created_dirs = set()
        for file in self.torrent.files:
            if file.padding:
                continue  # alignment gaps are never written
            parent = self.part
            for part_name in file.path[:-1]:
                parent = parent / part_name
                if parent not in created_dirs:
                    reject_symlinks(parent)
                    if parent.exists():
                        if not parent.is_dir() or parent.is_symlink():
                            raise ValueError("partial directory component is not a real directory")
                    else:
                        parent.mkdir()
                    created_dirs.add(parent)
            target = self.part.joinpath(*file.path)
            reject_symlinks(target)
            if target.exists():
                if not resume:
                    raise FileExistsError(target)
                saved = target.stat()
                if not stat.S_ISREG(saved.st_mode) or saved.st_nlink != 1:
                    raise ValueError("partial payload file must be a regular file with no hard links")
                with target.open("r+b", buffering=0) as fh:
                    fh.truncate(file.length)
            else:
                with target.open("x+b", buffering=0) as fh:
                    if file.length:
                        _preallocate(fh, file.length)

        if native.active() and not self.torrent.v2_only:
            self._open_native(["/".join(f.path) for f in self.torrent.files],
                              [f.length for f in self.torrent.files], self.part, resume)
            return
        if resume:
            with self._io_lock:
                for index, _expected in enumerate(self.torrent.hashes):
                    size = self.torrent.piece_size(index)
                    data = self._read_at_locked(index * self.torrent.piece_length, size)
                    if self.torrent.matches_piece(index, data):
                        self.verified.add(index)

    def _open_native(self, rels, lengths, root, resume):
        root = Path(os.path.abspath(root))
        reject_symlinks(root)
        self.native_store = native.NativeStore(
            root, rels, lengths, self.torrent.piece_length, self.torrent.hashes,
            writable=True, check_size=False, max_open=MAX_OPEN_FILES)
        if resume:
            verified, _ = self.native_store.rehash()
            self.verified.update(verified)

    def _pool(self):
        if self._executor is None:
            self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="cbtorrent-io")
        return self._executor

    def _hash_pool(self):
        if self._hash_executor is None:
            workers = min(4, max(2, os.cpu_count() or 2))
            self._hash_executor = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="cbtorrent-sha1")
        return self._hash_executor

    def _verify_hash(self, index, data):
        if self.native_store is not None:
            if not self.native_store.verify(index, data):
                raise ValueError("cannot commit an unverified piece")
            return
        if not self.torrent.matches_piece(index, data):
            raise ValueError("cannot commit an unverified piece")

    def _write_verified(self, index, data):
        with self._io_lock:
            self._write_at_locked(index * self.torrent.piece_length, data)
            self.verified.add(index)

    def _get_fd_locked(self, file_idx: int):
        if self._closed:
            raise OSError("storage is closed")
        fh = self._fds.get(file_idx)
        if fh is not None:
            self._fds.move_to_end(file_idx)
            return fh
        if len(self._fds) >= MAX_OPEN_FILES:
            old_idx, old_fh = self._fds.popitem(last=False)
            try:
                if old_idx in self._dirty_files:
                    old_fh.flush()
                    os.fsync(old_fh.fileno())
                    self._dirty_files.discard(old_idx)
            finally:
                old_fh.close()
        file = self.torrent.files[file_idx]
        if file.padding:
            raise OSError("padding has no file descriptor")
        target = self.part.joinpath(*file.path)
        reject_symlinks(target)
        fh = target.open("r+b", buffering=0)
        self._fds[file_idx] = fh
        return fh

    def _write_at_locked(self, start: int, data: bytes):
        if not self.torrent.multi_file:
            if self.stream is None:
                raise OSError("storage is closed")
            self.stream.seek(start)
            view = memoryview(data)
            while view:
                written = self.stream.write(view)
                if not written:
                    raise OSError("short disk write")
                view = view[written:]
            return
        if self._closed:
            raise OSError("storage is closed")
        pos = 0
        total = len(data)
        view = memoryview(data)
        index = bisect_right(self._ends, start)
        while pos < total and index < len(self.torrent.files):
            file = self.torrent.files[index]
            take = min(total - pos, file.offset + file.length - start)
            if take:
                if not file.padding:
                    fh = self._get_fd_locked(index)
                    fh.seek(start - file.offset)
                    sub = view[pos:pos + take]
                    while sub:
                        written = fh.write(sub)
                        if not written:
                            raise OSError("short disk write")
                        sub = sub[written:]
                    self._dirty_files.add(index)
                pos += take
                start += take
            index += 1
        if pos != total:
            raise OSError("write exceeded multi-file manifest bounds")

    def _read_at_locked(self, start: int, length: int) -> bytes:
        if not self.torrent.multi_file:
            if self.stream is None:
                raise OSError("storage is closed")
            self.stream.seek(start)
            return self.stream.read(length)
        if self._closed:
            raise OSError("storage is closed")
        out = bytearray()
        index = bisect_right(self._ends, start)
        while len(out) < length and index < len(self.torrent.files):
            file = self.torrent.files[index]
            take = min(length - len(out), file.offset + file.length - start)
            if take:
                if file.padding:
                    out.extend(bytes(take))  # alignment gap reads back as zeros
                else:
                    fh = self._get_fd_locked(index)
                    fh.seek(start - file.offset)
                    chunk = fh.read(take)
                    if len(chunk) != take:
                        raise OSError("short disk read")
                    out.extend(chunk)
                start += take
            index += 1
        return bytes(out)

    def _native_write(self, index, data):
        store = self.native_store
        if store is None:
            raise OSError("storage is closed")
        if not store.verify_write(index, data):
            raise ValueError("cannot commit an unverified piece")
        self.verified.add(index)

    def write(self, index, data):
        if self.native_store is not None:
            return self._native_write(index, data)
        # Run SHA-1 outside the I/O lock so hashing never blocks concurrent reads.
        self._verify_hash(index, data)
        self._write_verified(index, data)

    def submit_native_write(self, index, data, on_done, *, prehashed_digest=None):
        """Queue verify+write on Zig's native async worker pool (zero Task/Future per piece)."""
        store = self.native_store
        if store is None:
            raise OSError("storage is closed")

        def _done(idx, rc):
            if rc == 0:
                self.verified.add(idx)
            on_done(idx, rc)

        store.submit_write(index, data, _done, prehashed_digest=prehashed_digest)

    async def write_async(self, index, data):
        """Hash on a parallel GIL-releasing SHA-1 pool, then write on a serialized I/O thread.

        Natively, one GIL-free call verifies and writes on the hash pool.
        """
        loop = asyncio.get_running_loop()
        if self.native_store is not None:
            return await loop.run_in_executor(self._hash_pool(), self._native_write, index, data)
        await loop.run_in_executor(self._hash_pool(), self._verify_hash, index, data)
        return await loop.run_in_executor(self._pool(), self._write_verified, index, data)

    def read(self, index, offset, length):
        if index not in self.verified or offset < 0 or not 0 < length <= 16384:
            raise ValueError("invalid or unavailable block")
        if offset + length > self.torrent.piece_size(index):
            raise ValueError("block crosses piece boundary")
        store = self.native_store
        if store is not None:
            return store.read(index * self.torrent.piece_length + offset, length)
        with self._io_lock:
            data = self._read_at_locked(index * self.torrent.piece_length + offset, length)
        if len(data) != length:
            raise OSError("short disk read")
        return data

    def _close_stream(self):
        with self._io_lock:
            self._closed = True
            store, self.native_store = self.native_store, None
            if store is not None:
                store.close(sync=False)
            if self.stream is not None:
                self.stream.close()
                self.stream = None
            while self._fds:
                _, fh = self._fds.popitem(last=False)
                try:
                    fh.close()
                except OSError:
                    pass

    def _fsync_and_close_locked(self):
        if self.native_store is not None:
            store, self.native_store = self.native_store, None
            store.close(sync=True)
            self._closed = True
            return
        if not self.torrent.multi_file:
            if self.stream is not None:
                self.stream.flush()
                os.fsync(self.stream.fileno())
                self.stream.close()
                self.stream = None
        else:
            while self._fds:
                idx, fh = self._fds.popitem(last=False)
                try:
                    if idx in self._dirty_files:
                        fh.flush()
                        os.fsync(fh.fileno())
                        self._dirty_files.discard(idx)
                finally:
                    fh.close()
        self._closed = True

    def publish(self, *, wanted=None):
        if wanted is None:
            if len(self.verified) != len(self.torrent.hashes):
                raise ValueError("download is incomplete")
        elif not set(wanted).issubset(self.verified):
            raise ValueError("download is incomplete")
        reject_symlinks(self.output)
        if self.output.exists() or self.output.is_symlink():
            raise FileExistsError(self.output)
        with self._io_lock:
            self._fsync_and_close_locked()
        if not self.torrent.multi_file:
            os.link(self.part, self.output)
            self.part.unlink()
        else:
            # Atomic O(1) directory publication: zero extra disk space and zero copy pass.
            os.rename(self.part, self.output)

    async def publish_async(self, *, wanted=None):
        await asyncio.get_running_loop().run_in_executor(self._pool(), lambda: self.publish(wanted=wanted))
        self.close()

    def close(self):
        # Drain in-flight hash and disk-write workers before closing OS file handles.
        if self._hash_executor is not None:
            self._hash_executor.shutdown(wait=True)
            self._hash_executor = None
        if self._executor is not None:
            self._executor.shutdown(wait=True)
            self._executor = None
        self._close_stream()
