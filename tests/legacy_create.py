"""Frozen copy of metainfo.create before the threaded hashing change.

Tests and benchmarks/run_create_throughput.py compare the new implementation
against it byte for byte. Do not optimize or edit it.
"""
from hashlib import sha1
from pathlib import Path
import os

from cbtorrent.bencode import encode
from cbtorrent.filepaths import component, open_payload, reject_symlinks
from cbtorrent.metainfo import MAX_FILES, Torrent, manifest


def legacy_create(source: Path, destination: Path, *, piece_length=256 * 1024, trackers=(), nodes=(), webseeds=()):
    """Create v1 metainfo for a file or directory using a bounded piece buffer."""
    if not 1 <= piece_length <= 16 * 1024 * 1024:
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
            for name in dirs + names:
                candidate = Path(directory) / name
                reject_symlinks(candidate)
                component(name.encode("utf-8"))
            for name in names:
                candidate = Path(directory) / name
                with open_payload(candidate) as stream:
                    length = os.fstat(stream.fileno()).st_size
                entries.append({b"length": length,
                                b"path": [p.encode("utf-8") for p in candidate.relative_to(source).parts]})
                if len(entries) > MAX_FILES:
                    raise ValueError("source has too many files")
        entries.sort(key=lambda e: e[b"path"])
        files, length = manifest(entries)
        inputs = [(source.joinpath(*f.path), f.length) for f in files]
        layout = {b"files": entries}
    else:
        with open_payload(source) as stream:
            length = os.fstat(stream.fileno()).st_size
        inputs = [(source, length)]
        layout = {b"length": length}
    hashes, block = [], bytearray()
    if (length + piece_length - 1) // piece_length > (16 * 1024 * 1024) // 20:
        raise ValueError("piece hashes exceed metainfo size limit")
    for path, size in inputs:
        with open_payload(path) as stream:
            remaining = size
            while remaining:
                data = stream.read(min(remaining, piece_length - len(block)))
                if not data:
                    raise ValueError("source changed while creating torrent")
                block.extend(data)
                remaining -= len(data)
                if len(block) == piece_length:
                    hashes.append(sha1(block).digest())
                    block.clear()
            if stream.read(1):
                raise ValueError("source changed while creating torrent")
    if block:
        hashes.append(sha1(block).digest())
    info = {b"name": source.name.encode("utf-8"), **layout,
            b"piece length": piece_length, b"pieces": b"".join(hashes)}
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
