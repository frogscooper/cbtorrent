"""Scripted loopback peers for BEP 9 metadata tests and the magnet benchmark.

They implement only enough of the wire protocol to exercise a metadata
fetcher: no payload is ever served (the bitfield is empty).
"""
import asyncio
import os
import struct

from cbtorrent.bencode import decode, encode
from cbtorrent.extensions import BLOCK, RESERVED, extended
from cbtorrent.wire import PROTOCOL, message

MODES = ("honest", "silent", "no-bep9", "mute", "reject", "lie", "wrong-size", "huge-size", "drop")
REMOTE_ID = 3  # this fake peer's incoming ut_metadata ID


class FakeMetadataPeer:
    """mode:
    honest      serve every requested block, after `delay` seconds each
    silent      accept TCP, never send a handshake
    no-bep9     handshake without the extension bit, then idle
    mute        negotiate ut_metadata, never answer a request
    reject      answer every request with msg_type 2 (reject)
    lie         serve well-formed blocks with one flipped byte
    wrong-size  advertise and serve a padded (wrong) info dictionary
    huge-size   advertise a metadata_size above the 8 MiB limit
    drop        close the connection on the first request
    """

    def __init__(self, info, info_hash, mode="honest", *, delay=0.0, num_pieces=1):
        if mode not in MODES:
            raise ValueError(mode)
        self.info = info + b"x" if mode == "wrong-size" else info
        self.info_hash, self.mode, self.delay = info_hash, mode, delay
        self.num_pieces = num_pieces
        self.requests = []  # pieces requested from this peer, in order
        self.connections = 0
        self.open = 0
        self.server = None
        self.tasks = set()

    async def start(self):
        self.server = await asyncio.start_server(self._accept, "127.0.0.1", 0)
        return self.server.sockets[0].getsockname()[1]

    @property
    def address(self):
        return ("127.0.0.1", self.server.sockets[0].getsockname()[1])

    def _accept(self, reader, writer):
        task = asyncio.create_task(self._serve(reader, writer))
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)

    async def _serve(self, reader, writer):
        self.connections += 1
        self.open += 1
        try:
            await reader.readexactly(68)
            if self.mode == "silent":
                await reader.read()  # until the client gives up
                return
            reserved = bytes(8) if self.mode == "no-bep9" else RESERVED
            writer.write(PROTOCOL + reserved + self.info_hash + b"-FK0001-" + os.urandom(12))
            writer.write(message(5, bytes((self.num_pieces + 7) // 8)))
            if self.mode == "no-bep9":
                await writer.drain()
                await reader.read()
                return
            size = 8 * 1024 * 1024 + 1 if self.mode == "huge-size" else len(self.info)
            writer.write(extended(0, encode({b"m": {b"ut_metadata": REMOTE_ID}, b"metadata_size": size})))
            await writer.drain()
            remote_id = None
            while True:
                length = struct.unpack("!I", await reader.readexactly(4))[0]
                if not length:
                    continue
                body = await reader.readexactly(length)
                if body[0] != 20 or len(body) < 2:
                    continue
                if body[1] == 0:
                    remote_id = decode(body[2:])[b"m"][b"ut_metadata"]
                    continue
                if body[1] != REMOTE_ID:
                    continue
                piece = decode(body[2:])[b"piece"]
                self.requests.append(piece)
                if self.mode == "mute":
                    continue
                if self.mode == "drop":
                    return
                if self.delay:
                    await asyncio.sleep(self.delay)
                if self.mode == "reject":
                    writer.write(extended(remote_id, encode({b"msg_type": 2, b"piece": piece})))
                else:
                    block = self.info[piece * BLOCK:(piece + 1) * BLOCK]
                    if self.mode == "lie":
                        block = bytes([block[0] ^ 0xFF]) + block[1:]
                    writer.write(extended(remote_id, encode({b"msg_type": 1, b"piece": piece,
                                                             b"total_size": len(self.info)}) + block))
                await writer.drain()
        except (OSError, asyncio.IncompleteReadError, ValueError, KeyError, TypeError):
            pass
        finally:
            self.open -= 1
            writer.close()
            try:
                await writer.wait_closed()
            except OSError:
                pass

    async def close(self):
        if self.server is not None:
            self.server.close()
        for task in tuple(self.tasks):
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)
        if self.server is not None:
            await self.server.wait_closed()
            self.server = None


def make_large_info_source(root, *, files=320, file_size=2048, name_length=120):
    """A directory whose info dictionary spans several 16 KiB metadata blocks
    (long file names) while its payload stays small."""
    source = root / "many"
    source.mkdir()
    for i in range(files):
        stem = f"{i:04d}-" + "n" * (name_length - 5)
        (source / f"{stem}.bin").write_bytes(bytes((i * 7 + j) % 256 for j in range(file_size)))
    return source
