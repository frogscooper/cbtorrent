"""A bounded TCP seed server, also used to share verified partial downloads."""
import asyncio
import errno
import math
import os
import struct
from bisect import bisect_right
from collections import OrderedDict, deque
from hashlib import sha256
from pathlib import Path

from . import native
from .diagnostics import describe_error
from .metainfo import V2_BLOCK, merkle_levels, merkle_proof
from .metrics import Metrics
from .mse import accept_stream
from .filepaths import open_payload, reject_symlinks
from .holepunch import ERR_NOT_CONNECTED, ERR_NO_SELF, ERR_NO_SUPPORT, HolepunchSession
from .pex import contact
from .utp import UtpEndpoint
from .wire import (BLOCK_SIZE, HASH_FIELDS, PROTOCOL, Peer, hashes_message, message,
                   parse_hash_request, start_fast_server)
from .extensions import handshake as extension_handshake, reserved

UPLOAD_BATCH = 16  # queued requests answered per write on the unthrottled path
PIECE_CACHE_BYTES = 8 << 20  # pure-Python FileSource: recently served whole pieces
HASH_CACHE_BYTES = 64 << 20  # Merkle layers kept for BEP 52 hash requests
HASH_READ = 1 << 20  # payload bytes hashed per read when building those layers
# Ephemeral TCP and UDP binds can land on a Windows excluded port (WinError 10013).
_EPHEMERAL_BIND_ATTEMPTS = 16


def _retryable_ephemeral_bind(error):
    if isinstance(error, PermissionError):
        return True
    if getattr(error, "winerror", None) in (10013, 10048):
        return True
    return error.errno in (errno.EACCES, errno.EADDRINUSE, errno.EPERM, 10013, 10048)


class FileSource:
    def __init__(self, torrent, path):
        self.torrent = torrent
        self.path = Path(path)
        self.stream = None
        self.ends = tuple(f.offset + f.length for f in torrent.files)
        self.verified = set()
        self.native_store = None
        # Pure-Python reads load whole pieces once and keep the most recently
        # served ones (bounded), instead of one open/seek/read per 16 KiB block.
        self._pieces = OrderedDict()
        self._piece_bytes = 0
        self._hash_layers = OrderedDict()
        self._hash_bytes = 0
        try:
            if torrent.multi_file:
                reject_symlinks(self.path)
                if not self.path.is_dir():
                    raise ValueError("multi-file seed source must be a directory")
                for file in torrent.files:
                    if file.padding:
                        continue  # alignment gaps have no file on disk
                    with open_payload(self.path.joinpath(*file.path)) as stream:
                        if os.fstat(stream.fileno()).st_size != file.length:
                            raise ValueError("seed file size does not match torrent")
            else:
                self.stream = self.path.open("rb")
                if os.fstat(self.stream.fileno()).st_size != torrent.length:
                    raise ValueError("seed file size does not match torrent")
            if native.active() and not torrent.v2_only:
                self._verify_native()
                return
            for index, _expected in enumerate(torrent.hashes):
                data = self._read_at(index * torrent.piece_length, torrent.piece_size(index))
                if not torrent.matches_piece(index, data):
                    raise ValueError(f"seed file failed hash check at piece {index}")
                self.verified.add(index)
        except BaseException:
            self.close()
            raise

    def _verify_native(self):
        """Hash every piece on several threads; reads use the same checked opens."""
        torrent = self.torrent
        if torrent.multi_file:
            root = Path(os.path.abspath(self.path))
            rels = ["/".join(f.path) for f in torrent.files]
            lengths = [f.length for f in torrent.files]
        else:
            # A single-file seed may be reached through a link, as with open().
            resolved = self.path.resolve()
            root, rels, lengths = resolved.parent, [resolved.name], [torrent.length]
        store = native.NativeStore(root, rels, lengths, torrent.piece_length, torrent.hashes,
                                   writable=False, check_size=True)
        self.native_store = store
        try:
            verified, bad = store.rehash(stop_on_mismatch=True)
        except OSError as error:
            raise ValueError(f"seed file failed hash check: {error}") from error
        if bad is not None:
            raise ValueError(f"seed file failed hash check at piece {bad}")
        self.verified.update(verified)

    def read(self, index, offset, length):
        if index not in self.verified or offset < 0 or not 0 < length <= BLOCK_SIZE:
            raise ValueError("invalid or unavailable seed block")
        if offset + length > self.torrent.piece_size(index):
            raise ValueError("seed request crosses piece boundary")
        if self.native_store is not None:
            try:
                return self.native_store.read(index * self.torrent.piece_length + offset, length)
            except OSError as error:
                raise OSError("seed file changed during transfer") from error
        piece = self._piece(index)
        return piece[offset:offset + length]

    def _piece(self, index):
        cache = self._pieces
        data = cache.get(index)
        if data is not None:
            cache.move_to_end(index)
            return data
        size = self.torrent.piece_size(index)
        data = self._read_at(index * self.torrent.piece_length, size)
        if len(data) != size:
            raise OSError("seed file changed during transfer")
        cache[index] = data
        self._piece_bytes += size
        while self._piece_bytes > PIECE_CACHE_BYTES and len(cache) > 1:
            _, old = cache.popitem(last=False)
            self._piece_bytes -= len(old)
        return data

    def _read_at(self, start, length):
        if not self.torrent.multi_file:
            self.stream.seek(start)
            return self.stream.read(length)
        # Zero-length files have repeated ends. bisect_right skips them and
        # finds the first file containing this byte without scanning the list.
        index = bisect_right(self.ends, start)
        data = bytearray()
        while len(data) < length and index < len(self.torrent.files):
            file = self.torrent.files[index]
            take = min(length - len(data), file.offset + file.length - start)
            if take:
                if file.padding:
                    data.extend(bytes(take))
                    start += take
                    index += 1
                    continue
                with open_payload(self.path.joinpath(*file.path)) as stream:
                    if os.fstat(stream.fileno()).st_size != file.length:
                        raise OSError("seed file changed during transfer")
                    stream.seek(start - file.offset)
                    block = stream.read(take)
                    if len(block) != take:
                        raise OSError("seed file changed during transfer")
                    data.extend(block)
                start += take
            index += 1
        return bytes(data)

    def hash_levels(self, root):
        """BEP 52 Merkle layers of one file, built from verified payload on demand.

        The piece layer, when the metadata has one, is checked against the
        hashes derived from disk before the layers are cached. The cache is
        bounded by HASH_CACHE_BYTES and evicts least recently used files.
        """
        cached = self._hash_layers.get(root)
        if cached is not None:
            self._hash_layers.move_to_end(root)
            return cached
        entry = next((item for item in self.torrent.v2_files if item[0] == root), None)
        if entry is None:
            raise ValueError("unknown pieces root")
        _root, offset, length = entry
        leaves = []
        for pos in range(0, length, HASH_READ):
            take = min(HASH_READ, length - pos)
            data = self._read_at(offset + pos, take)
            if len(data) != take:
                raise OSError("seed file changed during transfer")
            leaves.extend(sha256(data[i:i + V2_BLOCK]).digest()
                          for i in range(0, len(data), V2_BLOCK))
        levels = merkle_levels(leaves)
        piece_layer = (self.torrent.piece_length // V2_BLOCK).bit_length() - 1
        expected = self.torrent.v2_layers.get(root)
        if expected is not None and piece_layer < len(levels):
            count = len(expected) // 32
            if b"".join(levels[piece_layer][:count]) != expected:
                raise ValueError("seed data does not match piece layers")
        size = sum(len(level) * 32 for level in levels)
        self._hash_layers[root] = levels
        self._hash_bytes += size
        while self._hash_bytes > HASH_CACHE_BYTES and len(self._hash_layers) > 1:
            _, old = self._hash_layers.popitem(last=False)
            self._hash_bytes -= sum(len(level) * 32 for level in old)
        return levels

    def hash_block(self, root, base, index, length, proof_layers):
        """(hashes, proof) for a BEP 52 hash request, or None to reject it.

        Only the leaf and piece layers are served, as BEP 52 requires; a
        request for any other layer, an unknown file, or a range outside the
        layer is rejected.
        """
        try:
            levels = self.hash_levels(root)
        except (OSError, ValueError):
            return None
        piece_layer = (self.torrent.piece_length // V2_BLOCK).bit_length() - 1
        if base not in (0, piece_layer) or base >= len(levels):
            return None
        if index + length > len(levels[base]):
            return None
        proof = merkle_proof(levels, base, index, length, proof_layers)
        if proof is None:
            return None
        return tuple(levels[base][index:index + length]), proof

    def close(self):
        self._pieces.clear()
        self._piece_bytes = 0
        self._hash_layers.clear()
        self._hash_bytes = 0
        if self.stream is not None:
            self.stream.close()
        store, self.native_store = self.native_store, None
        if store is not None:
            store.close()


class SeedServer:
    def __init__(self, torrent, source, *, metrics=None, peer_id=None, max_clients=32,
                 timeout=30.0, rate=0, latency=0.0, pex_factory=None, delay=0.0,
                 encryption="off", enable_utp=False, enable_tcp=True, ipv6=True,
                 holepunch=False, upload_limiter=None):
        """rate and latency serialize each block (a slow peer). delay is a pipelined
        network delay standing in for round-trip time: a reply is sent no earlier
        than delay after its request arrived, while rate still limits the link."""
        if max_clients < 1 or timeout <= 0 or rate < 0 or latency < 0 or delay < 0:
            raise ValueError("invalid seed server limits")
        if not all(math.isfinite(x) for x in (timeout, rate, latency, delay)):
            raise ValueError("seed limits must be finite")
        if encryption not in ("off", "auto", "require"):
            raise ValueError("encryption must be off, auto, or require")
        if not enable_tcp and not enable_utp:
            raise ValueError("at least one of enable_tcp or enable_utp must be True")
        self.torrent, self.source = torrent, source
        self.metrics = metrics or Metrics()
        self.peer_id = peer_id or b"-CB0002-" + os.urandom(12)
        self.max_clients, self.timeout = max_clients, timeout
        self.rate, self.latency, self.delay = rate, latency, delay
        self.encryption = encryption
        self.enable_utp = enable_utp
        self.enable_tcp = enable_tcp
        self.ipv6 = ipv6
        self.pex_factory = pex_factory if not torrent.private else None
        self.enable_holepunch = bool(holepunch) and not torrent.private
        self.upload_limiter = upload_limiter if (upload_limiter is not None and upload_limiter.enabled) else None
        self._holepunch_peers = {}
        self.server = None
        self.server6 = None  # the IPv6 half of a wildcard (dual-stack) listener
        self.utp = None
        self.tasks = set()
        self.peers = set()
        self.errors = []

    async def _listen(self, host, port):
        if native.active():
            return await native.start_server(self._accept, host, port)
        return await start_fast_server(self._accept, host, port)

    async def start(self, host="127.0.0.1", port=0):
        """Listen on host:port. A wildcard host ("0.0.0.0", "::" or "") listens
        on IPv4 and, when the host has IPv6, on IPv6 at the same port."""
        attempts = _EPHEMERAL_BIND_ATTEMPTS if port == 0 else 1
        last_error = None
        for attempt in range(attempts):
            try:
                return await self._start_listeners(host, port)
            except OSError as error:
                last_error = error
                await self.close()
                if (port != 0 or attempt + 1 == attempts
                        or not _retryable_ephemeral_bind(error)):
                    raise
        raise last_error

    async def _start_listeners(self, host, port):
        wildcard = host in ("", "0.0.0.0", "::")
        if wildcard and not self.ipv6:
            host = "0.0.0.0"
        actual_port = port
        utp_host = ("::" if self.ipv6 else "0.0.0.0") if wildcard else host
        # Port 0: let UDP pick first. Windows can assign TCP an ephemeral port
        # that UDP then rejects with WinError 10013 (excluded port range).
        if port == 0 and self.enable_tcp and self.enable_utp:
            self.utp = UtpEndpoint(on_accept=self._accept, max_connections=self.max_clients)
            try:
                actual_port = await self.utp.start(utp_host, 0)
            except BaseException:
                await self.close()
                raise
            try:
                await self._listen_tcp(host, wildcard, actual_port)
            except BaseException:
                await self.close()
                raise
            return actual_port
        if self.enable_tcp:
            actual_port = await self._listen_tcp(host, wildcard, port)
        if self.enable_utp:
            self.utp = UtpEndpoint(on_accept=self._accept, max_connections=self.max_clients)
            try:
                utp_port = await self.utp.start(utp_host, actual_port if self.enable_tcp else port)
            except BaseException:
                await self.close()
                raise
            if not self.enable_tcp:
                actual_port = utp_port
        return actual_port

    async def _listen_tcp(self, host, wildcard, port):
        self.server = await self._listen("0.0.0.0" if wildcard else host, port)
        actual_port = self.server.sockets[0].getsockname()[1]
        if wildcard and self.ipv6:
            try:
                self.server6 = await self._listen("::", actual_port)
            except OSError:
                self.server6 = None  # no IPv6 here, or the port is taken on IPv6
        return actual_port

    def _make_holepunch(self, writer):
        if not self.enable_holepunch:
            return None
        info = writer.get_extra_info("peername")
        if not info or len(info) < 2:
            return None
        remote = contact(info[0], info[1])
        if remote is None:
            return None

        def on_rendezvous(requester, target):
            if requester is None:
                return None
            req_peer = self._holepunch_peers.get(requester)
            if requester == target:
                return req_peer.holepunch.make_error(target, ERR_NO_SELF) if (req_peer and req_peer.holepunch) else None
            target_peer = self._holepunch_peers.get(target)
            if target_peer is None or not target_peer.handshaken or target_peer.writer.is_closing():
                return req_peer.holepunch.make_error(target, ERR_NOT_CONNECTED) if (req_peer and req_peer.holepunch) else None
            if target_peer.holepunch is None or not target_peer.holepunch.remote_id:
                return req_peer.holepunch.make_error(target, ERR_NO_SUPPORT) if (req_peer and req_peer.holepunch) else None
            msg_to_target = target_peer.holepunch.make_connect(requester)
            if msg_to_target is not None:
                try:
                    target_peer.send_nowait(msg_to_target)
                except OSError:
                    pass
            return req_peer.holepunch.make_connect(target) if (req_peer and req_peer.holepunch) else None

        return HolepunchSession(remote, on_rendezvous=on_rendezvous)

    def _accept(self, reader, writer):
        if len(self.tasks) >= self.max_clients:
            writer.close()
            return
        task = asyncio.create_task(self._serve(reader, writer))
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)

    async def _serve(self, reader, writer):
        peer = None
        queue = deque()
        queued = set()  # membership for `queue`: O(1) duplicate and cancel checks
        wake = asyncio.Event()
        interested = False
        uploader = None
        encrypted = False
        try:
            if self.encryption != "off":
                reader, writer, encrypted, m_sent, m_recv = await accept_stream(
                    reader, writer, self.torrent.info_hash,
                    encryption=self.encryption, timeout=self.timeout,
                )
                self.metrics.wire_sent_bytes += m_sent
                self.metrics.wire_received_bytes += m_recv
            hp = self._make_holepunch(writer)
            peer = Peer(reader, writer, self.torrent, self.metrics, self.timeout,
                        pex=self.pex_factory(writer) if self.pex_factory else None,
                        holepunch=hp)
            reply = await peer.read(68)
            if reply[:20] != PROTOCOL or reply[28:48] != self.torrent.info_hash or reply[48:] == self.peer_id:
                raise ValueError("invalid incoming handshake")
            peer.fast_ext = bool(reply[27] & 0x04)
            peer.v2_ext = bool(reply[27] & 0x10)
            await peer.send(PROTOCOL + reserved(self.torrent.meta_version == 2)
                            + self.torrent.info_hash + self.peer_id)
            peer.handshaken = True
            self.metrics.incoming_peers += 1
            if reply[25] & 0x10:
                await peer.send(extension_handshake(
                    peer.extensions.info,
                    pex=peer.pex is not None,
                    holepunch=peer.holepunch is not None,
                ))
            if peer.fast_ext and len(self.source.verified) == len(self.torrent.hashes):
                await peer.send(message(14))  # BEP 6 HAVE_ALL
            elif peer.fast_ext and not self.source.verified:
                await peer.send(message(15))  # BEP 6 HAVE_NONE
            else:
                bitfield = bytearray((len(self.torrent.hashes) + 7) // 8)
                for index in self.source.verified:
                    bitfield[index // 8] |= 128 >> (index % 8)
                await peer.send(message(5, bitfield))
            self.peers.add(peer)
            if peer.holepunch is not None and peer.holepunch.remote is not None:
                self._holepunch_peers[peer.holepunch.remote] = peer
            throttled = bool(self.delay or self.latency or self.rate or self.upload_limiter is not None)
            if not throttled and not encrypted:
                # The connection's data callback answers REQUEST bursts itself
                # while the peer is interested (Peer._serve_step). Unthrottled
                # plaintext only: on MSE/PE connections it measured ~10% slower
                # than the batched queue below (README, upload serving).
                peer.enable_serving(self.source)

            arrived = {}
            link_free = [0.0]

            async def upload():
                loop = asyncio.get_running_loop()
                while True:
                    await wake.wait()
                    while queue:
                        request = queue[0]
                        index, offset, length = request
                        if self.delay:
                            start = max(arrived.get(request, loop.time()) + self.delay, link_free[0])
                            link_free[0] = start + (length / self.rate if self.rate else 0)
                            await asyncio.sleep(max(0.0, link_free[0] - loop.time()))
                        elif self.latency or self.rate:
                            await asyncio.sleep(self.latency + (length / self.rate if self.rate else 0))
                        elif self.upload_limiter is not None:
                            await self.upload_limiter.acquire(length)
                            arrived.pop(request, None)
                            if not interested or not queue or queue[0] != request:
                                continue
                            queued.discard(queue.popleft())
                            sent = await peer.send_block(self.source, index, offset, length)
                            self.metrics.uploaded_bytes += sent
                            continue
                        else:
                            # Unthrottled: answer a run of queued requests with one write.
                            batch = []
                            while queue and len(batch) < UPLOAD_BATCH:
                                batch.append(queue.popleft())
                            queued.difference_update(batch)
                            # Await first: `x += await ...` would lose other
                            # connections' updates made while this one waited.
                            sent = await peer.send_blocks(self.source, batch)
                            self.metrics.uploaded_bytes += sent
                            continue
                        arrived.pop(request, None)
                        # A cancel or not-interested can remove the queued request while asleep.
                        if not interested or not queue or queue[0] != request:
                            continue
                        queued.discard(queue.popleft())
                        if self.upload_limiter is not None:
                            await self.upload_limiter.acquire(length)
                        sent = await peer.send_block(self.source, index, offset, length)
                        self.metrics.uploaded_bytes += sent
                    wake.clear()

            async def receive():
                nonlocal interested
                while True:
                    kind, payload = await peer.receive()
                    if kind == 2:
                        interested = True
                        peer.am_choking = False  # this server never chokes an interested peer
                        await peer.send(message(1))
                        peer._sync_serve_auto()
                    elif kind == 3:
                        interested = False
                        if peer.fast_ext:
                            for req in tuple(queue):
                                await peer.send(message(16, struct.pack("!III", *req)))
                        queue.clear()
                        queued.clear()
                        arrived.clear()
                    elif kind in (6, 8):
                        if len(payload) != 12:
                            raise ValueError("malformed request/cancel")
                        request = struct.unpack("!III", payload)
                        index, offset, length = request
                        if not 0 < length <= BLOCK_SIZE or offset + length > self.torrent.piece_size(index):
                            raise ValueError("invalid block request bounds")
                        if kind == 8:
                            arrived.pop(request, None)
                            if request in queued:
                                queue.remove(request)
                                queued.discard(request)
                                if peer.fast_ext:
                                    await peer.send(message(16, payload))
                        elif interested and index in self.source.verified:
                            if len(queue) >= 256:
                                raise ValueError("peer exceeded request queue limit")
                            if request not in queued:
                                queue.append(request)
                                queued.add(request)
                                if self.delay:
                                    arrived[request] = asyncio.get_running_loop().time()
                                wake.set()
                        elif peer.fast_ext:
                            await peer.send(message(16, payload))
                    elif kind == 21:
                        # Answered in order on this connection, so at most one
                        # hash request per peer is ever in flight.
                        if len(payload) != HASH_FIELDS.size:
                            raise ValueError("malformed hash request")
                        try:
                            fields = parse_hash_request(payload)
                            result = self.source.hash_block(*fields)
                        except ValueError:
                            result = None
                        if result is None:
                            await peer.send(message(23, payload))
                        else:
                            hashes, proof = result
                            await peer.send(message(22, hashes_message(*fields, hashes, proof)))
                    elif kind in (22, 23):
                        raise ValueError("unexpected hash response")
                    elif kind == 7:
                        raise ValueError("unsolicited upload to seed")

            uploader = asyncio.create_task(upload())
            receiver = asyncio.create_task(receive())
            try:
                done, pending = await asyncio.wait((uploader, receiver), return_when=asyncio.FIRST_COMPLETED)
                for task in done:
                    task.result()
            finally:
                for task in (uploader, receiver):
                    task.cancel()
                await asyncio.gather(uploader, receiver, return_exceptions=True)
        except (OSError, ValueError, asyncio.TimeoutError, asyncio.IncompleteReadError) as error:
            if len(self.errors) < 20:
                self.errors.append(describe_error(error))
        finally:
            if peer is not None:
                self.peers.discard(peer)
                if peer.holepunch is not None and peer.holepunch.remote is not None:
                    if self._holepunch_peers.get(peer.holepunch.remote) is peer:
                        self._holepunch_peers.pop(peer.holepunch.remote, None)
                await peer.close()
            else:
                writer.close()
                try:
                    await writer.wait_closed()
                except OSError:
                    pass

    async def have(self, index):
        """HAVE to every incoming peer; failed writes are returned, not raised."""
        frame = message(4, struct.pack("!I", index))
        results, waits = [], {}
        for peer in tuple(self.peers):
            try:
                if peer.send_nowait(frame):
                    waits[len(results)] = peer.drain()
                results.append(None)
            except Exception as error:
                results.append(error)
        if waits:
            for slot, outcome in zip(waits, await asyncio.gather(*waits.values(), return_exceptions=True)):
                results[slot] = outcome
        return results

    async def close(self):
        for name in ("server", "server6"):
            server = getattr(self, name)
            if server is not None:
                server.close()
                await server.wait_closed()
                setattr(self, name, None)
        if self.utp is not None:
            await self.utp.close()
            self.utp = None
        tasks = tuple(self.tasks)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
