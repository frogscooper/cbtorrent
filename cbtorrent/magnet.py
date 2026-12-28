"""v1/v2 magnet parsing, bounded metadata discovery, and the normal download handoff."""
import asyncio
import base64
import math
import os
import statistics
import struct
from collections import deque
from dataclasses import dataclass, replace
from hashlib import sha1, sha256
from time import perf_counter
from urllib.parse import parse_qsl, urlsplit

from .bencode import decode, encode
from .client import DialPacer, DownloadError, download
from .dht import DEFAULT_BOOTSTRAP, DhtNode
from .diagnostics import describe_error, install_reset_filter
from .extensions import (BLOCK, MAX_EXTENDED, METADATA_ID, extended,
                         handshake, metadata_message, negotiate_handshake, reserved)
from .metainfo import Torrent, V2_BLOCK, merkle_levels
from .metadata_cache import verified_metadata
from .metrics import Metrics
from .tracker import announce
from .wire import (MAX_HASH_LENGTH, MAX_PROOF_LAYERS, PROTOCOL, Peer, hash_request,
                   message, open_fast_connection, parse_hash_request, parse_hashes)


def endpoint(value):
    try:
        host, port = value.rsplit(":", 1)
        host = host.removeprefix("[").removesuffix("]")
        port = int(port)
        if not 1 <= len(host) <= 253 or not 1 <= port <= 65535 or any(c.isspace() for c in host):
            raise ValueError
        return host, port
    except (ValueError, TypeError):
        raise ValueError("magnet peer must be HOST:PORT or [IPv6]:PORT") from None


@dataclass(frozen=True)
class Magnet:
    uri: str
    info_hash: bytes
    name: str
    trackers: tuple[str, ...] = ()
    peers: tuple[tuple[str, int], ...] = ()
    # Full SHA-256 info hash from xt=urn:btmh (BEP 52); empty for v1-only magnets.
    v2_info_hash: bytes = b""
    # Pending metadata has no trusted layout. These are display placeholders.
    length: int = 0
    files: tuple = ()
    multi_file: bool = False

    @classmethod
    def parse(cls, uri):
        if not isinstance(uri, str) or len(uri) > 16384 or len(uri.encode("utf-8")) > 16384:
            raise ValueError("magnet URI exceeds 16 KiB")
        parsed = urlsplit(uri)
        if parsed.scheme.lower() != "magnet" or parsed.netloc or parsed.path or parsed.fragment:
            raise ValueError("invalid magnet URI")
        pairs = parse_qsl(parsed.query, max_num_fields=128, errors="strict")
        v1_hashes, v2_hashes, trackers, peers, name = set(), set(), [], [], None
        for key, value in pairs:
            if key == "xt" and value.lower().startswith("urn:btih:"):
                raw = value[9:]
                try:
                    if len(raw) == 40:
                        digest = bytes.fromhex(raw)
                    elif len(raw) == 32:
                        digest = base64.b32decode(raw.upper())
                    else:
                        digest = b""
                except ValueError:
                    raise ValueError("invalid v1 magnet info hash") from None
                if len(digest) != 20:
                    raise ValueError("invalid v1 magnet info hash")
                v1_hashes.add(digest)
            elif key == "xt" and value.lower().startswith("urn:btmh:"):
                raw = value[9:]
                # Multihash: 0x12 (sha2-256), 0x20 (32-byte digest), then the hash.
                if len(raw) != 68 or raw[:4].lower() != "1220":
                    raise ValueError("invalid v2 magnet info hash")
                try:
                    v2_hashes.add(bytes.fromhex(raw[4:]))
                except ValueError:
                    raise ValueError("invalid v2 magnet info hash") from None
            elif key == "dn" and name is None:
                name = "".join(c for c in value[:256] if c.isprintable())
            elif key == "tr":
                url = urlsplit(value)
                if (url.scheme not in ("http", "https", "udp") or not url.hostname
                        or url.username or url.fragment or len(value) > 2048
                        or any(ord(c) < 32 for c in value)):
                    raise ValueError("invalid magnet tracker URL")
                trackers.append(value)
            elif key == "x.pe":
                peers.append(endpoint(value))
        if len(v1_hashes) > 1 or len(v2_hashes) > 1 or not (v1_hashes or v2_hashes):
            raise ValueError("magnet requires one unambiguous info hash")
        if len(trackers) > 8 or len(peers) > 50:
            raise ValueError("magnet allows at most 8 trackers and 50 explicit peers")
        v2 = v2_hashes.pop() if v2_hashes else b""
        # A v1 hash identifies the swarm for hybrid torrents; a v2-only magnet
        # uses the truncated SHA-256 for the handshake and tracker.
        digest = v1_hashes.pop() if v1_hashes else v2[:20]
        return cls(uri, digest, name or digest.hex(), tuple(dict.fromkeys(trackers)),
                   tuple(dict.fromkeys(peers)), v2_info_hash=v2)


def load_source(source):
    from pathlib import Path
    if isinstance(source, str) and source.lower().startswith("magnet:"):
        return Magnet.parse(source)
    return Torrent.load(Path(source))


MAX_METADATA_PEERS = 8  # default concurrent metadata connections (router-safe)
MAX_METADATA_CONCURRENCY = 16  # hard upper bound for caller-requested concurrency
METADATA_SLOTS = 6      # max outstanding BEP 9 requests per peer on large metadata
STALL_SECONDS = 0.5     # a block outstanding this long may also go to any idle peer
MAX_COPIES = 3          # live requests for one block across peers
TICK_SECONDS = 0.1      # request-timeout and stall checks
MAX_EARLY_FRAMES = 64   # bounded non-extended frames captured for warm handoff


@dataclass
class WarmPeer:
    """An open, handshaken metadata connection ready to hand off to payload download."""
    reader: object
    writer: object
    fast_ext: bool
    remote_ext: bool
    remote_id: int | None
    remote_reqq: int | None
    early_frames: tuple

    async def close(self):
        try:
            self.writer.close()
            await self.writer.wait_closed()
        except OSError:
            pass


class MetadataViolation(ValueError):
    """A peer broke the BEP 9 exchange it agreed to; it is banned for metadata."""


class MetadataConnection:
    """What one peer has shown during metadata exchange; used for hand-off ranking."""

    def __init__(self, address):
        self.address = address
        self.started = perf_counter()
        self.peer = None
        self.remote_id = None
        self.remote_reqq = None
        self.fast_ext = False
        self.early_frames = []
        self.size = None
        self.pending = {}  # piece -> (round, sent_at)
        self.handshake_seconds = None  # BitTorrent handshake reply time
        self.latencies = []  # metadata request -> reply seconds
        self.useful_blocks = 0
        self.ready = False
        self.closed = False
        self.task = None
        self.dropped = None  # why the assembler cancelled this peer's task

    def drop(self, reason):
        if self.task is not None and self.task is not asyncio.current_task() and not self.task.done():
            self.dropped = self.dropped or reason
            self.task.cancel()

    def rank(self):
        """Peers that have answered a request first, then by speed."""
        return (not self.latencies, self.speed())

    def speed(self):
        if self.latencies:
            return statistics.median(self.latencies)
        return self.handshake_seconds if self.handshake_seconds is not None else math.inf

    def oldest_pending(self, now):
        return max((now - sent for _, sent in self.pending.values()), default=0.0)


class MetadataAssembler:
    """One untrusted block table for an info hash, filled by many peers at once.

    Blocks are split across ready peers, re-requested on reject, close, or
    stall, and never trusted before the complete info dictionary's SHA-1
    matches. A failed hash bans a sole contributor; when several peers
    contributed, all become suspects and the next round uses unsuspected peers,
    or one suspect alone, so a liar is isolated within a bounded number of rounds.
    Digests of blocks from failed rounds are kept, and once the info dictionary
    verifies, every peer that sent a differing block is banned too.
    """

    def __init__(self, magnet, metrics, found, *, request_timeout):
        self.magnet, self.metrics, self.found = magnet, metrics, found
        self.request_timeout = request_timeout
        self.conns = {}  # address -> MetadataConnection (ready for requests)
        self.banned, self.suspects = set(), set()
        self.round, self.size, self.count, self.solo = 0, None, 0, None
        self.blocks = {}  # piece -> (bytes, sender address)
        self.requests = {}  # piece -> {address: sent_at}, current round only
        self.duplicate_blocks = 0
        self.rejects = 0
        self.hash_failures = 0
        self.contributors = ()
        self.failed = []  # (size, piece, sha1 of block, sender) from failed rounds
        self.wake = asyncio.Event()  # a peer left: its blocks may go elsewhere now

    def eligible(self, conn):
        return (conn.ready and not conn.closed and conn.address not in self.banned
                and conn.size == self.size
                and (conn.address == self.solo if self.solo is not None
                     else conn.address not in self.suspects))

    def _reset(self):
        self.round += 1
        self.size, self.count, self.solo = None, 0, None
        self.blocks.clear()
        self.requests.clear()

    def _choose_round(self):
        live = [c for c in self.conns.values()
                if c.ready and not c.closed and c.address not in self.banned]
        if self.size is not None and not any(self.eligible(c) for c in live) and live:
            self._reset()  # Everyone able to finish this round is gone.
        if self.size is not None or not live:
            return
        clean = [c for c in live if c.address not in self.suspects]
        pool = clean or live
        # The most common advertised size; ties go to the earliest peer.
        sizes = {}
        for conn in pool:
            sizes[conn.size] = sizes.get(conn.size, 0) + 1
        self.size = max(sizes, key=sizes.get)
        self.count = (self.size + BLOCK - 1) // BLOCK
        if not clean:
            self.solo = min((c for c in pool if c.size == self.size), key=MetadataConnection.speed).address

    def register(self, conn):
        conn.ready = True
        self.conns[conn.address] = conn

    def schedule(self):
        """Assign free request slots; returns [(conn, piece)] to send."""
        if self.found.done():
            return []
        self._choose_round()
        if self.size is None:
            return []
        now = perf_counter()
        missing = [p for p in range(self.count) if p not in self.blocks]
        sends = []
        # Adaptive per-peer pipeline: keep 2 on small metadata so blocks split
        # across peers, and scale up to METADATA_SLOTS on larger multi-file info dicts.
        slot_limit = max(2, min(METADATA_SLOTS, self.count // 4)) if self.count >= 12 else 2
        for conn in sorted((c for c in self.conns.values() if self.eligible(c)),
                           key=MetadataConnection.rank):
            if conn.oldest_pending(now) >= self.request_timeout:
                continue  # Stalled: no new work until it answers.
            while len(conn.pending) < slot_limit:
                # A request still pending from an earlier round is never reissued:
                # its reply would otherwise look like an unsolicited duplicate.
                piece = next((p for p in missing if not self.requests.get(p) and p not in conn.pending), None)
                if piece is None:
                    piece = next((p for p in missing if self._duplicable(conn, p, now)), None)
                if piece is None:
                    break
                self.requests.setdefault(piece, {})[conn.address] = now
                conn.pending[piece] = (self.round, now)
                sends.append((conn, piece))
        return sends

    def _duplicable(self, conn, piece, now):
        """May an idle `conn` also request a block another peer already has?

        Bounded to MAX_COPIES live requests. A block held only by peers that
        have never answered is raced once at once; otherwise a copy goes out
        when every holder has kept it longer than STALL_SECONDS, or longer than
        four times this peer's own reply time if it has proven faster.
        """
        if piece in conn.pending:
            return False
        live = {a: t for a, t in self.requests.get(piece, {}).items() if now - t < self.request_timeout}
        if len(live) >= MAX_COPIES:
            return False
        holders = [self.conns.get(a) for a in live]
        if len(live) < 2 and not any(h is not None and h.latencies for h in holders):
            return True
        threshold = min(STALL_SECONDS, max(0.05, 4 * conn.speed())) if conn.latencies else STALL_SECONDS
        return all(now - t >= threshold for t in live.values())

    def take_pending(self, conn, piece):
        entry = conn.pending.pop(piece, None)
        if entry is None:
            raise MetadataViolation("unsolicited or duplicate metadata piece")
        if entry[0] == self.round:
            self.requests.get(piece, {}).pop(conn.address, None)
        return entry

    def reject(self, conn, piece):
        self.take_pending(conn, piece)
        self.rejects += 1

    def block(self, conn, piece, total_size, data):
        round_, sent = self.take_pending(conn, piece)
        conn.latencies.append(perf_counter() - sent)
        if total_size != conn.size or len(data) != min(BLOCK, conn.size - piece * BLOCK):
            raise MetadataViolation("incorrect metadata block size")
        if (self.found.done() or round_ != self.round or piece in self.blocks
                or not self.eligible(conn)):
            self.duplicate_blocks += 1
            return
        conn.useful_blocks += 1
        self.blocks[piece] = (data, conn.address)
        self.requests.pop(piece, None)
        if len(self.blocks) == self.count:
            self._verify()

    def _verify(self):
        raw = b"".join(self.blocks[p][0] for p in range(self.count))
        contributors = {sender for _, sender in self.blocks.values()}
        digest = self.magnet.v2_info_hash or self.magnet.info_hash
        actual = sha256(raw).digest() if len(digest) == 32 else sha1(raw).digest()
        if actual != digest:
            self.hash_failures += 1
            self.metrics.hash_failures += 1
            if len(contributors) == 1:
                self.ban(contributors.pop())
            else:
                self.suspects |= contributors
                if len(self.failed) < 4096:  # bounded: 44 bytes of digest per block
                    self.failed.extend((self.size, piece, sha1(data).digest(), sender)
                                       for piece, (data, sender) in self.blocks.items())
            self._reset()
            return
        self.contributors = tuple(contributors)
        for size, piece, block_digest, sender in self.failed:
            if size != len(raw) or block_digest != sha1(raw[piece * BLOCK:(piece + 1) * BLOCK]).digest():
                self.ban(sender)  # Proven: it sent bytes that differ from the verified dictionary.
        try:
            torrent = verified_metadata(raw, digest, strict_layers=False)
            if torrent.private:
                raise ValueError("private magnets are unsupported; use the original .torrent file")
        except ValueError as error:
            # Hash-correct metadata is the same from every peer: stop, do not retry.
            self.found.set_exception(error)
            return
        self.found.set_result(replace(torrent, trackers=self.magnet.trackers))

    def ban(self, address):
        if address in self.banned:
            return
        self.banned.add(address)
        self.suspects.discard(address)
        if self.solo == address or any(sender == address for _, sender in self.blocks.values()):
            self._reset()
        conn = self.conns.get(address)
        if conn is not None:
            conn.drop("metadata peer banned")

    def closed(self, conn):
        conn.closed = True
        if self.conns.get(conn.address) is conn:
            del self.conns[conn.address]
        for piece, (round_, _) in conn.pending.items():
            if round_ == self.round:
                self.requests.get(piece, {}).pop(conn.address, None)
        conn.pending.clear()
        self.wake.set()

    def expire(self, peer_timeout):
        """Close peers whose oldest request outlived the per-peer deadline."""
        now = perf_counter()
        for conn in tuple(self.conns.values()):
            if conn.oldest_pending(now) >= peer_timeout:
                conn.drop("metadata request timed out")

    async def flush(self):
        own_error = None
        for conn, piece in self.schedule():
            try:
                await conn.peer.send(extended(conn.remote_id, encode({b"msg_type": 0, b"piece": piece})))
            except (OSError, asyncio.TimeoutError) as error:
                if conn.task is asyncio.current_task():
                    own_error = error
                else:
                    conn.drop(describe_error(error))
        if own_error is not None:
            raise own_error


async def metadata_peer(assembler, conn, *, timeout, warm_peers: dict | None = None):
    """Exchange BEP 9 metadata with one peer until it closes or the swarm is done.

    The peer only stores untrusted blocks in the shared assembler; `timeout`
    bounds the dial, every read, and (through `expire`) each outstanding request.
    When `warm_peers` is provided, connections that finish cleanly at a frame
    boundary on verified metadata are preserved for zero-RTT payload handoff.
    """
    magnet, metrics = assembler.magnet, assembler.metrics
    async with asyncio.timeout(timeout):
        reader, writer = await open_fast_connection(*conn.address)
    metrics.connections += 1
    peer = Peer(reader, writer, magnet, metrics, timeout)
    conn.peer = peer
    handed_off = False
    try:
        peer_id = b"-CB0002-" + os.urandom(12)
        await peer.send(PROTOCOL + reserved(bool(magnet.v2_info_hash)) + magnet.info_hash + peer_id)
        reply = await peer.read(68)
        if reply[:20] != PROTOCOL or reply[28:48] != magnet.info_hash or reply[48:] == peer_id:
            raise ValueError("invalid handshake for this magnet")
        conn.handshake_seconds = perf_counter() - conn.started
        if not reply[25] & 0x10:
            raise ValueError("peer does not support metadata for this magnet")
        fast_ext = bool(reply[27] & 0x04)
        conn.fast_ext = fast_ext
        await peer.send(handshake())
        # Bounds chatter as well as bytes. Deadlines also cover trickles.
        for _ in range(4096):
            if assembler.found.done():
                break
            length = struct.unpack("!I", await peer.read(4))[0]
            # A bitfield can precede metadata; enough room for the maximum v1 layout.
            if length > 128 * 1024:
                raise ValueError("oversized metadata peer frame")
            if not length:
                continue
            kind = (await peer.read(1))[0]
            if kind == 20 and length > MAX_EXTENDED + 1:
                raise ValueError("oversized extended message")
            payload = await peer.read(length - 1)
            if kind != 20:
                if ((kind in (0, 1, 2, 3) and not payload)
                        or (kind == 4 and len(payload) == 4) or kind == 5
                        or (fast_ext and ((kind in (14, 15) and not payload)
                                          or (kind in (13, 17) and len(payload) == 4)))):
                    if len(conn.early_frames) < MAX_EARLY_FRAMES:
                        conn.early_frames.append((kind, payload))
                    continue
                raise ValueError("unexpected message during metadata exchange")
            if not payload:
                raise ValueError("empty extended message")
            identifier, body = payload[0], payload[1:]
            if identifier == 0:
                new_id, new_size, new_reqq = negotiate_handshake(body)
                if new_id == 0 or (new_id is None and conn.remote_id is None):
                    raise ValueError("peer disabled metadata exchange")
                if new_size is not None and conn.size is not None and new_size != conn.size:
                    raise MetadataViolation("peer changed metadata size")
                if new_id is not None:
                    conn.remote_id = new_id
                if new_size is not None:
                    conn.size = new_size
                if new_reqq is not None:
                    conn.remote_reqq = new_reqq
                if conn.size is None:
                    raise ValueError("peer has no metadata to share")
                if not conn.ready:
                    assembler.register(conn)
                await assembler.flush()
                continue
            if identifier != METADATA_ID:
                continue
            fields, block = metadata_message(body)
            message_type = fields[b"msg_type"]
            if message_type not in (0, 1, 2):
                continue
            piece = fields[b"piece"]
            if message_type == 0:
                if conn.remote_id:
                    await peer.send(extended(conn.remote_id, encode({b"msg_type": 2, b"piece": piece})))
                continue  # Never serve unverified metadata.
            if message_type == 2:
                assembler.reject(conn, piece)
                raise ValueError("peer rejected metadata request")
            assembler.block(conn, piece, fields.get(b"total_size"), block)
            await assembler.flush()
            if conn.address in assembler.banned:
                raise ValueError("peer's metadata failed the info hash")
            if assembler.found.done():
                break
        else:
            raise ValueError("metadata message budget exceeded")
        if (warm_peers is not None and assembler.found.done()
                and not assembler.found.cancelled() and assembler.found.exception() is None
                and conn.address not in assembler.banned
                and not peer.writer.is_closing()
                and len(warm_peers) < MAX_METADATA_PEERS):
            warm_peers[conn.address] = WarmPeer(
                reader=peer.reader,
                writer=peer.writer,
                fast_ext=conn.fast_ext,
                remote_ext=True,
                remote_id=conn.remote_id,
                remote_reqq=conn.remote_reqq,
                early_frames=tuple(conn.early_frames),
            )
            handed_off = True
    except MetadataViolation:
        assembler.ban(conn.address)
        raise
    finally:
        assembler.closed(conn)
        if not handed_off:
            await peer.close()


def handoff_order(addresses, conns, banned):
    """Peers that served metadata (fastest first), then other handshaken peers,
    then undialed ones, then peers that failed; banned peers are dropped.
    Python's stable sort keeps discovery order within each group."""
    def rank(address):
        conn = conns.get(address)
        if conn is None:
            return (2, 0.0)
        if conn.useful_blocks:
            return (0, conn.speed())
        if conn.handshake_seconds is not None:
            return (1, conn.handshake_seconds)
        return (3, 0.0)
    return tuple(sorted((a for a in addresses if a not in banned), key=rank))


HASH_STEP = 512  # hashes per BEP 52 range request (the spec's SHOULD maximum)


async def _hash_peer(manifest, address, timeout, metrics):
    """Handshake with one peer for BEP 52 hash requests."""
    async with asyncio.timeout(timeout):
        reader, writer = await asyncio.open_connection(*address, limit=MAX_EXTENDED)
    peer = Peer(reader, writer, manifest, metrics, timeout)
    try:
        await peer.handshake(b"-CB0002-" + os.urandom(12))
    except BaseException:
        await peer.close()
        raise
    return peer


async def _hash_reply(peer, fields):
    """Read until the hashes or hash reject answering `fields` arrives."""
    while True:
        kind, payload = await peer.receive()
        if kind == 22:
            reply_fields, hashes, proof = parse_hashes(payload)
            if reply_fields != fields:
                raise ValueError("hash response does not match the request")
            return hashes, proof
        if kind == 23:
            if parse_hash_request(payload) != fields:
                raise ValueError("hash reject does not match the request")
            raise ValueError("peer rejected hash request")
        if kind in (None, 0, 1, 2, 3, 4, 5, 6, 7, 8, 13, 14, 15, 16, 17, 20):
            continue
        raise ValueError("unexpected message during hash exchange")


def _hash_ancestor(index, length, hashes, proof):
    """The ancestor a leaf range and its uncle hashes prove, one layer per proof."""
    nodes = list(hashes)
    for _ in range(length.bit_length() - 1):
        nodes = [sha256(nodes[i] + nodes[i + 1]).digest() for i in range(0, len(nodes), 2)]
    current = nodes[0]
    for layer, uncle in enumerate(proof, length.bit_length() - 1):
        if (index >> layer) & 1:
            current = sha256(uncle + current).digest()
        else:
            current = sha256(current + uncle).digest()
    return current


async def _fetch_file_leaves(peer, root, length, timeout):
    """All leaf hashes of one file, zero-padded to a power of two.

    Ranges are aligned power-of-two blocks with proofs, so each answer is
    checked against the pieces root before it is accepted.
    """
    count = max(1, -(-length // V2_BLOCK))
    padded = 1 << (count - 1).bit_length()
    if padded == 1:
        return [root]
    depth = padded.bit_length() - 1
    step = min(HASH_STEP, padded)
    proof_layers = min(MAX_PROOF_LAYERS, depth - 1)
    leaves = [bytes(32)] * padded
    for index in range(0, padded, step):
        fields = (root, 0, index, step, proof_layers)
        async with asyncio.timeout(timeout):
            await peer.send(message(21, hash_request(*fields)))
            hashes, proof = await _hash_reply(peer, fields)
        ancestor = _hash_ancestor(index, step, hashes, proof)
        if step.bit_length() - 1 + len(proof) == depth and ancestor != root:
            raise ValueError("hash proof does not match pieces root")
        leaves[index:index + step] = hashes
    return leaves


async def fetch_piece_layers(manifest, addresses, *, timeout=10.0, metrics=None):
    """Fetch BEP 52 leaf hashes and rebuild a v2 magnet's piece layers.

    Every range is verified against its file's pieces root, and each complete
    tree must reproduce that root, so a lying peer cannot inject piece hashes.
    A failed peer is abandoned and its remaining files retried on the next one.
    """
    files = deque((root, offset, length)
                  for root, offset, length in manifest.v2_files if length)
    if not files:
        raise ValueError("v2 metadata has no files to fetch hashes for")
    metrics = metrics or Metrics()
    layers = {}
    depth = (manifest.piece_length // V2_BLOCK).bit_length() - 1
    last_error = None
    for address in addresses:
        if not files:
            break
        peer = None
        try:
            peer = await _hash_peer(manifest, address, timeout, metrics)
            while files:
                root, _offset, length = files[0]
                levels = merkle_levels(await _fetch_file_leaves(peer, root, length, timeout))
                if levels[-1][0] != root:
                    raise ValueError("hash tree does not match pieces root")
                if length > manifest.piece_length:
                    pieces = -(-length // manifest.piece_length)
                    layers[root] = b"".join(levels[depth][:pieces])
                files.popleft()
        except (OSError, ValueError, asyncio.TimeoutError, asyncio.IncompleteReadError) as error:
            last_error = error
        finally:
            if peer is not None:
                await peer.close()
    if files:
        raise ValueError(f"could not fetch v2 piece layers: {last_error or 'no peers'}")
    root = {b"info": decode(manifest.info_bytes), b"piece layers": layers}
    complete = Torrent.from_bytes(encode(root))
    return replace(complete, trackers=manifest.trackers)


async def resolve(magnet, peers=(), *, timeout=60.0, peer_timeout=10.0,
                  use_trackers=True, use_dht=True, dht_bootstrap=None,
                  concurrency=8, listen_host="0.0.0.0", metadata_cache=None,
                  request_timeout=None, deferred=None, warm_peers: dict | None = None):
    """Fetch and verify the info dictionary from up to `concurrency` peers at once.

    Returns (torrent, addresses, report); addresses are ranked for the payload
    download (see `handoff_order`). With a `deferred` list, the tracker
    "stopped" announces are appended as a task instead of delaying the return.
    """
    if request_timeout is None:
        request_timeout = min(peer_timeout, 2.0)
    if not all(math.isfinite(t) and t > 0 for t in (timeout, peer_timeout, request_timeout)):
        raise ValueError("metadata timeouts must be positive and finite")
    if len(peers) > 200:
        raise ValueError("too many explicit peers")
    if type(concurrency) is not int or not 1 <= concurrency <= MAX_METADATA_CONCURRENCY:
        raise ValueError(f"metadata concurrency must be 1..{MAX_METADATA_CONCURRENCY}")
    metrics = Metrics()
    metrics.start()
    cache_errors = []

    async def cache_call(method, value):
        # Drain the worker on cancellation: no cache mutation continues after
        # this coroutine has returned and the GUI closes its private loop.
        task = asyncio.create_task(asyncio.to_thread(method, value))
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            while not task.done():
                try:
                    await asyncio.shield(task)
                except asyncio.CancelledError:
                    continue  # Repeated UI cancel actions must not detach it.
                except Exception:
                    break
            if not task.cancelled():
                task.exception()  # Retrieve any worker error; cancellation wins.
            raise
        except (OSError, ValueError) as error:
            cache_errors.append(describe_error(error)[:256])
            return None

    if metadata_cache is not None:
        cached = await cache_call(metadata_cache.get, magnet.v2_info_hash or magnet.info_hash)
        if cached is not None:
            report = metrics.report(complete=not cached.private)
            report.update(cache_hit=True, cache_errors=cache_errors,
                          metadata_size=len(cached.info_bytes), errors=[])
            if cached.private:
                report["errors"] = ["private magnets are unsupported; use the original .torrent file"]
                raise DownloadError(report["errors"][0], dict(complete=False, completion_seconds=None,
                                    elapsed_seconds=report["elapsed_seconds"], metadata=report))
            addresses = tuple(dict.fromkeys(tuple(peers) + magnet.peers))[:200]
            if cached.needs_v2_layers:
                # The cache holds info dictionaries only; piece layers are
                # outside them and have to come from peers again.
                try:
                    async with asyncio.timeout(timeout):
                        cached = await fetch_piece_layers(cached, addresses, timeout=peer_timeout,
                                                         metrics=metrics)
                except (OSError, ValueError, asyncio.TimeoutError, asyncio.IncompleteReadError) as error:
                    cache_errors.append(f"cached v2 layers: {describe_error(error)}"[:256])
                else:
                    return replace(cached, trackers=magnet.trackers), addresses, report
            else:
                return replace(cached, trackers=magnet.trackers), addresses, report
    queue, seen, errors, tasks = asyncio.Queue(maxsize=200), {}, [], []
    loop = asyncio.get_running_loop()
    install_reset_filter(loop)
    found = loop.create_future()
    assembler = MetadataAssembler(magnet, metrics, found, request_timeout=request_timeout)
    conns = {}  # address -> MetadataConnection, every dialed peer
    node, listener = None, None
    announced = set()
    peer_id = b"-CB0002-" + os.urandom(12)
    port = 0
    slots = asyncio.Semaphore(concurrency)

    def add(addresses):
        for address in addresses:
            if len(seen) >= 200:
                break
            if address not in seen:
                seen[address] = None
                queue.put_nowait(address)

    def error_note(error):
        if len(errors) < 20:
            errors.append(error if isinstance(error, str) else describe_error(error))

    async def connection(conn):
        try:
            await metadata_peer(assembler, conn, timeout=peer_timeout, warm_peers=warm_peers)
        except (OSError, ValueError, asyncio.TimeoutError, asyncio.IncompleteReadError) as error:
            metrics.peer_failures += 1
            error_note(error)
        except asyncio.CancelledError:
            if conn.dropped is None:
                raise
            metrics.peer_failures += 1  # Expired, banned, or failed by the assembler.
            error_note(conn.dropped)
        finally:
            slots.release()
            queue.task_done()

    async def dialer():
        # Dials in discovery order, paced to protect home router NAT tables.
        pacer = DialPacer()
        children = set()
        try:
            while True:
                address = await queue.get()
                await slots.acquire()
                try:
                    await pacer.acquire(address)
                except BaseException:
                    slots.release()
                    raise
                conn = conns[address] = MetadataConnection(address)
                conn.task = asyncio.create_task(connection(conn))
                children.add(conn.task)
                conn.task.add_done_callback(children.discard)
        finally:
            for child in tuple(children):
                child.cancel()
            await asyncio.gather(*children, return_exceptions=True)

    async def ticker():
        while True:
            # Not wait_for: on Python 3.11 it can swallow a cancel that lands as
            # the event fires, and this loop would then never exit.
            try:
                async with asyncio.timeout(TICK_SECONDS):
                    await assembler.wake.wait()
            except TimeoutError:
                pass
            assembler.wake.clear()
            assembler.expire(peer_timeout)
            await assembler.flush()

    async def tracker(url, event="started"):
        metrics.tracker_requests += 1
        try:
            if event != "stopped":
                announced.add(url)
            response = await announce(url, magnet.info_hash, peer_id, port=port, left=1,
                                      event=event, timeout=min(peer_timeout, 1.0) if event == "stopped" else peer_timeout)
            metrics.tracker_response_bytes += response.response_bytes
            if event != "stopped":
                add(response.peers)
        except (OSError, ValueError, asyncio.TimeoutError) as error:
            metrics.tracker_failures += 1
            error_note(error)

    async def dht():
        try:
            await node.start()
            await node.discover(magnet.info_hash, timeout=timeout, on_peers=add)
        except (OSError, ValueError, asyncio.TimeoutError) as error:
            error_note(error)

    torrent = None
    try:
        async with asyncio.timeout(timeout):
            add(tuple(peers) + magnet.peers)
            tasks.append(asyncio.create_task(dialer()))
            tasks.append(asyncio.create_task(ticker()))
            discovery = []
            if use_trackers and magnet.trackers:
                # A real, short-lived port for tracker lookup; no unverified data served.
                listener = await asyncio.start_server(lambda r, w: w.close(), listen_host, 0)
                port = listener.sockets[0].getsockname()[1]
                discovery.extend(asyncio.create_task(tracker(url)) for url in magnet.trackers)
                tasks.extend(discovery)
            if use_dht:
                node = DhtNode(bootstrap=DEFAULT_BOOTSTRAP if dht_bootstrap is None else dht_bootstrap,
                               metrics=metrics, bind_host=listen_host)
                task = asyncio.create_task(dht())
                discovery.append(task)
                tasks.append(task)

            async def exhausted():
                await asyncio.gather(*discovery)
                await queue.join()

            exhaustion = asyncio.create_task(exhausted())
            tasks.append(exhaustion)
            await asyncio.wait((found, exhaustion), return_when=asyncio.FIRST_COMPLETED)
            if found.done():
                try:
                    torrent = found.result()
                except ValueError as error:
                    error_note(error)
            else:
                exhaustion.result()
    except asyncio.TimeoutError:
        error_note("metadata resolution deadline expired")
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if node is not None:
            await node.close()
        if listener is not None:
            listener.close()
            await listener.wait_closed()
        if not found.done():
            found.cancel()
        elif not found.cancelled():
            found.exception()  # Retrieved above or superseded by an outer error.
        if announced:
            stopped = asyncio.gather(*(tracker(url, "stopped") for url in announced))
            if deferred is not None and torrent is not None:
                deferred.append(asyncio.ensure_future(stopped))
            else:
                await stopped
    if torrent is not None and torrent.needs_v2_layers:
        addresses = handoff_order(seen, conns, assembler.banned)
        try:
            async with asyncio.timeout(timeout):
                torrent = await fetch_piece_layers(torrent, addresses, timeout=peer_timeout,
                                                   metrics=metrics)
        except (OSError, ValueError, asyncio.TimeoutError, asyncio.IncompleteReadError) as error:
            error_note(f"v2 piece layers: {describe_error(error)}")
            torrent = None
    if warm_peers is not None and torrent is None:
        for wp in tuple(warm_peers.values()):
            await wp.close()
        warm_peers.clear()
    elif warm_peers is not None:
        for bad in tuple(assembler.banned):
            wp = warm_peers.pop(bad, None)
            if wp is not None:
                await wp.close()
    if torrent is not None and metadata_cache is not None:
        await cache_call(metadata_cache.put, torrent)
    report = metrics.report(complete=torrent is not None)
    report.update(cache_hit=False, cache_errors=cache_errors)
    report["errors"] = errors
    report["dht_errors"] = list(node.errors) if node is not None else []
    report["metadata_size"] = len(torrent.info_bytes) if torrent is not None else 0
    report.update(
        metadata_peers_dialed=len(conns),
        metadata_peers_ready=sum(c.ready for c in conns.values()),
        metadata_contributors=len(assembler.contributors),
        metadata_duplicate_blocks=assembler.duplicate_blocks,
        metadata_rejects=assembler.rejects,
        metadata_hash_failures=assembler.hash_failures,
        metadata_banned=len(assembler.banned),
    )
    if torrent is None:
        raise DownloadError("could not resolve magnet metadata" + (": " + errors[-1] if errors else "; no peers found"),
                            dict(complete=False, completion_seconds=None,
                                 elapsed_seconds=report["elapsed_seconds"], metadata=report))
    return torrent, handoff_order(seen, conns, assembler.banned), report


async def download_magnet(magnet, peers, output, *, metadata_timeout=60.0,
                          metadata_cache=None, **options):
    started = perf_counter()
    deferred = []  # tracker "stopped" announces overlap the payload download
    can_warm = (
        options.get("encryption", "off") in ("off", "auto")
        and options.get("transport", "tcp") in ("tcp", "auto")
    )
    warm_peers = {} if can_warm else None
    torrent, addresses, metadata = await resolve(
        magnet, peers, timeout=metadata_timeout, peer_timeout=min(options.get("timeout", 15.0), 10.0),
        use_trackers=options.get("use_trackers", True), use_dht=options.get("use_dht", False),
        dht_bootstrap=options.get("dht_bootstrap"),
        concurrency=min(8, options.get("max_connections", 16)),
        listen_host=options.get("listen_host", "0.0.0.0"), metadata_cache=metadata_cache,
        deferred=deferred, warm_peers=warm_peers)
    metadata["warm_peers_handed_off"] = len(warm_peers) if warm_peers else 0
    try:
        on_metadata = options.pop("on_metadata", None)
        if on_metadata:
            on_metadata(torrent)
        observe = options.get("observe")
        if observe:
            def with_metadata(snapshot):
                observe(replace(snapshot, elapsed_seconds=snapshot.elapsed_seconds + metadata["elapsed_seconds"]))
            options["observe"] = with_metadata

        def combined(report):
            report["metadata"] = metadata
            report["payload_completion_seconds"] = report["completion_seconds"]
            report["elapsed_seconds"] = perf_counter() - started
            report["completion_seconds"] = report["elapsed_seconds"] if report["complete"] else None
            return report

        try:
            if warm_peers:
                options = dict(options, warm_peers=warm_peers)
            return combined(await download(torrent, addresses, output, **options))
        except DownloadError as error:
            combined(error.report)
            raise
    finally:
        if warm_peers:
            for wp in tuple(warm_peers.values()):
                await wp.close()
            warm_peers.clear()
        # Each announce has its own short deadline; cancel them if we are cancelled.
        try:
            await asyncio.gather(*deferred, return_exceptions=True)
        except asyncio.CancelledError:
            for task in deferred:
                task.cancel()
            raise
