"""Concurrent session with bounded peer scheduling and verified disk commits."""
import asyncio
import ipaddress
import math
import os
from dataclasses import asdict
from hashlib import sha1
from itertools import islice
from pathlib import Path
from time import perf_counter

from . import native
from .metrics import Metrics
from .dht import DhtDiscovery
from .lsd import LsdDiscovery
from .diagnostics import describe_error, install_reset_filter
from .holepunch import (
    ERR_NO_SELF, ERR_NO_SUPPORT, ERR_NOT_CONNECTED, HolepunchSession,
)
from .mse import CRYPTO_PLAINTEXT, CRYPTO_RC4, MseError, handshake_initiator
from .observe import build_snapshot
from .policy import ActiveTransfer, FlowNetPolicy, Observation, SchedulingContext
from .pex import PexSession
from .portmap import PortMapper
from .ratelimit import RateLimiter
from .seeder import SeedServer
from .storage import Storage
from .titfortat import ChokeController
from .tracker import announce
from .utp import UtpEndpoint
from .webseed import WebSeedClient, WebSeedError
from .wire import (
    BLOCK_SIZE, _HAVE_PACK, Peer, PieceBuffer, iter_mask_indices, message,
    open_fast_connection, recycle_piece_buffer,
)


MAX_PARKED_PIECES = 64


class DownloadError(Exception):
    def __init__(self, message, report):
        super().__init__(message)
        self.report = report


class StreamAbandoned(Exception):
    """The policy ended a slow stream; its unfinished pieces return to the pool."""


class MixedPieceError(ValueError):
    """A mixed-source hash failure cannot identify the corrupt contributor."""


# Half-open connection attempts (TCP connect or handshake) opened ahead of
# transfer slots. Unreachable addresses then cost a dial slot for one timeout
# instead of idling a piece transfer. Connected peers that have not unchoked us
# yet wait outside this limit, bounded by max_connections.
DIAL_AHEAD = 8
# Token-bucket rate limit for outbound WAN dials so consumer home routers never
# exhaust NAT/conntrack tables or trip SYN/UDP flood DoS protection.
DIAL_RATE_PER_SEC = 10.0
DIAL_BURST = 4.0
# Happy Eyeballs stagger before racing uTP alongside a still-connecting TCP SYN.
HAPPY_EYEBALLS_STAGGER = 0.35
# Max concurrent speculative uTP Happy Eyeballs races (protects router UDP NAT).
MAX_CONCURRENT_UTP_RACES = 4
# Max BEP 55 holepunch rendezvous requests sent per download.
MAX_HOLEPUNCH_ATTEMPTS = 16


def _is_loopback_addr(address) -> bool:
    host = address[0] if isinstance(address, tuple) and address else ""
    if not host:
        return False
    if host in ("127.0.0.1", "::1", "localhost"):
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


class DialPacer:
    """Token-bucket pacer for outbound WAN connection attempts (loopback bypasses).

    Prevents SYN/UDP connection-rate spikes from overflowing consumer router
    NAT tables or triggering ISP gateway DoS protection.
    """

    def __init__(self, rate: float = DIAL_RATE_PER_SEC, burst: float = DIAL_BURST, clock=perf_counter):
        self.rate = max(0.5, float(rate))
        self.burst = max(1.0, float(burst))
        self.clock = clock
        self._tokens = self.burst
        self._last = clock()

    def _refill(self, now: float) -> None:
        if now > self._last:
            self._tokens = min(self.burst, self._tokens + (now - self._last) * self.rate)
            self._last = now

    def take(self, address, now: float | None = None) -> bool:
        if _is_loopback_addr(address):
            return True
        now = self.clock() if now is None else now
        self._refill(now)
        if self._tokens >= 1.0 - 1e-9:
            self._tokens = max(0.0, self._tokens - 1.0)
            return True
        return False

    def wait_time(self, now: float | None = None) -> float:
        now = self.clock() if now is None else now
        self._refill(now)
        if self._tokens >= 1.0:
            return 0.0
        return (1.0 - self._tokens) / self.rate

    async def acquire(self, address) -> None:
        if _is_loopback_addr(address):
            return
        while True:
            now = self.clock()
            if self.take(address, now):
                return
            await asyncio.sleep(max(0.005, self.wait_time(now)))


async def _close_pair(writer):
    try:
        writer.close()
        await writer.wait_closed()
    except OSError:
        pass


async def _connect_happy_eyeballs(address, utp_endpoint, timeout: float, *,
                                  stagger: float = HAPPY_EYEBALLS_STAGGER,
                                  allow_speculative_utp: bool = True,
                                  utp_race_budget: asyncio.Semaphore | None = None):
    """Race TCP and BEP 29 uTP with a short stagger (RFC 8305 style).

    Returns (reader, writer, transport_name). Cancels and closes the losing
    attempt cleanly so neither sockets nor uTP slots leak. When
    `allow_speculative_utp` is False or `utp_race_budget` is busy, uTP is only
    dialed as a fallback if TCP fails, avoiding redundant UDP NAT entries.
    """
    deadline = perf_counter() + timeout

    async def try_tcp():
        rem = max(0.05, deadline - perf_counter())
        async with asyncio.timeout(rem):
            r, w = await open_fast_connection(*address)
        return r, w, "tcp"

    async def try_utp():
        rem = max(0.05, deadline - perf_counter())
        r, w = await utp_endpoint.connect(address, timeout=rem)
        return r, w, "utp"

    tcp_task = asyncio.create_task(try_tcp())
    utp_task = None
    first_err = None
    budget_held = False
    try:
        delay = min(stagger, max(0.02, timeout * 0.5)) if allow_speculative_utp else max(0.05, timeout)
        done, _ = await asyncio.wait({tcp_task}, timeout=delay)
        if tcp_task in done:
            try:
                return tcp_task.result()
            except Exception as exc:
                first_err = exc
                # TCP failed quickly (e.g. refused): try uTP immediately.
                utp_task = asyncio.create_task(try_utp())
                return await utp_task

        # TCP is still pending after the stagger: race uTP only within budget.
        if utp_race_budget is not None:
            if not utp_race_budget.locked():
                await utp_race_budget.acquire()
                budget_held = True
            else:
                try:
                    return await tcp_task
                except Exception as exc:
                    first_err = exc
                    utp_task = asyncio.create_task(try_utp())
                    return await utp_task
        utp_task = asyncio.create_task(try_utp())
        pending = {tcp_task, utp_task}
        while pending:
            done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
            for finished in done:
                try:
                    winner = finished.result()
                except Exception as exc:
                    if first_err is None:
                        first_err = exc
                    continue
                # Cancel and clean up the loser before returning the winner.
                for other in pending:
                    other.cancel()
                if pending:
                    results = await asyncio.gather(*pending, return_exceptions=True)
                    for item in results:
                        if isinstance(item, tuple) and len(item) == 3:
                            await _close_pair(item[1])
                return winner
        raise first_err if first_err is not None else TimeoutError("connection timed out")
    except BaseException:
        for task in (tcp_task, utp_task):
            if task is not None and not task.done():
                task.cancel()
        cleanup = [t for t in (tcp_task, utp_task) if t is not None]
        if cleanup:
            results = await asyncio.gather(*cleanup, return_exceptions=True)
            for item in results:
                if isinstance(item, tuple) and len(item) == 3:
                    await _close_pair(item[1])
        raise
    finally:
        if budget_held and utp_race_budget is not None:
            utp_race_budget.release()


def _pick_piece_from_mask(hit: int, *, last_piece: int | None = None,
                          contiguous: bool = False, busy_extents_mask: int = 0,
                          extent_pieces: int = 8, extent_unit: int = 0xFF) -> tuple[int, bool]:
    """Select one piece index inside a rarity bucket with locality affinity.

    Returns (piece_index, is_locality_hit). Preserves rarest-first strictly
    because `hit` is already restricted to the winning rarity bucket.
    """
    if contiguous and last_piece is not None:
        nxt = last_piece + 1
        if hit & (1 << nxt):
            return nxt, True
        ext_base = (last_piece // extent_pieces) * extent_pieces
        same_ext = hit & (extent_unit << ext_base)
        if same_ext:
            above = same_ext & ~((1 << nxt) - 1)
            pick = above or same_ext
            return (pick & -pick).bit_length() - 1, True
    if busy_extents_mask:
        fresh = hit & ~busy_extents_mask
        if fresh:
            return (fresh & -fresh).bit_length() - 1, False
    return (hit & -hit).bit_length() - 1, False


def rarity_buckets(masks, full_mask):
    """Piece masks grouped by how many of `masks` have each piece, rarest first.

    Same result as counting every set bit of every mask into per-piece totals
    and grouping pieces by total (empty groups omitted), but bit-sliced: a
    ripple-carry counter over whole masks costs O(len(masks) * log(len(masks)))
    big-int operations instead of one Python step per available piece.
    """
    counters = []  # counters[j] has bit i set when bit j of piece i's count is 1
    for mask in masks:
        carry = mask
        for j, counter in enumerate(counters):
            counters[j] = counter ^ carry
            carry &= counter
            if not carry:
                break
        else:
            if carry:
                counters.append(carry)
    groups = {0: full_mask}
    for j, counter in enumerate(counters):
        bit = 1 << j
        split = {}
        for count, group in groups.items():
            high = group & counter
            if group ^ high:
                split[count] = group ^ high
            if high:
                split[count | bit] = high
        groups = split
    return tuple(groups[count] for count in sorted(groups))


def tail_availability(sessions, tail_mask):
    """{address: frozenset of tail pieces it has}; equal masks share one frozenset."""
    shared, result = {}, {}
    for address, session in sessions.items():
        masked = session.available_mask & tail_mask
        pieces = shared.get(masked)
        if pieces is None:
            pieces = shared[masked] = frozenset(iter_mask_indices(masked))
        result[address] = pieces
    return result


def _uses_base_method(obj, name, base):
    """True when obj inherits base.name unchanged (not overridden per class or instance)."""
    return getattr(getattr(obj, name, None), "__func__", None) is getattr(base, name)


class UntriedPeers:
    """Known addresses that have no observation yet, kept incrementally.

    `observations` only ever gains keys, and dicts iterate in insertion order,
    so keys added since the last count are folded in from a cursor instead of
    rescanning every known address for each scheduling context.
    """

    def __init__(self, peers, observations):
        self._observations = observations
        self._untried = {address for address in peers if address not in observations}
        self._cursor = len(observations)

    def add(self, address):
        if address not in self._observations:
            self._untried.add(address)

    def _refresh(self):
        observations = self._observations
        if self._cursor != len(observations):
            self._untried.difference_update(islice(observations, self._cursor, None))
            self._cursor = len(observations)

    def any(self, retired, busy, sessions, retry_at, now):
        """True as soon as one untried address could be dialed now."""
        self._refresh()
        return any(address not in retired and address not in busy
                   and address not in sessions and retry_at.get(address, 0) <= now
                   for address in self._untried)

    def count(self, retired, busy, sessions, retry_at, now):
        """How many untried addresses could be dialed now (not busy, connected, or backing off)."""
        self._refresh()
        candidates = self._untried
        if not candidates:
            return 0
        if retired:
            candidates = candidates - retired
        if busy and candidates:
            candidates = candidates - busy
        if sessions and candidates:
            candidates = candidates.difference(sessions)
        if not candidates or not retry_at:
            return len(candidates)
        if len(retry_at) < len(candidates):
            blocked = 0
            for address, when in retry_at.items():
                if when > now and address in candidates:
                    blocked += 1
            return len(candidates) - blocked
        get_retry = retry_at.get
        n = 0
        for address in candidates:
            when = get_retry(address)
            if when is None or when <= now:
                n += 1
        return n


def address_family(host):
    """'ipv4' or 'ipv6' for an IP literal, 'name' for anything else."""
    try:
        return "ipv6" if ipaddress.ip_address(host).version == 6 else "ipv4"
    except ValueError:
        return "name"


def loopback_host(host):
    """A listener on loopback cannot be reached through the gateway, so never map it."""
    if host in ("localhost", ""):
        return host == "localhost"
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


async def download(torrent, peers, output: Path, *, timeout=15.0, piece_timeout=120.0,
                   pipeline=8, policy=None, concurrency=4, max_connections=64,
                   resume=False, use_trackers=True, listen_host="127.0.0.1",
                   listen_port=0, progress=None, observe=None,
                   use_dht=False, dht_bootstrap=None, dht_cache=None, peer_retries=2, retry_delay=0.5,
                   endgame=True, endgame_delay=1.0, endgame_budget=2 * 1024 * 1024,
                   use_pex=True, use_lsd=False, lsd_options=None, port_mapping=False,
                   encryption="off", transport="tcp",
                   use_webseeds=False, allow_local_webseeds=False, ipv6=True, bans=None,
                   warm_peers=None, selected_files=None,
                   max_download_rate=0.0, max_upload_rate=0.0,
                   sequential=False, bind_host=None):
    """Each task owns one connection. Endgame can share one piece assembly.

    Piece SHA-1 verification and disk writes run on a single serialized I/O
    worker thread off the event loop, preventing seek races and event-loop stalls.
    Verified partial pieces are available through the incoming listener.
    BEP 14 Local Service Discovery (`use_lsd`) is opt-in here and never runs
    for private torrents; `lsd_options` is passed to LsdDiscovery (tests).
    Optional MSE/PE encryption (`encryption`: off|auto|prefer|require) and
    BEP 29 uTP transport (`transport`: tcp|auto|utp) are supported. `bans` is
    an optional PeerBans: banned peers are never dialed, and permanent bans
    (protocol violations) are recorded there for later runs.
    """
    peers = list(dict.fromkeys(peers))
    if bans is not None:
        peers = [address for address in peers if not bans.is_banned(address)]
    if len(peers) > 500:
        raise ValueError("provide at most 500 distinct peers")
    if encryption not in ("off", "auto", "prefer", "require"):
        raise ValueError("encryption must be off, auto, prefer, or require")
    if transport not in ("tcp", "auto", "utp"):
        raise ValueError("transport must be tcp, auto, or utp")
    if (not math.isfinite(timeout) or not math.isfinite(piece_timeout)
            or timeout <= 0 or piece_timeout <= 0 or not 1 <= pipeline <= 256):
        raise ValueError("timeouts must be positive; pipeline must be 1..256")
    if not 1 <= concurrency <= max_connections <= 128:
        raise ValueError("require 1 <= concurrency <= max_connections <= 128")
    if (not isinstance(peer_retries, int) or not 0 <= peer_retries <= 8
            or not math.isfinite(retry_delay) or not 0.01 <= retry_delay <= 30):
        raise ValueError("peer_retries must be 0..8; retry_delay must be 0.01..30")
    if (not math.isfinite(endgame_delay) or not 0.01 <= endgame_delay <= 60
            or not isinstance(endgame_budget, int) or not 0 <= endgame_budget <= 16 * 1024 * 1024):
        raise ValueError("endgame_delay must be 0.01..60; endgame_budget must be 0..16777216")
    if any(not host or not 1 <= port <= 65535 for host, port in peers):
        raise ValueError("invalid peer address")
    if not 0 <= listen_port <= 65535:
        raise ValueError("invalid listen port")
    if bind_host is not None:
        bind_text = str(bind_host).strip()
        if bind_text:
            ipaddress.ip_address(bind_text)
            listen_host = bind_text
    output = Path(output)
    if output.exists():
        raise FileExistsError(output)
    wanted_pieces = torrent.selected_pieces(selected_files) if selected_files is not None else None
    dl_limiter = RateLimiter(max_download_rate) if max_download_rate else None
    ul_limiter = RateLimiter(max_upload_rate) if max_upload_rate else None
    metrics = Metrics()
    metrics.start()
    policy = policy or FlowNetPolicy()
    slots = [concurrency]  # transfer slots now; a policy may adapt it within max_connections

    def update_slots():
        if hasattr(policy, "target_concurrency"):
            target = policy.target_concurrency()
            if type(target) is not int:
                raise ValueError("policy returned a non-integer concurrency")
            slots[0] = max(1, min(max_connections, target))
        return slots[0]

    def depth_for(address):
        peer_obj = sessions.get(address)
        if peer_obj is not None and peer_obj.remote_reqq is not None and hasattr(policy, "set_peer_reqq"):
            policy.set_peer_reqq(address, peer_obj.remote_reqq)
        if not hasattr(policy, "pipeline_for"):
            if peer_obj is not None and peer_obj.remote_reqq is not None:
                return max(1, min(pipeline, peer_obj.remote_reqq))
            return pipeline
        depth = policy.pipeline_for(address)
        if type(depth) is not int:
            raise ValueError("policy returned a non-integer pipeline depth")
        return max(1, min(256, depth))
    observations, sessions, tasks, dialing = {}, {}, {}, {}  # dialing: task -> (address, step)
    active = {}
    retired, claimed = set(), set()
    num_pieces = len(torrent.hashes)
    full_mask = (1 << num_pieces) - 1
    remaining_mask = 0
    claimed_mask = 0

    def mark_claimed(index: int) -> None:
        nonlocal claimed_mask
        claimed.add(index)
        claimed_mask |= 1 << index

    def unmark_claimed(index: int) -> None:
        nonlocal claimed_mask
        claimed.discard(index)
        claimed_mask &= ~(1 << index)

    def mark_done(index: int) -> None:
        nonlocal remaining_mask, claimed_mask
        remaining.discard(index)
        claimed.discard(index)
        parked.pop(index, None)
        bit = ~(1 << index)
        remaining_mask &= bit
        claimed_mask &= bit
    retry_at, failures = {}, {}
    pieces, isolated, endgame_pending = {}, set(), set()
    # Partial assemblies whose last owner left (abandoned, evicted, or failed
    # after another peer stole blocks into them). The next claim resumes them
    # instead of discarding verified-later bytes; without this, an abandoned
    # owner of a stolen piece could make the download restart it indefinitely.
    parked = {}

    def park(index, work):
        if work.invalid or not work.received_bytes or not work.missing_bytes or index not in remaining or MAX_PARKED_PIECES <= 0:
            return
        while len(parked) >= MAX_PARKED_PIECES:
            parked.pop(next(iter(parked)))
        parked[index] = work

    def new_or_parked(index):
        """A fresh PieceBuffer, or a parked partial one marked mixed-source.

        A resumed buffer holds bytes from earlier owners, so it is `raced`:
        a hash failure is handled as a mixed-source piece and its completion is
        never a single-peer service sample for the policy.
        """
        work = parked.pop(index, None)
        if work is None:
            return PieceBuffer(torrent.piece_size(index))
        work.in_flight.clear()
        work.raced = True
        return work
    committing = set()
    stalled_tasks = set()
    evicted_tasks = set()
    endgame_reserved = 0
    schedule_changed = asyncio.Event()
    peer_errors, tracker_errors = [], []
    failure_phases = {}
    peer_id = b"-CB0002-" + os.urandom(12)
    peer_sources = {address: "explicit" for address in peers}
    known = set(peers)  # mirrors `peers` for O(1) membership tests
    untried = UntriedPeers(peers, observations)

    def add_peer(address, source):
        if bans is not None and bans.is_banned(address):
            return
        peers.append(address)
        known.add(address)
        untried.add(address)
        peer_sources.setdefault(address, source)

    def family_allowed(address):
        # ipv6=False drops discovered IPv6 peers; explicit --peer entries stay.
        return ipv6 or address_family(address[0]) != "ipv6"

    pex_referrers = {}
    pex_sources, pex_hosts = {}, set()
    pex_task = None
    holepunch_tried = set()
    dial_pacer = DialPacer()
    utp_race_budget = asyncio.Semaphore(MAX_CONCURRENT_UTP_RACES)
    choker = ChokeController(min_slots=2, max_slots=6, dynamic_slots=True)
    choke_wake = asyncio.Event()
    choke_task = None
    mse_peers, plain_peers, utp_peers, immediate_retry = set(), set(), set(), set()
    utp_endpoint = None
    webseed_tasks = []
    storage = server = tracker_task = None
    discovery = None
    lsd = None
    mapper = None
    tracker_urls = torrent.trackers[:8] if use_trackers else ()
    started_trackers = set()
    trackers_initial_done = asyncio.Event()
    if not tracker_urls:
        trackers_initial_done.set()
    intervals = {}
    port = 0  # the port we announce: the router's external port once mapped

    def connected_peers():
        return tuple(peer.writer.get_extra_info("peername")[:2] for peer in sessions.values()
                     if peer.handshaken and not peer.writer.is_closing())

    def make_pex(writer):
        if not use_pex or torrent.private:
            return None
        remote = writer.get_extra_info("peername")[:2]
        def discovered(addresses):
            if remote[0] not in pex_sources and len(pex_sources) >= 32:
                return
            source_hosts = pex_sources.setdefault(remote[0], set())
            for address in addresses:
                if len(peers) >= 500 or len(pex_hosts) >= 200 or len(source_hosts) >= 25:
                    break
                if address[0] in pex_hosts or address in known or not family_allowed(address):
                    continue
                source_hosts.add(address[0])
                pex_hosts.add(address[0])
                add_peer(address, "pex")
                pex_referrers[address] = remote
                metrics.pex_peers += 1
                schedule_changed.set()
        return PexSession(remote, discover=discovered, connected=connected_peers)

    def make_holepunch(remote_addr):
        if utp_endpoint is None or torrent.private:
            return None

        def on_connect(_relay, target):
            if not family_allowed(target) or (bans is not None and bans.is_banned(target)):
                return None
            utp_peers.add(target)
            retired.discard(target)
            retry_at.pop(target, None)
            if target not in known and len(peers) < 500:
                add_peer(target, "pex")
            schedule_changed.set()
            return None

        def on_rendezvous(requester, target):
            if requester is None:
                return None
            if requester == target:
                hp = sessions.get(remote_addr)
                return hp.holepunch.make_error(target, ERR_NO_SELF) if (hp and hp.holepunch) else None
            target_peer = sessions.get(target)
            req_peer = sessions.get(remote_addr)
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

        return HolepunchSession(remote_addr, on_rendezvous=on_rendezvous, on_connect=on_connect)

    async def refresh_chokes():
        while True:
            try:
                async with asyncio.timeout(choker.rechoke_interval):
                    await choke_wake.wait()
                choke_wake.clear()
                scale = getattr(policy, "congestion_scale", 1.0)
                choker.max_slots = 2 if scale < 0.85 else 6
                await choker.rebalance(sessions, observations, force=False)
            except asyncio.TimeoutError:
                scale = getattr(policy, "congestion_scale", 1.0)
                choker.max_slots = 2 if scale < 0.85 else 6
                await choker.rebalance(sessions, observations, force=True)

    async def webseed_worker(url):
        ws = WebSeedClient(url, torrent, timeout=min(timeout, 12.0), allow_local=allow_local_webseeds)
        failures_ws = 0
        max_batch_bytes = min(1024 * 1024, max(torrent.piece_length, 256 * 1024))
        try:
            while remaining and failures_ws < 3:
                want_mask = remaining_mask & ~claimed_mask
                if not want_mask:
                    await asyncio.sleep(0.1)
                    continue
                # Claim up to 4 contiguous pieces (<= 1 MiB) from the high end to avoid peer overlap.
                end_idx = want_mask.bit_length() - 1
                batch = [end_idx]
                total_bytes = torrent.piece_size(end_idx)
                cur = end_idx - 1
                while len(batch) < 4 and cur >= 0 and cur in remaining and cur not in claimed:
                    sz = torrent.piece_size(cur)
                    if total_bytes + sz > max_batch_bytes:
                        break
                    batch.append(cur)
                    total_bytes += sz
                    cur -= 1
                batch.reverse()
                for idx in batch:
                    mark_claimed(idx)
                try:
                    start_off = batch[0] * torrent.piece_length
                    raw = await ws.fetch_range(start_off, total_bytes)
                    metrics.wire_received_bytes += len(raw)
                    metrics.payload_received_bytes += len(raw)
                    pos = 0
                    for idx in batch:
                        sz = torrent.piece_size(idx)
                        piece_data = raw[pos:pos + sz]
                        pos += sz
                        if idx not in remaining or idx in committing:
                            continue
                        committing.add(idx)
                        try:
                            await storage.write_async(idx, piece_data)
                        except ValueError:
                            metrics.hash_failures += 1
                            return  # Corrupt webseed: ban for remainder of download.
                        except OSError as error:
                            raise DownloadError(str(error), report()) from error
                        finally:
                            committing.discard(idx)
                        mark_done(idx)
                        if dl_limiter is not None and dl_limiter.enabled:
                            await dl_limiter.acquire(sz)
                        metrics.verified_bytes += sz
                        await server.have(idx)
                        await notify_have(idx)
                        if progress is not None:
                            progress(metrics.resumed_bytes + metrics.verified_bytes, torrent.length)
                        emit()
                    failures_ws = 0
                    schedule_changed.set()
                except (WebSeedError, OSError, TimeoutError, asyncio.IncompleteReadError):
                    failures_ws += 1
                    for idx in batch:
                        if idx in remaining:
                            unmark_claimed(idx)
                    schedule_changed.set()
                    await asyncio.sleep(min(2.0, 0.25 * failures_ws))
                except BaseException:
                    for idx in batch:
                        if idx in remaining:
                            unmark_claimed(idx)
                    raise
        finally:
            await ws.close()
            schedule_changed.set()

    def notify_have_nowait(index, exclude=None):
        """Queue HAVE frames synchronously on non-backlogged peers (fast path)."""
        bit = 1 << index
        frame = _HAVE_PACK(5, 4, index)
        for other in tuple(sessions.values()):
            if (other is exclude or not other.handshake_done or not other.seen_message
                    or other.writer.is_closing() or other.available_mask & bit):
                continue
            try:
                other.advertise_have_nowait(index, _frame=frame, _checked=True)
            except Exception:
                pass

    async def notify_have(index, exclude=None):
        # Plain writes, not a task per peer: only peers under write
        # backpressure are awaited. A failed write is ignored, as before.
        bit = 1 << index
        frame = _HAVE_PACK(5, 4, index)
        backlogged = []
        for other in tuple(sessions.values()):
            if (other is exclude or not other.handshake_done or not other.seen_message
                    or other.writer.is_closing() or other.available_mask & bit):
                continue
            try:
                if other.advertise_have_nowait(index, _frame=frame, _checked=True):
                    backlogged.append(other.drain())
            except Exception:
                pass
        if backlogged:
            await asyncio.gather(*backlogged, return_exceptions=True)

    async def refresh_pex():
        while True:
            await asyncio.sleep(60)
            # Send only on fully handshaken outbound connections. Inbound
            # contacts' source ports are not evidence of reachable listen ports.
            connected = set(sessions.values()) | set(server.peers)
            await asyncio.gather(*(peer.pex_update() for peer in connected
                                   if peer.handshaken), return_exceptions=True)

    # Outbound connections per transport, and their wire bytes: closed sessions are
    # added when they close, live ones at report time (MSE handshake bytes excluded).
    transport_stats = {}
    transport_live = {}

    # The same connections and bytes split by address family ("ipv4"/"ipv6";
    # "name" for a peer given as a host name).
    family_stats = {}

    def transport_entry(name, table=transport_stats):
        return table.setdefault(
            name, dict(connections=0, wire_received_bytes=0, wire_sent_bytes=0))

    def close_transport(peer):
        names = transport_live.pop(id(peer), None)
        if names is not None:
            for entry in (transport_entry(names[0]), transport_entry(names[1], family_stats)):
                entry["wire_received_bytes"] += peer.received_bytes
                entry["wire_sent_bytes"] += peer.sent_bytes

    def open_transport(peer, name, address):
        family = address_family(address[0])
        transport_entry(name)["connections"] += 1
        transport_entry(family, family_stats)["connections"] += 1
        transport_live[id(peer)] = (name, family)
        peer.on_close = close_transport

    def transport_report():
        totals = {name: dict(entry) for name, entry in transport_stats.items()}
        families = {name: dict(entry) for name, entry in family_stats.items()}
        for peer in sessions.values():
            names = transport_live.get(id(peer))
            if names is not None:
                for entry in (totals[names[0]], families[names[1]]):
                    entry["wire_received_bytes"] += peer.received_bytes
                    entry["wire_sent_bytes"] += peer.sent_bytes
        candidates = {}
        for host, _ in peer_sources:
            family = address_family(host)
            candidates[family] = candidates.get(family, 0) + 1
        for family, count in candidates.items():
            transport_entry(family, families)["candidates"] = count
        for entry in families.values():
            entry.setdefault("candidates", 0)
        return totals, families

    def report(complete=False):
        result = metrics.report(complete=complete)
        result["transport_stats"], result["family_stats"] = transport_report()
        result["native_core"] = native.active()
        result["policy"] = type(policy).__name__
        result["peer_observations"] = {f"{host}:{peer_port}": asdict(value)
                                       for (host, peer_port), value in observations.items()}
        result["peer_errors"] = list(peer_errors)
        result["peer_failure_phases"] = dict(failure_phases)
        result["tracker_errors"] = list(tracker_errors)
        result["dht_errors"] = list(discovery.errors) if discovery else []
        result["lsd_errors"] = list(lsd.errors) if lsd else []
        result["port_mapping"] = mapper.status() if mapper else None
        if hasattr(policy, "diagnostics"):
            result["policy_diagnostics"] = policy.diagnostics()
        return result

    last_emit = [0.0]

    def emit(status="running", error=None):
        if observe is None:
            return
        now = perf_counter()
        if status == "running" and now - last_emit[0] < 0.2:
            return
        last_emit[0] = now
        observe(build_snapshot(
            name=torrent.name, length=torrent.length, metrics=metrics,
            observations=observations, sessions=sessions, active=active,
            retired=retired, status=status, error=error))

    async def tracker_update(url, event, *, announce_timeout=None):
        metrics.tracker_requests += 1
        try:
            t_lim = announce_timeout if announce_timeout is not None else min(timeout, 10.0)
            result = await announce(url, torrent.info_hash, peer_id, port=port, ipv6=ipv6,
                                    downloaded=metrics.payload_received_bytes,
                                    uploaded=metrics.uploaded_bytes,
                                    left=torrent.length - metrics.verified_bytes - metrics.resumed_bytes,
                                    event=event, timeout=t_lim)
            metrics.tracker_response_bytes += result.response_bytes
            for address in result.peers:
                if address not in known and len(peers) < 500 and family_allowed(address):
                    add_peer(address, "tracker")
                    schedule_changed.set()
            intervals[url] = perf_counter() + max(1, result.interval)
            started_trackers.add(url)
        except (OSError, ValueError, asyncio.TimeoutError) as error:
            metrics.tracker_failures += 1
            intervals[url] = perf_counter() + 60
            if len(tracker_errors) < 20:
                tracker_errors.append(f"{url}: {describe_error(error)}")

    async def run_trackers():
        try:
            await asyncio.gather(*(tracker_update(url, "started") for url in tracker_urls))
        finally:
            trackers_initial_done.set()
            schedule_changed.set()
        while True:
            delay = max(0.1, min(intervals.values()) - perf_counter()) if intervals else 60.0
            await asyncio.sleep(delay)
            for url in tracker_urls:
                if intervals.get(url, 0) <= perf_counter():
                    await tracker_update(url, "" if url in started_trackers else "started")

    async def retire(address, error, phase, detail=None):
        switching = address in immediate_retry
        if switching:
            immediate_retry.discard(address)
            retry_at[address] = perf_counter()
            peer = sessions.pop(address, None)
            if peer is not None:
                await peer.close()
            schedule_changed.set()
            return
        metrics.peer_failures += 1
        failure_phases[phase] = failure_phases.get(phase, 0) + 1
        failures[address] = failures.get(address, 0) + 1
        permanent = isinstance(error, ValueError) and not isinstance(error, MixedPieceError)
        if permanent or failures[address] > peer_retries:
            retired.add(address)
            retry_at.pop(address, None)
            if permanent:
                metrics.peers_banned += 1
                if bans is not None:
                    bans.ban(address)
        else:
            retry_at[address] = perf_counter() + min(30, retry_delay * 2 ** (failures[address] - 1))
        if len(peer_errors) < 30:
            peer_errors.append(f"{address[0]}:{address[1]}: {phase}: {detail or describe_error(error)}")
        peer = sessions.pop(address, None)
        if peer is not None:
            await peer.close()
        if hasattr(policy, "observe_failure"):
            policy.observe_failure(address, phase, permanent, source=peer_sources.get(address, "unknown"))
        # BEP 55 NAT hole-punch fallback: if a PEX-referred dial failed on a
        # connect timeout/refusal while uTP is active, ask the referrer to
        # coordinate a simultaneous uTP rendezvous (bounded per download).
        if (not permanent and phase == "connect" and utp_endpoint is not None
                and not torrent.private and address not in holepunch_tried
                and len(holepunch_tried) < MAX_HOLEPUNCH_ATTEMPTS):
            referrer = pex_referrers.get(address)
            ref_peer = sessions.get(referrer) if referrer is not None else None
            if (ref_peer is not None and ref_peer.handshaken and not ref_peer.writer.is_closing()
                    and ref_peer.holepunch is not None and ref_peer.holepunch.remote_id):
                try:
                    rdv = ref_peer.holepunch.make_rendezvous(address)
                except ValueError:
                    rdv = None
                if rdv is not None:
                    holepunch_tried.add(address)
                    utp_peers.add(address)
                    retired.discard(address)
                    retry_at[address] = perf_counter() + 0.15
                    try:
                        ref_peer.send_nowait(rdv)
                    except OSError:
                        pass
                    schedule_changed.set()

    def failure_detail(error, phase, deadline, index=None):
        detail = None
        if isinstance(error, TimeoutError):
            limit = piece_timeout if deadline is not None and deadline.expired() else timeout
            detail = f"timed out after {limit:g}s"
        if phase in ("piece", "verify") and index is not None:
            detail = f"piece {index}: {detail or describe_error(error)}"
        return detail

    async def open_peer(address, step):
        """Connect, handshake, and wait for an unchoke; step[0] names the stage.

        The session is registered before the handshake, so callers find it in
        `sessions` to count its bytes or close it if a later stage fails.
        """
        if address in retry_at:
            metrics.peer_retries += 1
        retry_at.pop(address, None)
        # Fast-path: adopt an already-handshaken warm peer from magnet resolution.
        warm = warm_peers.pop(address, None) if warm_peers else None
        if warm is not None and not warm.writer.is_closing():
            peer = Peer(warm.reader, warm.writer, torrent, metrics, timeout,
                        pex=make_pex(warm.writer), holepunch=make_holepunch(address),
                        upload_source=storage, on_upload_interest=choke_wake.set)
            open_transport(peer, "tcp", address)
            sessions[address] = peer
            step[0] = "handshake"
            await peer.adopt_handshaken(
                fast_ext=warm.fast_ext, remote_ext=warm.remote_ext,
                remote_id=warm.remote_id, remote_reqq=warm.remote_reqq,
                early_frames=warm.early_frames,
            )
            step[0] = "unchoke"
            schedule_changed.set()
            if hasattr(policy, "unchoke_timeout"):
                u_timeout = max(0.05, min(piece_timeout, float(policy.unchoke_timeout(timeout))))
                async with asyncio.timeout(u_timeout):
                    await peer.ready()
            else:
                await peer.ready()
            peer.handshaken = True
            return peer
        metrics.connections += 1
        c_timeout = timeout
        if hasattr(policy, "connect_timeout"):
            c_timeout = max(0.05, min(timeout, float(policy.connect_timeout(timeout))))
        connect_started = perf_counter()
        use_utp_now = transport == "utp" or address in utp_peers
        if use_utp_now:
            reader, writer = await utp_endpoint.connect(address, timeout=c_timeout)
        elif transport == "auto" and utp_endpoint is not None:
            speculative = _is_loopback_addr(address) or len(sessions) < 10
            reader, writer, won_transport = await _connect_happy_eyeballs(
                address, utp_endpoint, c_timeout,
                allow_speculative_utp=speculative,
                utp_race_budget=utp_race_budget)
            if won_transport == "utp":
                utp_peers.add(address)
        else:
            async with asyncio.timeout(c_timeout):
                reader, writer = await open_fast_connection(*address)
        if hasattr(policy, "observe_connect"):
            policy.observe_connect(address, perf_counter() - connect_started,
                                   source=peer_sources.get(address, "unknown"))
        use_mse = (
            encryption == "require"
            or (encryption == "prefer" and address not in plain_peers)
            or (encryption == "auto" and address in mse_peers)
        )
        if use_mse:
            step[0] = "handshake"
            provide = CRYPTO_RC4 if encryption == "require" else (CRYPTO_PLAINTEXT | CRYPTO_RC4)
            try:
                reader, writer, _sel, m_sent, m_recv = await handshake_initiator(
                    reader, writer, torrent.info_hash,
                    crypto_provide=provide, timeout=min(timeout, 10.0),
                )
                metrics.wire_sent_bytes += m_sent
                metrics.wire_received_bytes += m_recv
            except (MseError, OSError, asyncio.TimeoutError, asyncio.IncompleteReadError) as exc:
                writer.close()
                try:
                    await writer.wait_closed()
                except OSError:
                    pass
                if encryption == "prefer" and address not in plain_peers:
                    plain_peers.add(address)
                    immediate_retry.add(address)
                    raise ConnectionError("MSE handshake failed; retrying plaintext") from exc
                raise
        peer = Peer(reader, writer, torrent, metrics, timeout, pex=make_pex(writer),
                    holepunch=make_holepunch(address),
                    upload_source=storage, on_upload_interest=choke_wake.set)
        name = ("utp" if transport == "utp" or address in utp_peers else "tcp") + ("+mse" if use_mse else "")
        open_transport(peer, name, address)
        sessions[address] = peer
        step[0] = "handshake"
        try:
            await peer.handshake(peer_id)
        except (ValueError, ConnectionResetError, asyncio.IncompleteReadError) as exc:
            if encryption == "auto" and not use_mse and address not in mse_peers:
                mse_peers.add(address)
                immediate_retry.add(address)
                raise ConnectionError("plaintext handshake failed; retrying MSE") from exc
            raise
        step[0] = "unchoke"
        schedule_changed.set()  # no longer half-open: the scheduler may dial another
        if hasattr(policy, "unchoke_timeout"):
            u_timeout = max(0.05, min(piece_timeout, float(policy.unchoke_timeout(timeout))))
            async with asyncio.timeout(u_timeout):
                await peer.ready()
        else:
            await peer.ready()
        peer.handshaken = True
        return peer

    async def dial(address, step):
        """Open a session ahead of a transfer slot; the policy chooses later.

        A failure is recorded exactly like a failed first transfer. Success adds
        no observation, so policies still treat the ready peer as unexplored.
        """
        started = perf_counter()
        deadline = None
        try:
            async with asyncio.timeout(piece_timeout) as deadline:
                await open_peer(address, step)
        except (OSError, ValueError, asyncio.TimeoutError, asyncio.IncompleteReadError) as error:
            peer = sessions.get(address)
            wire_bytes = peer.sent_bytes + peer.received_bytes if peer else 0
            observations.setdefault(address, Observation()).record(
                0, perf_counter() - started, wire_bytes, True)
            await retire(address, error, step[0], failure_detail(error, step[0], deadline))
        except asyncio.CancelledError:
            peer = sessions.pop(address, None)
            if peer is not None:
                await peer.close()
            raise
        finally:
            schedule_changed.set()

    async def transfer(address, duplicate=None, *, immediate=False):
        observation = observations.setdefault(address, Observation())
        started = perf_counter()
        peer = sessions.get(address)
        before = peer.sent_bytes + peer.received_bytes if peer else 0
        index = None
        useful_bytes = 0
        failed = False
        transfer_seconds = None
        work = None
        completed = False
        interrupted = False
        # The failure phase separates dead addresses from slow or choking peers.
        step, deadline = ["connect"], None
        try:
            async with asyncio.timeout(piece_timeout) as deadline:
                if peer is None:
                    peer = await open_peer(address, step)
                step[0] = "wait"
                if duplicate is not None:
                    if (duplicate not in remaining or not peer.has_requestable(duplicate)
                            or duplicate not in pieces or pieces[duplicate].invalid):
                        return
                    index = duplicate
                else:
                    while True:
                        want_mask = remaining_mask & ~claimed_mask
                        if not want_mask:
                            return
                        useful_mask = peer.requestable_mask() & want_mask
                        if useful_mask:
                            break
                        await peer.receive()
                    index = pick_piece(useful_mask)
                mark_claimed(index)
                work = pieces.get(index)
                if work is None:
                    work = pieces[index] = new_or_parked(index)
                work.owners.add(address)
                if duplicate is not None:
                    work.raced = True
                    metrics.endgame_transfers += 1
                transfer_started = perf_counter()
                state = ActiveTransfer(index, torrent.piece_size(index), 0, transfer_started)
                active[address] = state
                schedule_changed.set()
                def on_block(received):
                    if hasattr(policy, "record_bytes") and received > state.received:
                        policy.record_bytes(received - state.received)
                    state.received = received
                    state.last_progress = perf_counter()
                    if endgame and len(remaining) <= slots[0]:
                        schedule_changed.set()
                def on_data(offset):
                    if work.raced:
                        for owner in tuple(work.owners):
                            other = sessions.get(owner)
                            if owner != address and other is not None:
                                other.cancel_block(index, offset)
                step[0] = "piece"
                data = await peer.download_piece(index, depth_for(address), on_block=on_block,
                                                  buffer=work, on_data=on_data,
                                                  endgame=duplicate is not None,
                                                  stall_delay=None if immediate else endgame_delay)
                transfer_seconds = perf_counter() - transfer_started
                if work.invalid or index not in remaining or index in committing:
                    return
                step[0] = "verify"
                committing.add(index)
                try:
                    await storage.write_async(index, data)
                except ValueError:
                    metrics.hash_failures += 1
                    work.invalid = True
                    for other_task, owner in tuple(tasks.items()):
                        if owner in work.owners and other_task is not asyncio.current_task():
                            other_task.cancel()
                    if work.raced:
                        isolated.add(index)
                        raise MixedPieceError("mixed-source piece hash mismatch; retrying without endgame")
                    raise ValueError("piece hash mismatch")
                except OSError as error:
                    raise DownloadError(str(error), report()) from error
                finally:
                    committing.discard(index)
                mark_done(index)
                metrics.verified_bytes += len(data)
                completed = True
                # A mixed assembly is not a measured single-peer service sample.
                useful_bytes = len(data) if not work.raced else 0
                if work.raced:
                    metrics.endgame_verified_bytes += len(data)
                for other_task, owner in tuple(tasks.items()):
                    if owner in work.owners and other_task is not asyncio.current_task():
                        other_task.cancel()
                step[0] = "have"
                await server.have(index)
                await peer.send(message(4, index.to_bytes(4, "big")))
                await notify_have(index, exclude=peer)
                if progress is not None:
                    progress(metrics.resumed_bytes + metrics.verified_bytes, torrent.length)
                emit()
        except (OSError, ValueError, asyncio.TimeoutError, asyncio.IncompleteReadError) as error:
            failed = True
            peer = peer or sessions.get(address)  # a failed open_peer registered it
            await retire(address, error, step[0], failure_detail(error, step[0], deadline, index))
        except asyncio.CancelledError:
            interrupted = True
            peer = peer or sessions.get(address)
            raise
        finally:
            if work is not None:
                work.owners.discard(address)
                if not work.owners:
                    unmark_claimed(index)
                    if pieces.pop(index, None) is work:
                        park(index, work)
            if duplicate is not None:
                endgame_pending.discard(duplicate)
            if peer is not None and (interrupted or (work is not None and work.raced)):
                if sessions.get(address) is peer:
                    sessions.pop(address)
                await peer.close()
            wire_bytes = (peer.sent_bytes + peer.received_bytes - before) if peer else 0
            if work is not None and work.raced:
                observation.seconds += perf_counter() - started
                observation.wire_bytes += wire_bytes
                observation.failures += int(failed)
            else:
                observation.record(useful_bytes, perf_counter() - started, wire_bytes, failed)
            active.pop(address, None)
            if useful_bytes and completed and transfer_seconds is not None and hasattr(policy, "observe"):
                update_started = perf_counter()
                policy.observe(address, useful_bytes, transfer_seconds)
                metrics.policy_update_seconds += perf_counter() - update_started
            if hasattr(policy, "attempt_finished"):
                update_started = perf_counter()
                policy.attempt_finished(address, perf_counter() - started)
                metrics.policy_update_seconds += perf_counter() - update_started

    rarity_cache = [0.0, None, None, -1]  # [timestamp, buckets_asc, buckets_desc, session_count]
    extent_pieces = max(4, min(16, (4 * 1024 * 1024) // max(torrent.piece_length, BLOCK_SIZE)))
    extent_unit = (1 << extent_pieces) - 1
    peer_last_piece: dict[object, int] = {}

    def _busy_extents_mask() -> int:
        if not pieces or num_pieces <= extent_pieces:
            return 0
        mask = 0
        seen: set[int] = set()
        for idx in pieces:
            ext = idx // extent_pieces
            if ext not in seen:
                seen.add(ext)
                mask |= extent_unit << (ext * extent_pieces)
        return mask

    def pick_piece(useful_mask: int, *, abundant=False, last_piece: int | None = None,
                   contiguous: bool = False):
        """O(1) bitmask pick via precomputed rarity-bucket masks with locality affinity."""
        now = perf_counter()
        n_sess = len(sessions)
        if rarity_cache[3] != n_sess or now - rarity_cache[0] >= 0.5:
            partial = [s.available_mask for s in sessions.values() if s.available_mask != full_mask]
            if not partial:
                rarity_cache[:] = [now, None, None, n_sess]
            else:
                asc = rarity_buckets(partial, full_mask)
                rarity_cache[:] = [now, asc, asc[::-1], n_sess]
        buckets = rarity_cache[2] if abundant else rarity_cache[1]
        hit = 0
        if buckets is not None:
            for bucket_mask in buckets:
                hit = useful_mask & bucket_mask
                if hit:
                    break
        if not hit:
            hit = useful_mask
        busy_ext = _busy_extents_mask() if (contiguous or abundant) else 0
        index, is_local = _pick_piece_from_mask(
            hit, last_piece=last_piece, contiguous=contiguous,
            busy_extents_mask=busy_ext, extent_pieces=extent_pieces,
            extent_unit=extent_unit)
        if is_local and hasattr(policy, "record_locality_hit"):
            policy.record_locality_hit()
        return index

    def find_stealable_piece(peer, *, address=None, mid_download: bool = False, context=None):
        """Find a single-owner in-progress piece this peer can co-download from the back.

        At tail (`mid_download=False`), ranks pieces with >= 4 unrequested blocks
        by longest predicted remaining ETA so helpers attack the bottleneck first.
        During mid-download (`mid_download=True`), only splits large (>= 512 KiB)
        pieces owned by slow/stalling stragglers when FlowNet predicts a large win.
        """
        req_mask = peer.requestable_mask()
        if not req_mask or not pieces:
            return None
        if mid_download:
            if torrent.piece_length < 512 * 1024 or not hasattr(policy, "should_split_piece"):
                return None
            now = perf_counter()
            best_idx = None
            best_work = None
            best_score = -1.0
            ctx = context
            for idx, work in pieces.items():
                if (idx in isolated or idx in endgame_pending or work.invalid
                        or len(work.owners) != 1 or not (req_mask & (1 << idx))
                        or not (remaining_mask & (1 << idx))):
                    continue
                owner = next(iter(work.owners))
                if owner == address:
                    continue
                piece_size = torrent.piece_size(idx)
                if piece_size < 512 * 1024:
                    continue
                total_blocks = (piece_size + BLOCK_SIZE - 1) // BLOCK_SIZE
                unreq = work.unrequested_count
                unreq_bytes = min(work.missing_bytes, unreq * BLOCK_SIZE)
                if unreq < max(16, total_blocks // 2) or unreq_bytes < max(256 * 1024, piece_size // 2):
                    continue
                if ctx is None:
                    ctx = make_context()
                if not policy.should_split_piece(owner, address, unreq_bytes, piece_size, ctx):
                    continue
                eta = (policy.estimate_piece_eta(owner, work.missing_bytes, now)
                       if hasattr(policy, "estimate_piece_eta") else None)
                score = eta if eta is not None else float(unreq_bytes)
                if score > best_score:
                    best_score = score
                    best_idx = idx
                    best_work = work
            return (best_idx, best_work) if best_work is not None else None

        now = perf_counter()
        has_eta = hasattr(policy, "estimate_piece_eta")
        best_idx = None
        best_work = None
        best_key = (-1.0, 3)
        for idx, work in pieces.items():
            if (idx in isolated or idx in endgame_pending or work.invalid
                    or len(work.owners) != 1 or not (req_mask & (1 << idx))
                    or not (remaining_mask & (1 << idx))):
                continue
            owner = next(iter(work.owners))
            if owner == address:
                continue
            unreq = work.unrequested_count
            if unreq <= 3:
                continue
            eta = policy.estimate_piece_eta(owner, work.missing_bytes, now) if has_eta else None
            key = (eta if eta is not None else 0.0, unreq)
            if key > best_key:
                best_key = key
                best_idx = idx
                best_work = work
        return (best_idx, best_work) if best_work is not None else None

    def make_context():
        want_mask = remaining_mask & ~claimed_mask
        unclaimed_cnt = want_mask.bit_count()
        # Tail planning needs at most `slots` piece sizes, not a full copied
        # bitfield/dictionary for every scheduling decision.
        tail_mask = want_mask if unclaimed_cnt <= slots[0] else 0
        tail_indices = tuple(iter_mask_indices(tail_mask)) if tail_mask else ()
        now = perf_counter()
        busy_now = set(tasks.values()) | {address for address, _ in dialing.values()}
        unexplored = untried.count(retired, busy_now, sessions, retry_at, now)
        return SchedulingContext(
            now, unclaimed_cnt, {i: torrent.piece_size(i) for i in tail_indices},
            tail_availability(sessions, tail_mask) if tail_mask else {},
            active.copy(), slots[0], torrent.piece_length,
            total_pieces=num_pieces, unexplored_count=unexplored,
            max_connections=max_connections,
            avail_counts={p: session.available_mask.bit_count() for p, session in sessions.items()})

    def max_pieces_for(address):
        if not hasattr(policy, "max_pieces_for"):
            return 3
        cap = policy.max_pieces_for(address, make_context())
        if type(cap) is not int:
            raise DownloadError("policy returned a non-integer max_pieces", report())
        return max(1, min(16, cap))

    def idle_ready_peers():
        busy = set(tasks.values()) | {address for address, _ in dialing.values()}
        want_mask = remaining_mask & ~claimed_mask
        now = perf_counter()
        return [p for p, s in sessions.items() if p not in busy and p not in retired
                and retry_at.get(p, 0) <= now and s.handshaken and (s.requestable_mask() & want_mask)]

    async def stream(address):
        """Like transfer(), but keep one connection busy across consecutive pieces.

        Each piece is verified and committed exactly as in transfer(). The policy
        decides before every new claim whether this peer should take more work.
        """
        observation = observations.setdefault(address, Observation())
        started = perf_counter()
        peer = sessions.get(address)
        before = peer.sent_bytes + peer.received_bytes if peer else 0
        owned = {}
        failed = interrupted = raced = False
        step, deadline = ["connect"], None
        mark = [None, 0]  # time and wire bytes at the last completed piece
        claims = [0]
        delivered = [0, 0.0]  # payload bytes this stream, last abandon check time
        abandoned = False

        def release(index):
            work = owned.pop(index, None)
            if work is None:
                return
            work.owners.discard(address)
            if not work.owners:
                unmark_claimed(index)
                if pieces.pop(index, None) is work:
                    park(index, work)

        try:
            async with asyncio.timeout(piece_timeout) as deadline:
                if peer is None:
                    peer = await open_peer(address, step)
                if peer.remote_reqq is not None and hasattr(policy, "set_peer_reqq"):
                    policy.set_peer_reqq(address, peer.remote_reqq)
                step[0] = "wait"
                while True:
                    want_mask = remaining_mask & ~claimed_mask
                    if not want_mask:
                        if find_stealable_piece(peer, address=address) is not None:
                            break
                        return
                    if peer.requestable_mask() & want_mask:
                        break
                    if find_stealable_piece(peer, address=address) is not None:
                        break
                    await peer.receive()
                state = ActiveTransfer(-1, 0, 0, perf_counter())
                active[address] = state
                mark[0], mark[1] = perf_counter(), peer.sent_bytes + peer.received_bytes
                mark_start = mark[0]
                if hasattr(policy, "stream_started"):
                    policy.stream_started(address, make_context())

                pending_commits: list[asyncio.Task] = []
                commit_error: list[BaseException | None] = [None]
                inflight_native = [0]
                native_write_cap = max(4, min(16, (32 * 1024 * 1024) // max(torrent.piece_length, 16384)))
                native_idle = asyncio.Event()
                native_idle.set()
                native_slot = asyncio.Event()
                native_slot.set()
                native_meta: dict[int, tuple] = {}

                def _reap_done_commits():
                    if commit_error[0] is not None:
                        err = commit_error[0]
                        commit_error[0] = None
                        raise err
                    while pending_commits and pending_commits[0].done():
                        task = pending_commits.pop(0)
                        exc = task.exception()
                        if exc is not None:
                            raise exc

                def _on_native_write_done(index, rc):
                    inflight_native[0] -= 1
                    if inflight_native[0] < native_write_cap:
                        native_slot.set()
                    if inflight_native[0] == 0:
                        native_idle.set()
                    meta = native_meta.pop(index, None)
                    if meta is None:
                        return
                    work, data_len = meta
                    committing.discard(index)
                    if rc == 0:
                        mark_done(index)
                        metrics.verified_bytes += data_len
                        for other_task, owner in tuple(tasks.items()):
                            if owner in work.owners and other_task is not asyncio.current_task():
                                other_task.cancel()
                        pieces.pop(index, None)
                        unmark_claimed(index)
                        recycle_piece_buffer(work)
                        now = perf_counter()
                        wire = peer.sent_bytes + peer.received_bytes
                        observation.record(data_len, now - mark[0], wire - mark[1])
                        if hasattr(policy, "update_context_scalars"):
                            policy.update_context_scalars(
                                address, len(active), (remaining_mask & ~claimed_mask).bit_count(),
                                num_pieces, peer.available_mask.bit_count())
                        if hasattr(policy, "observe"):
                            update_started = perf_counter()
                            policy.observe(address, data_len, now - mark[0])
                            metrics.policy_update_seconds += perf_counter() - update_started
                        mark[0], mark[1] = now, wire
                        if deadline is not None:
                            deadline.reschedule(asyncio.get_running_loop().time() + piece_timeout)
                        if server.peers:
                            asyncio.create_task(server.have(index))
                        if not peer.writer.is_closing():
                            try:
                                peer.advertise_have_nowait(index)
                            except Exception:
                                pass
                        notify_have_nowait(index, exclude=peer)
                        if progress is not None:
                            progress(metrics.resumed_bytes + metrics.verified_bytes, torrent.length)
                        emit()
                        schedule_changed.set()
                    elif rc == 1:
                        metrics.hash_failures += 1
                        work.invalid = True
                        for other_task, owner in tuple(tasks.items()):
                            if owner in work.owners and other_task is not asyncio.current_task():
                                other_task.cancel()
                        pieces.pop(index, None)
                        unmark_claimed(index)
                        schedule_changed.set()
                        if commit_error[0] is None:
                            commit_error[0] = ValueError("piece hash mismatch")
                    else:
                        pieces.pop(index, None)
                        unmark_claimed(index)
                        schedule_changed.set()
                        if commit_error[0] is None:
                            from . import native as _native
                            commit_error[0] = DownloadError(str(_native.error_for(rc)), report())

                def claim():
                    _reap_done_commits()
                    want_mask = remaining_mask & ~claimed_mask
                    ctx = None
                    # The scheduler chose this peer for the first piece; later
                    # pieces need the policy's consent. Far from the tail with
                    # nothing idle or unexplored waiting, FlowNetPolicy accepts
                    # immediately without reading the context, so skip building
                    # one there. Any policy that overrides these methods (or a
                    # fast method) still gets a full SchedulingContext.
                    if claims[0]:
                        fast = None
                        if (_uses_base_method(policy, "continue_stream", FlowNetPolicy)
                                and _uses_base_method(policy, "continue_stream_fast", FlowNetPolicy)):
                            unclaimed_cnt = want_mask.bit_count()
                            if unclaimed_cnt > max(4, 2 * slots[0]):
                                busy_now = set(tasks.values()) | {p for p, _ in dialing.values()}
                                now = perf_counter()
                                idle = any(
                                    p not in busy_now and p not in retired
                                    and retry_at.get(p, 0) <= now and s.handshaken
                                    and (s.requestable_mask() & want_mask)
                                    for p, s in sessions.items())
                                if not idle and not untried.any(retired, busy_now, sessions, retry_at, now):
                                    in_flight = sum(max(0, a.size - a.received) for a in active.values())
                                    fast = policy.continue_stream_fast(
                                        address, unclaimed_cnt, slots[0], False, 0,
                                        max_connections, unclaimed_cnt * torrent.piece_length + in_flight)
                        if fast is None:
                            ctx = make_context()
                            if not policy.continue_stream(address, ctx, idle_ready_peers()):
                                return None
                    useful_mask = peer.requestable_mask() & want_mask
                    if useful_mask:
                        if torrent.piece_length >= 512 * 1024 and pieces and hasattr(policy, "should_split_piece"):
                            mid_steal = find_stealable_piece(
                                peer, address=address, mid_download=True, context=ctx)
                            if mid_steal is not None:
                                index, work = mid_steal
                                if index not in owned:
                                    work.owners.add(address)
                                    work.raced = True
                                    owned[index] = work
                                    claims[0] += 1
                                    if hasattr(policy, "record_mid_split"):
                                        policy.record_mid_split()
                                    if state.index < 0 or state.index not in owned:
                                        state.index, state.size, state.received = (
                                            index, torrent.piece_size(index), work.received_bytes)
                                    schedule_changed.set()
                                    return index, work, True
                        if not hasattr(policy, "prefer_abundant"):
                            abundant = False
                        elif (_uses_base_method(policy, "prefer_abundant", FlowNetPolicy)
                              and _uses_base_method(policy, "prefer_abundant_fast", FlowNetPolicy)):
                            abundant = bool(policy.prefer_abundant_fast(address))
                        else:
                            if ctx is None:
                                ctx = make_context()
                            abundant = bool(policy.prefer_abundant(address, ctx))
                        if not hasattr(policy, "prefer_contiguous"):
                            contiguous = False
                        elif (_uses_base_method(policy, "prefer_contiguous", FlowNetPolicy)
                              and _uses_base_method(policy, "prefer_contiguous_fast", FlowNetPolicy)):
                            contiguous = bool(policy.prefer_contiguous_fast(address))
                        else:
                            if ctx is None:
                                ctx = make_context()
                            contiguous = bool(policy.prefer_contiguous(address, ctx))
                        if sequential:
                            index = (useful_mask & -useful_mask).bit_length() - 1
                        else:
                            index = pick_piece(
                                useful_mask, abundant=abundant,
                                last_piece=peer_last_piece.get(address),
                                contiguous=contiguous)
                        peer_last_piece[address] = index
                        mark_claimed(index)
                        work = pieces[index] = new_or_parked(index)
                        work.owners.add(address)
                        owned[index] = work
                        claims[0] += 1
                        if state.index < 0 or state.index not in owned:
                            state.index, state.size, state.received = index, torrent.piece_size(index), work.received_bytes
                        schedule_changed.set()
                        return index, work
                    # No unclaimed piece available for this peer: co-download unrequested
                    # blocks from the back of an in-progress piece (zero duplicate payload).
                    steal = find_stealable_piece(peer, address=address)
                    if steal is None:
                        return None
                    index, work = steal
                    if index in owned:
                        return None
                    work.owners.add(address)
                    work.raced = True
                    owned[index] = work
                    claims[0] += 1
                    if state.index < 0 or state.index not in owned:
                        state.index, state.size, state.received = index, torrent.piece_size(index), work.received_bytes
                    schedule_changed.set()
                    return index, work, True

                abandon_min = getattr(policy, "abandon_min_elapsed", 1.0)
                abandon_step = getattr(policy, "abandon_interval", 0.5)

                def on_telemetry(index, size, rtt, inflight, now):
                    policy.record_telemetry(address, index, size, rtt, inflight, now,
                                            torrent.piece_size(index))

                def on_block(index, size):
                    _reap_done_commits()
                    if hasattr(policy, "record_bytes"):
                        policy.record_bytes(size)
                    if index < 0:
                        work = owned.get(state.index)
                        if work is not None:
                            state.received = work.received_bytes
                    elif index == state.index:
                        state.received += size
                        if state.size:
                            state.received = min(state.size, state.received)
                    now = state.last_progress = perf_counter()
                    delivered[0] += size
                    if endgame and len(remaining) <= slots[0]:
                        schedule_changed.set()
                    elapsed = now - mark_start
                    if hasattr(policy, "abandon") and elapsed >= abandon_min and now - delivered[1] >= abandon_step:
                        delivered[1] = now
                        if policy.abandon(address, delivered[0] / elapsed, make_context(), idle_ready_peers()):
                            raise StreamAbandoned()

                def on_link_stats(stats, now):
                    policy.record_telemetry_stats(address, stats, now)

                def on_data(index, offset):
                    work = owned.get(index)
                    if work is not None and work.raced:
                        for owner in tuple(work.owners):
                            other = sessions.get(owner)
                            if owner != address and other is not None:
                                other.cancel_block(index, offset)

                async def _commit_piece(index, work, data):
                    nonlocal raced
                    try:
                        await storage.write_async(index, data)
                    except ValueError as err:
                        metrics.hash_failures += 1
                        work.invalid = True
                        for other_task, owner in tuple(tasks.items()):
                            if owner in work.owners and other_task is not asyncio.current_task():
                                other_task.cancel()
                        pieces.pop(index, None)
                        committing.discard(index)
                        unmark_claimed(index)
                        schedule_changed.set()
                        if work.raced:
                            raced = True
                            isolated.add(index)
                            wrapped = MixedPieceError("mixed-source piece hash mismatch; retrying without endgame")
                            if commit_error[0] is None:
                                commit_error[0] = wrapped
                            raise wrapped from err
                        wrapped = ValueError("piece hash mismatch")
                        if commit_error[0] is None:
                            commit_error[0] = wrapped
                        raise wrapped from err
                    except OSError as error:
                        pieces.pop(index, None)
                        committing.discard(index)
                        unmark_claimed(index)
                        schedule_changed.set()
                        wrapped = DownloadError(str(error), report())
                        if commit_error[0] is None:
                            commit_error[0] = wrapped
                        raise wrapped from error
                    finally:
                        committing.discard(index)
                    mark_done(index)
                    if dl_limiter is not None and dl_limiter.enabled:
                        await dl_limiter.acquire(len(data))
                    metrics.verified_bytes += len(data)
                    if work.raced:
                        raced = True
                        metrics.endgame_verified_bytes += len(data)
                    for other_task, owner in tuple(tasks.items()):
                        if owner in work.owners and other_task is not asyncio.current_task():
                            other_task.cancel()
                    pieces.pop(index, None)
                    unmark_claimed(index)
                    if not work.raced:
                        recycle_piece_buffer(work)
                    now = perf_counter()
                    wire = peer.sent_bytes + peer.received_bytes
                    if not work.raced:
                        # Back-to-back pieces overlap, so the interval between
                        # completions is this connection's real delivery time.
                        observation.record(len(data), now - mark[0], wire - mark[1])
                        if hasattr(policy, "update_context_scalars"):
                            policy.update_context_scalars(
                                address, len(active), (remaining_mask & ~claimed_mask).bit_count(),
                                num_pieces, peer.available_mask.bit_count())
                        if hasattr(policy, "observe"):
                            update_started = perf_counter()
                            policy.observe(address, len(data), now - mark[0])
                            metrics.policy_update_seconds += perf_counter() - update_started
                    mark[0], mark[1] = now, wire
                    deadline.reschedule(asyncio.get_running_loop().time() + piece_timeout)
                    await server.have(index)
                    if not peer.writer.is_closing():
                        try:
                            if peer.advertise_have_nowait(index):
                                await peer.drain()
                        except Exception:
                            pass
                    await notify_have(index, exclude=peer)
                    if progress is not None:
                        progress(metrics.resumed_bytes + metrics.verified_bytes, torrent.length)
                    emit()
                    schedule_changed.set()

                async def on_piece(index, data):
                    _reap_done_commits()
                    work = owned.get(index)
                    if work is None or work.invalid or index not in remaining or index in committing:
                        release(index)
                        return
                    owned.pop(index, None)
                    work.owners.discard(address)
                    committing.add(index)
                    if owned:
                        head = next(iter(owned))
                        state.index, state.size = head, torrent.piece_size(head)
                        state.received = owned[head].received_bytes
                    else:
                        state.index = -1
                    if work.raced:
                        step[0] = "verify"
                        await _commit_piece(index, work, data)
                        step[0] = "piece"
                        return
                    if storage.native_store is not None:
                        while inflight_native[0] >= native_write_cap:
                            native_slot.clear()
                            await native_slot.wait()
                            _reap_done_commits()
                        inflight_native[0] += 1
                        native_idle.clear()
                        native_meta[index] = (work, len(data))
                        prehashed = (
                            bytes(work.state.digest)
                            if (hasattr(work, "state") and work.state.sha_done == 1 and not work.raced)
                            else None
                        )
                        try:
                            storage.submit_native_write(
                                index, data, _on_native_write_done,
                                prehashed_digest=prehashed,
                            )
                        except OSError as error:
                            inflight_native[0] -= 1
                            if inflight_native[0] < 4:
                                native_slot.set()
                            if inflight_native[0] == 0:
                                native_idle.set()
                            native_meta.pop(index, None)
                            committing.discard(index)
                            pieces.pop(index, None)
                            unmark_claimed(index)
                            raise DownloadError(str(error), report()) from error
                        return
                    while len(pending_commits) >= 4:
                        await pending_commits.pop(0)
                    pending_commits.append(asyncio.create_task(_commit_piece(index, work, data)))

                step[0] = "piece"
                try:
                    await peer.download_stream(
                        claim, lambda: depth_for(address), on_piece,
                        on_block=on_block, on_data=on_data,
                        on_telemetry=on_telemetry if hasattr(policy, "record_telemetry") else None,
                        on_link_stats=on_link_stats if hasattr(policy, "record_telemetry_stats") else None,
                        on_release=release,
                        max_pieces=(lambda: max_pieces_for(address)) if hasattr(policy, "max_pieces_for") else 3)
                    while pending_commits:
                        await pending_commits.pop(0)
                    if inflight_native[0] > 0:
                        await native_idle.wait()
                    if commit_error[0] is not None:
                        err = commit_error[0]
                        commit_error[0] = None
                        raise err
                finally:
                    if pending_commits:
                        await asyncio.gather(*pending_commits, return_exceptions=True)
                        pending_commits.clear()
                    if inflight_native[0] > 0:
                        await native_idle.wait()
        except (OSError, ValueError, asyncio.TimeoutError, asyncio.IncompleteReadError) as error:
            failed = True
            peer = peer or sessions.get(address)
            index = next(iter(owned), None)
            await retire(address, error, step[0], failure_detail(error, step[0], deadline, index))
        except StreamAbandoned:
            # Not a peer failure. Learn its measured rate so it is not picked
            # again soon; close the session, since cancelled blocks may still arrive.
            abandoned = True
            elapsed = perf_counter() - mark_start
            if hasattr(policy, "observe_abandon"):
                policy.observe_abandon(address, delivered[0], elapsed)
            elif delivered[0] and elapsed > 0 and hasattr(policy, "observe"):
                policy.observe(address, delivered[0], elapsed)
        except asyncio.CancelledError:
            current = asyncio.current_task()
            if current in stalled_tasks:
                stalled_tasks.discard(current)
                abandoned = True
                elapsed = perf_counter() - mark_start
                if hasattr(policy, "observe_abandon"):
                    policy.observe_abandon(address, delivered[0], elapsed, stalled=True)
            elif current in evicted_tasks:
                evicted_tasks.discard(current)
                abandoned = True
                elapsed = perf_counter() - mark_start
                if hasattr(policy, "observe_abandon"):
                    policy.observe_abandon(address, delivered[0], elapsed, stalled=False)
            else:
                interrupted = True
                peer = peer or sessions.get(address)
                raise
        finally:
            for index in tuple(owned):
                release(index)
            if peer is not None and (interrupted or raced or abandoned):
                if sessions.get(address) is peer:
                    sessions.pop(address)
                await peer.close()
            if peer is not None and (failed or mark[0] is None):
                now_wire = peer.sent_bytes + peer.received_bytes
                since = mark[0] if mark[0] is not None else started
                base = mark[1] if mark[0] is not None else before
                observation.record(0, perf_counter() - since, now_wire - base, failed)
            elif peer is None:
                observation.record(0, perf_counter() - started, 0, failed)
            active.pop(address, None)
            if hasattr(policy, "attempt_finished"):
                policy.attempt_finished(address, perf_counter() - started)

    install_reset_filter()
    try:
        storage = Storage(torrent, output, resume=resume)
        target_pieces = wanted_pieces if wanted_pieces is not None else set(range(num_pieces))
        remaining = target_pieces - storage.verified
        verified_mask = 0
        for v_idx in storage.verified:
            verified_mask |= 1 << v_idx
        target_mask = full_mask if wanted_pieces is None else 0
        if wanted_pieces is not None:
            for w_idx in wanted_pieces:
                target_mask |= 1 << w_idx
        remaining_mask = target_mask & ~verified_mask
        metrics.resumed_bytes = sum(torrent.piece_size(i) for i in storage.verified)
        server_enc = "auto" if encryption in ("auto", "prefer") else encryption
        server = SeedServer(torrent, storage, metrics=metrics, peer_id=peer_id,
                            timeout=timeout, max_clients=max_connections, pex_factory=make_pex,
                            encryption=server_enc, enable_utp=(transport != "tcp"), ipv6=ipv6,
                            upload_limiter=ul_limiter)
        port = await server.start(listen_host, listen_port)
        local_port = port
        if transport in ("auto", "utp"):
            utp_endpoint = UtpEndpoint(max_connections=max_connections)
            wildcard = listen_host in ("", "::", None)
            await utp_endpoint.start(
                ("::" if ipv6 else "0.0.0.0") if wildcard else listen_host, 0)
        local_only = (
            bool(peers)
            and all(_is_loopback_addr(address) for address in peers)
            and not tracker_urls
            and not use_dht
        )
        if port_mapping and not loopback_host(listen_host) and not local_only:
            def mapped(mapping):
                nonlocal port
                port = mapping.external_port
                if discovery is not None:
                    discovery.port = port
            mapper = PortMapper(port, on_mapped=mapped)
            mapper.start()
        if use_pex and not torrent.private:
            pex_task = asyncio.create_task(refresh_pex())
        choke_task = asyncio.create_task(refresh_chokes())
        if remaining and use_dht and not torrent.private:
            def found_peers(addresses):
                for address in addresses:
                    if address not in known and len(peers) < 500 and family_allowed(address):
                        add_peer(address, "dht")
                        schedule_changed.set()
            discovery = DhtDiscovery(torrent, port, metrics, bootstrap=dht_bootstrap,
                                     timeout=min(timeout, 15.0), on_peers=found_peers,
                                     bind_host=listen_host, cache=dht_cache,
                                     families=None if ipv6 else (4,))
            discovery.start()
        if remaining and use_lsd and not torrent.private and not (local_only and not lsd_options):
            def lsd_peers(addresses):
                for address in addresses:
                    if address not in known and len(peers) < 500 and family_allowed(address):
                        add_peer(address, "lsd")
                        metrics.lsd_peers += 1
                        schedule_changed.set()
            # Announce the local listen port: LAN peers reach us directly,
            # not through a router mapping.
            lsd_interface = None if listen_host in ("", "0.0.0.0", "::") or ":" in listen_host else listen_host
            lsd = LsdDiscovery(torrent, local_port, metrics, on_peers=lsd_peers,
                               interface=lsd_interface, **(lsd_options or {}))
            lsd.start()
        if remaining and tracker_urls:
            tracker_task = asyncio.create_task(run_trackers())
        else:
            trackers_initial_done.set()
        if remaining and use_webseeds and not torrent.private and getattr(torrent, "webseeds", ()):
            for url in torrent.webseeds[:2]:
                webseed_tasks.append(asyncio.create_task(webseed_worker(url)))
        emit()

        def candidates_for(busy):
            now = perf_counter()
            return [p for p in peers if p not in retired and p not in busy
                    and retry_at.get(p, 0) <= now]

        def open_connections(busy):
            return len(sessions) + sum(p not in sessions for p in busy)

        async def make_room(address, busy):
            if address not in sessions and open_connections(busy) >= max_connections:
                victim = next((p for p in sessions if p not in busy), None)
                if victim is None:
                    return False
                await sessions.pop(victim).close()
            return True

        last_active_evict_check = 0.0
        while remaining:
            emit()
            busy = set(tasks.values()) | {address for address, _ in dialing.values()}
            deferred = False
            dial_wait = None
            if remaining_mask & ~claimed_mask:
                half_open = sum(step[0] != "unchoke" for _, step in dialing.values())
                dial_limit = DIAL_AHEAD
                if hasattr(policy, "dial_concurrency"):
                    dial_limit = max(1, min(max_connections, int(policy.dial_concurrency(max_connections))))
                if half_open < dial_limit:
                    dial_list = candidates_for(busy)
                    if hasattr(policy, "evict_idle"):
                        unexplored = [p for p in dial_list if p not in sessions and p not in observations]
                        can_dial = open_connections(busy) < max_connections
                        idle_connected = [p for p in sessions if p not in busy] if not can_dial else []
                        if unexplored and (can_dial or idle_connected):
                            if hasattr(policy, "rank_dial_candidates") and len(unexplored) > 1:
                                unexplored = policy.rank_dial_candidates(unexplored, peer_sources, pex_referrers)
                            while (unexplored and half_open < dial_limit
                                   and open_connections(busy) >= max_connections):
                                idle_connected = [p for p in sessions if p not in busy]
                                if not idle_connected:
                                    break
                                victim = policy.evict_idle(idle_connected, make_context(), len(unexplored))
                                if victim not in idle_connected:
                                    break
                                await sessions.pop(victim).close()
                        if (unexplored and open_connections(busy) >= max_connections
                                and hasattr(policy, "evict_active") and tasks):
                            now_ev = perf_counter()
                            if now_ev - last_active_evict_check >= 2.0:
                                last_active_evict_check = now_ev
                                active_list = [owner for t, owner in tasks.items()
                                               if t not in stalled_tasks and t not in evicted_tasks]
                                victim = policy.evict_active(active_list, make_context(), len(unexplored))
                                if victim is not None:
                                    v_task = next((t for t, owner in tasks.items() if owner == victim), None)
                                    if v_task is not None:
                                        evicted_tasks.add(v_task)
                                        v_task.cancel()
                        # Prioritize never-tried addresses ahead of previously evicted peers.
                        seen_rest = [p for p in dial_list if p in sessions or p in observations]
                        dial_list = unexplored + seen_rest
                    now_dial = perf_counter()
                    for address in dial_list:
                        if half_open >= dial_limit or open_connections(busy) >= max_connections:
                            break
                        if address not in sessions:
                            if not dial_pacer.take(address, now_dial):
                                dial_wait = dial_pacer.wait_time(now_dial)
                                break
                            step = ["connect"]
                            dialing[asyncio.create_task(dial(address, step))] = (address, step)
                            busy.add(address)
                            half_open += 1
            update_slots()
            while len(tasks) < slots[0] and (remaining_mask & ~claimed_mask):
                want_mask = remaining_mask & ~claimed_mask
                candidates = candidates_for(busy)
                if not candidates:
                    break
                # Offer the policy connected, unchoked peers with wanted pieces.
                # While dials are pending, a slot never waits on a dead address.
                ready = [p for p in candidates if p in sessions and sessions[p].handshaken
                         and (sessions[p].requestable_mask() & want_mask)]
                if ready:
                    candidates = ready
                elif dialing:
                    break
                useful_candidates = [p for p in candidates if p not in sessions
                                     or (sessions[p].requestable_mask() & want_mask)]
                if useful_candidates:
                    candidates = useful_candidates
                started = perf_counter()
                if hasattr(policy, "choose_with_context"):
                    address = policy.choose_with_context(candidates, observations, make_context())
                else:
                    address = policy.choose(candidates, observations)
                metrics.policy_seconds += perf_counter() - started
                if address is None and tasks:
                    metrics.policy_deferrals += 1
                    deferred = True
                    break
                if address not in candidates:
                    raise ValueError("policy selected an ineligible peer")
                if not await make_room(address, busy):
                    break
                task = asyncio.create_task(stream(address) if getattr(policy, "stream", False)
                                           else transfer(address))
                tasks[task] = address
                busy.add(address)

            # Sub-piece co-downloading: when all pieces are claimed (or idle ready peers
            # have no unclaimed work), let fast connected peers steal unrequested blocks
            # from the back of single-owner in-progress pieces (zero duplicate bytes).
            if getattr(policy, "stream", False) and len(tasks) < slots[0] and not (remaining_mask & ~claimed_mask):
                while len(tasks) < slots[0]:
                    stealers = [p for p in candidates_for(busy)
                                if p in sessions and sessions[p].handshaken
                                and find_stealable_piece(sessions[p], address=p) is not None]
                    if not stealers:
                        break
                    started = perf_counter()
                    address = policy.choose(stealers, observations)
                    metrics.policy_seconds += perf_counter() - started
                    if address not in stealers:
                        break
                    task = asyncio.create_task(stream(address))
                    tasks[task] = address
                    busy.add(address)

            tail_wait = None
            # Tail silence watchdog: if every remaining piece is claimed and a
            # peer goes silent while healthy peers can take over, cancel it
            # cleanly instead of waiting out the full socket I/O timeout.
            if (hasattr(policy, "stall_timeout") and getattr(policy, "stream", False)
                    and not (remaining_mask & ~claimed_mask) and len(remaining) <= slots[0]):
                now = perf_counter()
                idle_tail = [p for p, s in sessions.items() if p not in busy and p not in retired
                             and retry_at.get(p, 0) <= now and s.handshaken and (s.requestable_mask() & remaining_mask)]
                ctx_tail = make_context()
                for task, owner in tuple(tasks.items()):
                    if task in stalled_tasks:
                        continue
                    state = active.get(owner)
                    if state is None:
                        continue
                    limit = policy.stall_timeout(owner, ctx_tail, idle_tail)
                    if limit is None:
                        continue
                    wait_left = limit - (now - state.last_progress)
                    if wait_left <= 0:
                        stalled_tasks.add(task)
                        task.cancel()
                        break
                    tail_wait = wait_left if tail_wait is None else min(tail_wait, wait_left)

            # Spare transfer slots can rescue a slow or stalled tail without
            # adding piece buffers. At most two owners share any one assembly.
            final_tail = len(remaining) <= 4
            helper_cap = min(max_connections, slots[0] + (4 if final_tail else 1))
            if (endgame and endgame_reserved < endgame_budget and not (remaining_mask & ~claimed_mask)
                    and len(remaining) <= slots[0] and len(tasks) < helper_cap):
                for index, work in tuple(pieces.items()):
                    if len(tasks) >= helper_cap:
                        break
                    if (index not in remaining or index in isolated or index in endgame_pending
                            or len(work.owners) != 1 or work.invalid or not work.missing_bytes
                            or work.missing_bytes > endgame_budget - endgame_reserved):
                        continue
                    owner = next(iter(work.owners))
                    state = active.get(owner)
                    if state is None:
                        continue
                    candidates = [p for p in candidates_for(busy) if p not in sessions
                                  or sessions[p].has_requestable(index)]
                    if not candidates:
                        continue
                    ready_helpers = [p for p in candidates if p in sessions and sessions[p].handshaken]
                    if ready_helpers:
                        candidates = ready_helpers
                    started = perf_counter()
                    address = policy.choose(candidates, observations)
                    metrics.policy_seconds += perf_counter() - started
                    if address not in candidates:
                        raise ValueError("policy selected an ineligible endgame peer")
                    # Predictive endgame: when FlowNet predicts the ready helper
                    # will cut piece ETA in half (or the owner has high hazard),
                    # race immediately without waiting out the silence delay.
                    predictive = (
                        bool(ready_helpers)
                        and hasattr(policy, "should_race_endgame")
                        and policy.should_race_endgame(owner, address, work.missing_bytes, make_context())
                    )
                    if not predictive:
                        eff_delay = min(endgame_delay, 0.25) if (final_tail and ready_helpers) else endgame_delay
                        delay = eff_delay - (perf_counter() - state.last_progress)
                        if delay > 0:
                            tail_wait = delay if tail_wait is None else min(tail_wait, delay)
                            continue
                    if not await make_room(address, busy):
                        continue
                    endgame_reserved += work.missing_bytes
                    endgame_pending.add(index)
                    task = asyncio.create_task(transfer(address, index, immediate=predictive))
                    tasks[task] = address
                    busy.add(address)
                    if not final_tail:
                        break

            waits = [at - perf_counter() for p, at in retry_at.items()
                     if p not in busy and p not in retired and at > perf_counter()]
            if dial_wait is not None:
                waits.append(dial_wait)
            if tail_wait is not None:
                waits.append(tail_wait)
            if deferred:
                waits.append(0.05)
            wait_timeout = max(0.001, min(waits)) if waits else None
            if not tasks and not dialing:
                trackers_pending = tracker_task is not None and not trackers_initial_done.is_set()
                dht_pending = discovery is not None and not discovery.first_done.is_set()
                lsd_pending = lsd is not None and not lsd.first_done.is_set()
                webseeds_alive = any(not t.done() for t in webseed_tasks)
                if waits or trackers_pending or dht_pending or lsd_pending or webseeds_alive:
                    waiters = [asyncio.create_task(schedule_changed.wait())]
                    sources = [source for source in (discovery, lsd) if source is not None]
                    waiters.extend(asyncio.create_task(source.changed.wait()) for source in sources)
                    try:
                        done_w, _ = await asyncio.wait(
                            waiters, return_when=asyncio.FIRST_COMPLETED, timeout=wait_timeout,
                        )
                        if waiters[0] in done_w:
                            schedule_changed.clear()
                        for source, waiter in zip(sources, waiters[1:]):
                            if waiter in done_w:
                                source.changed.clear()
                    finally:
                        for w in waiters:
                            w.cancel()
                        await asyncio.gather(*waiters, return_exceptions=True)
                    continue
                raise ConnectionError("no usable peers remain; partial download can be resumed")
            # New discovery results can fill free slots while existing peers
            # are still connecting or stalled. Drain the event waiter on every
            # exit so cancellation never leaves an orphan task behind.
            wake = asyncio.create_task(discovery.changed.wait()) if discovery else None
            progress_wake = asyncio.create_task(schedule_changed.wait())
            try:
                waiting = set(tasks) | set(dialing)
                if wake is not None:
                    waiting.add(wake)
                if progress_wake is not None:
                    waiting.add(progress_wake)
                done, _ = await asyncio.wait(waiting, return_when=asyncio.FIRST_COMPLETED,
                                             timeout=wait_timeout)
                if wake in done:
                    discovery.changed.clear()
                    done.remove(wake)
                if progress_wake in done:
                    schedule_changed.clear()
                    done.remove(progress_wake)
            finally:
                waiters = [t for t in (wake, progress_wake) if t is not None]
                for waiter in waiters:
                    waiter.cancel()
                await asyncio.gather(*waiters, return_exceptions=True)
            for task in done:
                if dialing.pop(task, None) is None:
                    del tasks[task]
                if not task.cancelled():  # Verified winners cancel their sibling requests.
                    task.result()
        for task in (*tasks, *dialing, *webseed_tasks):
            task.cancel()
        await asyncio.gather(*tasks, *dialing, *webseed_tasks, return_exceptions=True)
        tasks.clear()
        dialing.clear()
        webseed_tasks.clear()
        if discovery is not None:
            await discovery.close()
        if lsd is not None:
            await lsd.close()
        await server.close()
        await storage.publish_async(wanted=wanted_pieces)
        if hasattr(policy, "finish"):
            policy.finish()
        result = report(complete=True)
        if wanted_pieces is not None:
            result["selected_files"] = len(set(selected_files))
            result["wanted_pieces"] = len(wanted_pieces)
        emit(status="complete")
        if started_trackers:
            to_notify = tuple(started_trackers)
            started_trackers.clear()
            await asyncio.gather(*(tracker_update(url, "completed", announce_timeout=1.5) for url in to_notify))
        return result
    except (OSError, ValueError, ConnectionError) as error:
        emit(status="error", error=str(error))
        raise DownloadError(str(error), report()) from error
    except asyncio.CancelledError:
        emit(status="cancelled")
        raise
    finally:
        if discovery is not None:
            await discovery.close()
        if lsd is not None:
            await lsd.close()
        if tracker_task is not None:
            tracker_task.cancel()
            await asyncio.gather(tracker_task, return_exceptions=True)
        if pex_task is not None:
            pex_task.cancel()
            await asyncio.gather(pex_task, return_exceptions=True)
        if choke_task is not None:
            choke_task.cancel()
            await asyncio.gather(choke_task, return_exceptions=True)
        for task in (*tasks, *dialing, *webseed_tasks):
            task.cancel()
        await asyncio.gather(*tasks, *dialing, *webseed_tasks, return_exceptions=True)
        if server is not None:
            await server.close()
        if mapper is not None:
            await mapper.close()
        await asyncio.gather(*(peer.close() for peer in sessions.values()))
        if warm_peers:
            await asyncio.gather(*(wp.close() for wp in tuple(warm_peers.values())),
                                 return_exceptions=True)
            warm_peers.clear()
        if utp_endpoint is not None:
            await utp_endpoint.close()
        if storage is not None:
            storage.close()
        if started_trackers:
            await asyncio.gather(*(tracker_update(url, "stopped", announce_timeout=1.0) for url in tuple(started_trackers)))
