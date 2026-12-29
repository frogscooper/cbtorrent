"""Bounded, session-scoped BEP 5 discovery and announcement, IPv4 and IPv6.

Compact contact helpers build on the earlier pair/dht-bep5 prototype. Only
matched replies enter the routing table; referrals stay in a lookup shortlist.
No public network is used unless a caller explicitly starts discovery.

IPv6 follows BEP 32: a separate node, socket, and routing table per address
family. An IPv6 node exchanges 38-byte `nodes6` contacts and 18-byte peer
values; the two DHTs never mix contacts.
"""
import asyncio
import hmac
import ipaddress
import math
import os
import socket
from dataclasses import dataclass
from time import monotonic

from .bencode import decode, encode
from .diagnostics import describe_error
from .metrics import Metrics

K, ALPHA = 8, 3
# A query unanswered after SLOW_QUERY seconds stops holding one of the ALPHA
# lookup slots (its late reply still counts); at most MAX_IN_FLIGHT overlap.
SLOW_QUERY, MAX_IN_FLIGHT = 1.0, 8
# Sent packets stay under 1200 bytes. Replies from nodes holding many peers can
# be larger, so accept one unfragmented Ethernet-sized datagram (plus slack).
MAX_PACKET, MAX_DATAGRAM = 1200, 2048
MAX_CANDIDATES, MAX_QUERIES, MAX_PEERS = 64, 32, 200
MAX_HASHES, PEERS_PER_HASH = 128, 50
MAX_ERRORS, MAX_QUERY_ERRORS = 20, 8
NODE_TTL, PEER_TTL, TOKEN_PERIOD = 900, 1800, 300
REFRESH_SECONDS, RETRY_SECONDS = 300, 60
# Opening the UDP socket is local work, not a network round trip, so it gets
# its own limit. Reusing query_timeout made a tiny query timeout fail start()
# on slower event loops such as the Windows Proactor loop.
BIND_TIMEOUT = 5.0
DEFAULT_BOOTSTRAP = (("dht.transmissionbt.com", 6881), ("router.bittorrent.com", 6881),
                     ("router.utorrent.com", 6881), ("dht.libtorrent.org", 25401))


def identity(value):
    if not isinstance(value, bytes) or len(value) != 20:
        raise ValueError("DHT identity must be 20 bytes")
    return value


def endpoint(host, port, family=4):
    """Validate a DHT contact address of one family; return (host, port)."""
    if family == 4:
        address = ipaddress.IPv4Address(host)
        if (address.is_unspecified or address.is_multicast or int(address) == 0xffffffff
                or type(port) is not int or not 1 <= port <= 65535):
            raise ValueError("invalid IPv4 DHT endpoint")
        return str(address), port
    if family != 6:
        raise ValueError("DHT address family must be 4 or 6")
    if not isinstance(host, str) or "%" in host:
        raise ValueError("invalid IPv6 DHT endpoint")  # scoped (link-local) addresses
    address = ipaddress.IPv6Address(host)
    if (address.is_unspecified or address.is_multicast or address.ipv4_mapped is not None
            or address.is_link_local or type(port) is not int or not 1 <= port <= 65535):
        raise ValueError("invalid IPv6 DHT endpoint")
    return str(address), port


def endpoint_family(host):
    """4 or 6 for an IP literal; ValueError otherwise."""
    return ipaddress.ip_address(host).version


def format_endpoint(address):
    host, port = address
    return f"[{host}]:{port}" if ":" in host else f"{host}:{port}"


def xor_distance(a, b):
    return int.from_bytes(identity(a), "big") ^ int.from_bytes(identity(b), "big")


def shared_prefix_bits(a, b):
    return 160 - xor_distance(a, b).bit_length()


def compact_peer(address):
    """6-byte (IPv4) or 18-byte (IPv6) compact peer."""
    host, port = address
    family = endpoint_family(host)
    host, port = endpoint(host, port, family)
    return ipaddress.ip_address(host).packed + port.to_bytes(2, "big")


def parse_peer(raw):
    """Decode a 6-byte IPv4 or 18-byte IPv6 compact peer."""
    if not isinstance(raw, bytes) or len(raw) not in (6, 18):
        raise ValueError("invalid compact peer")
    host = str(ipaddress.ip_address(raw[:-2]))
    return endpoint(host, int.from_bytes(raw[-2:], "big"), 4 if len(raw) == 6 else 6)


def compact_nodes(raw, family=4):
    """Decode `nodes` (26-byte entries) or, with family=6, `nodes6` (38-byte)."""
    width = 26 if family == 4 else 38
    if not isinstance(raw, bytes) or len(raw) % width or len(raw) > MAX_PACKET:
        raise ValueError("invalid compact node list")
    nodes = []
    for offset in range(0, len(raw), width):
        try:
            host, port = parse_peer(raw[offset + 20:offset + width])
            nodes.append((raw[offset:offset + 20], host, port))
        except ValueError:
            continue
    return nodes


@dataclass(frozen=True)
class Contact:
    node_id: bytes
    address: tuple[str, int]
    seen: float


class RoutingTable:
    """BEP 5 buckets: split only the bucket containing our own ID.

    Admit confirmed responses, retain good contacts, expire stale contacts.
    At most 32 buckets / 256 contacts; there is no unbounded replacement cache.
    """
    def __init__(self, node_id, clock=monotonic, family=4):
        self.node_id = identity(node_id)
        self.clock = clock
        self.family = family
        self.buckets = [(0, 1 << 160, {})]

    def closest(self, target, limit=K):
        identity(target)
        now = self.clock()
        contacts = []
        for _, _, bucket in self.buckets:
            for key, contact in list(bucket.items()):
                if now - contact.seen >= NODE_TTL:
                    del bucket[key]
            contacts.extend(bucket.values())
        return sorted(contacts, key=lambda n: xor_distance(n.node_id, target))[:limit]

    def add(self, node_id, address):
        identity(node_id)
        address = endpoint(*address, self.family)
        if node_id == self.node_id:
            return
        self.closest(self.node_id)  # expire stale entries before considering splits
        number = int.from_bytes(node_id, "big")
        local = int.from_bytes(self.node_id, "big")
        for _, _, bucket in self.buckets:
            # One address cannot consume all buckets with rotating identities.
            if any(c.address == address and c.node_id != node_id for c in bucket.values()):
                return
        while True:
            index = next(i for i, (lo, hi, _) in enumerate(self.buckets) if lo <= number < hi)
            lo, hi, bucket = self.buckets[index]
            if node_id in bucket and bucket[node_id].address != address:
                return
            if node_id in bucket or len(bucket) < K:
                bucket[node_id] = Contact(node_id, address, self.clock())
                return
            if not lo <= local < hi or len(self.buckets) >= 32:
                return
            mid = (lo + hi) // 2
            left = {key: c for key, c in bucket.items() if int.from_bytes(key, "big") < mid}
            right = {key: c for key, c in bucket.items() if key not in left}
            self.buckets[index:index + 1] = [(lo, mid, left), (mid, hi, right)]


class _Protocol(asyncio.DatagramProtocol):
    def __init__(self, node):
        self.node = node

    def datagram_received(self, data, addr):
        self.node.receive(data, addr)

    def error_received(self, exc):
        # UDP errors cannot reliably be attributed to one query. Its deadline
        # settles it without failing unrelated peers sharing the socket.
        pass

    def connection_lost(self, exc):
        self.node._lost.set()


class DhtNode:
    def __init__(self, *, node_id=None, bootstrap=DEFAULT_BOOTSTRAP,
                 bind_host=None, bind_port=0, query_timeout=2.0,
                 max_inflight=8, metrics=None, clock=monotonic, family=4):
        if family not in (4, 6):
            raise ValueError("DHT address family must be 4 or 6")
        self.family = family
        self.nodes_key = b"nodes" if family == 4 else b"nodes6"
        if bind_host is None:
            bind_host = "0.0.0.0" if family == 4 else "::"
        self.node_id = identity(os.urandom(20) if node_id is None else node_id)
        if not math.isfinite(query_timeout) or query_timeout <= 0:
            raise ValueError("DHT query timeout must be positive and finite")
        if type(max_inflight) is not int or not 1 <= max_inflight <= 32:
            raise ValueError("DHT inflight limit must be 1..32")
        self.bootstrap_hosts = tuple(bootstrap)
        if len(self.bootstrap_hosts) > 8:
            raise ValueError("at most 8 DHT bootstrap endpoints")
        for host, port in self.bootstrap_hosts:
            if not isinstance(host, str) or not host or len(host) > 253 or type(port) is not int or not 1 <= port <= 65535:
                raise ValueError("invalid DHT bootstrap endpoint")
        if type(bind_port) is not int or not 0 <= bind_port <= 65535:
            raise ValueError("invalid DHT bind port")
        self.bind_host, self.bind_port = bind_host, bind_port
        self.query_timeout, self.clock = query_timeout, clock
        self.metrics = metrics if metrics is not None else Metrics()
        self.table = RoutingTable(self.node_id, clock, family)
        self._slots = asyncio.Semaphore(max_inflight)
        self._lookup_lock = asyncio.Lock()
        self._pending = {}
        self._peers = {}
        self._secret = os.urandom(32)
        self._transport = None
        self._closed = False
        self._lost = asyncio.Event()
        self._credit, self._credit_time = 100.0, clock()
        # Outbound UDP query token bucket (prevents home-router NAT UDP floods;
        # bypassed on loopback so local unit tests run at full speed).
        self._out_rate, self._out_burst = 12.0, 6.0
        self._out_tokens, self._out_time = self._out_burst, clock()
        self.errors = []
        self._query_errors = 0

    def note(self, text, *, query=False):
        """Keep a bounded sample: a few query failures, then lookup summaries."""
        if query:
            if self._query_errors >= MAX_QUERY_ERRORS:
                return
            self._query_errors += 1
        if len(self.errors) < MAX_ERRORS:
            self.errors.append(text)

    @property
    def port(self):
        return self._transport.get_extra_info("sockname")[1] if self._transport else 0

    async def start(self):
        if self._closed:
            raise OSError("DHT node is closed")
        if self._transport is None:
            loop = asyncio.get_running_loop()
            async with asyncio.timeout(BIND_TIMEOUT):
                # IPv4-mapped senders on a dual-stack IPv6 socket are dropped
                # by endpoint() in receive(), so the two DHTs never mix.
                self._transport, _ = await loop.create_datagram_endpoint(
                    lambda: _Protocol(self), local_addr=(self.bind_host, self.bind_port),
                    family=socket.AF_INET if self.family == 4 else socket.AF_INET6)
        return self.port

    async def close(self):
        self._closed = True
        for _, future in tuple(self._pending.values()):
            if not future.done():
                future.set_exception(OSError("DHT node closed"))
        if self._transport is not None:
            self._transport.close()
            self._transport = None
            await self._lost.wait()

    def _send(self, packet, address):
        if self._closed or self._transport is None:
            raise OSError("DHT node is not running")
        if len(packet) > MAX_PACKET:
            raise ValueError("DHT packet exceeds 1200 bytes")
        if self.family == 6:
            # Windows' Proactor sendto parses a 2-tuple as IPv4 only; the
            # 4-tuple form (flowinfo, scope_id) works on every platform.
            address = (address[0], address[1], 0, 0)
        self._transport.sendto(packet, address)
        self.metrics.dht_sent_bytes += len(packet)

    async def _pace_outbound(self, address):
        try:
            if ipaddress.ip_address(address[0]).is_loopback:
                return
        except ValueError:
            pass
        while True:
            now = self.clock()
            if now > self._out_time:
                self._out_tokens = min(
                    self._out_burst, self._out_tokens + (now - self._out_time) * self._out_rate)
                self._out_time = now
            if self._out_tokens >= 1.0 - 1e-9:
                self._out_tokens = max(0.0, self._out_tokens - 1.0)
                return
            await asyncio.sleep(max(0.005, (1.0 - self._out_tokens) / self._out_rate))

    async def query(self, address, method, args):
        address = endpoint(*address, self.family)  # resolve names separately, before matching replies
        try:
            async with asyncio.timeout(self.query_timeout):
                async with self._slots:
                    await self._pace_outbound(address)
                    tid = os.urandom(4)
                    while tid in self._pending:
                        tid = os.urandom(4)
                    future = asyncio.get_running_loop().create_future()
                    self._pending[tid] = (address, future)
                    try:
                        self._send(encode({b"t": tid, b"y": b"q", b"q": method,
                                           b"a": {**args, b"id": self.node_id}}), address)
                        self.metrics.dht_requests += 1
                        result = await future
                        self.table.add(result[b"id"], address)
                        return result
                    finally:
                        self._pending.pop(tid, None)
                        if not future.done():
                            future.cancel()
        except (OSError, ValueError, TimeoutError) as error:
            self.metrics.dht_failures += 1
            if not self._closed:
                reason = (f"no reply within {self.query_timeout:g}s" if isinstance(error, TimeoutError)
                          else describe_error(error))
                self.note(f"{method.decode('ascii', 'replace')} {format_endpoint(address)}: {reason}",
                          query=True)
            raise

    def _token(self, host, info_hash, epoch):
        return hmac.digest(self._secret, ipaddress.ip_address(host).packed + info_hash
                           + str(epoch).encode("ascii"), "sha256")[:16]

    def _prune_peers(self):
        now = self.clock()
        for info_hash, peers in list(self._peers.items()):
            for address, expires in list(peers.items()):
                if expires <= now:
                    del peers[address]
            if not peers:
                del self._peers[info_hash]

    def _answer(self, method, args, address):
        identity(args.get(b"id"))
        result = {b"id": self.node_id}
        if method == b"ping":
            return result
        if method not in (b"find_node", b"get_peers", b"announce_peer"):
            raise LookupError("unknown DHT method")
        target = identity(args.get(b"target" if method == b"find_node" else b"info_hash"))
        self._prune_peers()
        epoch = int(self.clock() // TOKEN_PERIOD)
        if method == b"announce_peer":
            token = args.get(b"token")
            if not isinstance(token, bytes) or not any(
                    hmac.compare_digest(token, self._token(address[0], target, e))
                    for e in (epoch, epoch - 1)):
                raise ValueError("invalid announce token")
            implied = args.get(b"implied_port", 0)
            if type(implied) is not int:
                raise ValueError("invalid implied_port")
            peer = endpoint(address[0], address[1] if implied else args.get(b"port"), self.family)
            if target not in self._peers and len(self._peers) >= MAX_HASHES:
                raise ValueError("peer store full")
            peers = self._peers.setdefault(target, {})
            if peer not in peers and len(peers) >= PEERS_PER_HASH:
                raise ValueError("peer store full")
            peers[peer] = self.clock() + PEER_TTL
            return result
        if method == b"get_peers":
            result[b"token"] = self._token(address[0], target, epoch)
            if self._peers.get(target):
                result[b"values"] = [compact_peer(p) for p in self._peers[target]]
                return result
        # BEP 32: reply with contacts of this node's own family. A `want` for the
        # other family cannot be served from this table and is ignored.
        result[self.nodes_key] = b"".join(c.node_id + compact_peer(c.address)
                                          for c in self.table.closest(target))
        return result

    def receive(self, data, address):
        if self._closed:
            return
        self.metrics.dht_received_bytes += len(data)
        if len(data) > MAX_DATAGRAM:
            return
        try:
            address = endpoint(*address[:2], self.family)
            # Some deployed clients emit unsorted keys; KRPC replies are never hashed.
            msg = decode(data, max_size=MAX_DATAGRAM, sorted_keys=False)
            if not isinstance(msg, dict):
                return
            tid, kind = msg.get(b"t"), msg.get(b"y")
            if not isinstance(tid, bytes) or not 1 <= len(tid) <= 16:
                return
            if kind in (b"r", b"e"):
                pending = self._pending.get(tid)
                if pending is None or pending[0] != address or pending[1].done():
                    return
                if kind == b"e":
                    error = msg.get(b"e")
                    if isinstance(error, list) and len(error) == 2 and type(error[0]) is int and isinstance(error[1], bytes):
                        pending[1].set_exception(ValueError(f"DHT error {error[0]}"))
                else:
                    result = msg.get(b"r")
                    if isinstance(result, dict):
                        identity(result.get(b"id"))
                        pending[1].set_result(result)
                return
            if kind != b"q" or not isinstance(msg.get(b"a"), dict):
                return
            now = self.clock()
            self._credit = min(100.0, self._credit + max(0, now - self._credit_time) * 50)
            self._credit_time = now
            if self._credit < 1:
                return
            self._credit -= 1
            try:
                result = self._answer(msg.get(b"q"), msg[b"a"], address)
                reply = {b"t": tid, b"y": b"r", b"r": result}
            except LookupError:
                reply = {b"t": tid, b"y": b"e", b"e": [204, b"Unknown method"]}
            except (ValueError, TypeError):
                reply = {b"t": tid, b"y": b"e", b"e": [203, b"Invalid arguments"]}
            self._send(encode(reply), address)
        except (ValueError, TypeError, OSError):
            return

    async def _resolve(self):
        async def resolve(host, port):
            # IP literals need no resolver: use one of this node's family as
            # is and skip the other family's. Sending them to getaddrinfo could
            # queue behind slow DNS work in the shared executor.
            try:
                literal = ipaddress.ip_address(host)
            except ValueError:
                literal = None
            if literal is not None:
                if literal.version != self.family:
                    return []
                try:
                    return [endpoint(str(literal), port, self.family)]
                except ValueError as error:
                    self.note(f"bootstrap {format_endpoint((host, port))}: {describe_error(error)}")
                    return []
            try:
                async with asyncio.timeout(self.query_timeout):
                    infos = await asyncio.get_running_loop().getaddrinfo(
                        host, port, family=socket.AF_INET if self.family == 4 else socket.AF_INET6,
                        type=socket.SOCK_DGRAM)
                addresses = []
                for info in infos[:4]:
                    try:
                        addresses.append(endpoint(*info[4][:2], self.family))
                    except ValueError:
                        continue
                return addresses
            except (OSError, ValueError, TimeoutError) as error:
                self.metrics.dht_failures += 1
                reason = (f"DNS timed out after {self.query_timeout:g}s"
                          if isinstance(error, TimeoutError) else describe_error(error))
                self.note(f"bootstrap {format_endpoint((host, port))}: {reason}")
                return []
        # One slow resolver must not delay the others; keep the configured order.
        results = await asyncio.gather(*(resolve(host, port) for host, port in self.bootstrap_hosts))
        return list(dict.fromkeys(address for addresses in results for address in addresses))

    async def discover(self, info_hash, *, port=None, timeout=15.0, on_peers=None):
        """Bounded XOR lookup; publish peers as replies arrive, then announce.

        Tokens belong to this info-hash lookup only. Deadline expiry returns
        partial results; cancellation propagates and drains all child queries.
        """
        identity(info_hash)
        if not math.isfinite(timeout) or timeout <= 0:
            raise ValueError("DHT lookup timeout must be positive and finite")
        if port is not None and (type(port) is not int or not 1 <= port <= 65535):
            raise ValueError("invalid DHT announce port")
        peers, tokens, queried, in_flight, launched = {}, {}, set(), set(), {}
        seeds = set()
        loop = asyncio.get_running_loop()
        replies, closest = 0, None
        candidates = {c.address: c.node_id for c in self.table.closest(info_hash, MAX_CANDIDATES)}

        def distance(address):
            node_id = candidates[address]
            return -1 if node_id is None else xor_distance(node_id, info_hash)  # bootstrap first

        def admit(address, node_id):
            # A full shortlist trades its farthest unqueried entry for a closer
            # referral. Rejecting all late referrals would stall convergence a
            # few hops from the bootstrap nodes, before reaching peer holders.
            if node_id == self.node_id or address in candidates:
                return
            waiting = [a for a in candidates if a not in queried]
            if len(waiting) >= MAX_CANDIDATES:
                farthest = max(waiting, key=distance)
                if distance(farthest) <= xor_distance(node_id, info_hash):
                    return
                del candidates[farthest]
            candidates[address] = node_id

        async def probe(address):
            nonlocal replies, closest
            try:
                result = await self.query(address, b"get_peers", {b"info_hash": info_hash})
                candidates[address] = result[b"id"]
                replies += 1
                if closest is None or xor_distance(result[b"id"], info_hash) < xor_distance(closest, info_hash):
                    closest = result[b"id"]
                token = result.get(b"token")
                if isinstance(token, bytes) and 0 < len(token) <= 64:
                    tokens[address] = (result[b"id"], token)
                values = result.get(b"values", [])
                new = []
                if isinstance(values, list):
                    for value in values[:MAX_PEERS]:
                        try:
                            peer = parse_peer(value)
                            if peer not in peers and len(peers) < MAX_PEERS:
                                peers[peer] = None
                                new.append(peer)
                        except ValueError:
                            continue
                if new:
                    self.metrics.dht_peers += len(new)
                    if on_peers is not None:
                        on_peers(tuple(new))
                referrals = compact_nodes(result.get(self.nodes_key, b""), self.family)
                if address in seeds and len({(h, p) for _, h, p in referrals}) < K // 2:
                    # Routers sometimes answer with one address under many IDs.
                    # BEP 5's bootstrap query for our own ID gives other contacts.
                    try:
                        reply = await self.query(address, b"find_node", {b"target": self.node_id})
                        referrals += compact_nodes(reply.get(self.nodes_key, b""), self.family)
                    except (OSError, ValueError, TimeoutError):
                        pass  # keep the get_peers referrals we already have
                for node_id, host, node_port in referrals:
                    admit((host, node_port), node_id)
            except (OSError, ValueError, TimeoutError):
                return

        try:
            async with asyncio.timeout(timeout):
                async with self._lookup_lock:
                    bootstrapped = False
                    if not candidates:
                        seeds.update(await self._resolve())
                        for address in seeds:
                            candidates.setdefault(address, None)
                        bootstrapped = True

                    async def run_queries():
                        nonlocal in_flight
                        # Keep ALPHA responsive queries in flight. A dead node holds
                        # its slot for SLOW_QUERY, not for a whole lockstep round.
                        while True:
                            now = loop.time()
                            fresh = [launched[t] + SLOW_QUERY - now for t in in_flight
                                     if now - launched[t] < SLOW_QUERY]
                            while (len(fresh) < ALPHA and len(in_flight) < MAX_IN_FLIGHT
                                   and len(queried) < MAX_QUERIES):
                                waiting = [a for a in candidates if a not in queried]
                                if not waiting:
                                    break
                                address = min(waiting, key=distance)
                                queried.add(address)
                                task = asyncio.create_task(probe(address))
                                in_flight.add(task)
                                launched[task] = now
                                fresh.append(SLOW_QUERY)
                            if not in_flight:
                                break
                            done, in_flight = await asyncio.wait(
                                in_flight, timeout=max(0.001, min(fresh)) if fresh else None,
                                return_when=asyncio.FIRST_COMPLETED)
                            for task in done:
                                del launched[task]
                                task.result()  # a failing on_peers callback ends the lookup

                    await run_queries()
                    # If warm-cached contacts were all stale/offline, fall back cleanly to bootstrap DNS.
                    if not replies and not bootstrapped and self.bootstrap_hosts:
                        seeds.update(await self._resolve())
                        for address in seeds:
                            candidates.setdefault(address, None)
                        await run_queries()
                    if not peers:
                        self.note(f"lookup found no peers: {len(queried)} queries, {replies} replies"
                                  + (f", closest node shares {shared_prefix_bits(closest, info_hash)} "
                                     "prefix bits" if closest is not None else ""))
                    if port is not None:
                        targets = sorted(tokens, key=lambda a: xor_distance(tokens[a][0], info_hash))[:K]
                        async def announce(address):
                            try:
                                await self.query(address, b"announce_peer", {
                                    b"info_hash": info_hash, b"port": port,
                                    b"implied_port": 0, b"token": tokens[address][1]})
                            except (OSError, ValueError, TimeoutError):
                                pass
                        async with asyncio.TaskGroup() as group:
                            for address in targets:
                                group.create_task(announce(address))
        except TimeoutError:
            self.metrics.dht_failures += 1
            self.note(f"lookup deadline of {timeout:g}s expired: {len(queried)} queries, "
                      f"{replies} replies, {len(peers)} peers")
        finally:
            # Drain on deadline, cancellation, or callback failure.
            for task in in_flight:
                task.cancel()
            await asyncio.gather(*in_flight, return_exceptions=True)
        return tuple(peers)


def dht_families(bind_host):
    """Address families to run for a listen host: both for a wildcard."""
    if bind_host in (None, "", "0.0.0.0", "::"):
        return (4, 6)
    try:
        return (endpoint_family(bind_host),)
    except ValueError:
        return (4,)  # a host name binds through IPv4 as before


class DhtDiscovery:
    """Own one node per address family (BEP 5 and BEP 32), periodic refresh,
    first-lookup signal, optional node cache, and cleanup.

    A wildcard bind host runs an IPv4 and an IPv6 node side by side; each has
    its own socket, routing table, and lookup loop. A family that cannot start
    (no IPv6 on the host, say) records a setup error and the other continues.
    `first_done` fires once every family's first lookup has finished.
    """
    CACHE_SHARE = {4: 96, 6: 32}

    def __init__(self, torrent, port, metrics, *, bootstrap=None, timeout=15.0,
                 on_peers=None, bind_host="0.0.0.0", cache=None, families=None):
        families = tuple(families) if families is not None else dht_families(bind_host)
        bootstrap = (torrent.nodes or DEFAULT_BOOTSTRAP) if bootstrap is None else bootstrap
        self.nodes = {}
        for family in families:
            host = bind_host if bind_host not in (None, "", "0.0.0.0", "::") else None
            self.nodes[family] = DhtNode(bootstrap=bootstrap, bind_host=host, family=family,
                                         query_timeout=min(2.0, timeout), max_inflight=4,
                                         metrics=metrics)
        if not self.nodes:
            raise ValueError("DHT needs at least one address family")
        self.torrent, self.port, self.timeout = torrent, port, timeout
        # A NAT port mapping updates `port` to the IPv4 external port; IPv6
        # has no NAT, so the IPv6 DHT keeps announcing the local listen port.
        self.port6 = port
        self.on_peers = on_peers
        self.cache = cache
        self.first_done = asyncio.Event()
        self.changed = asyncio.Event()
        self.setup_errors = []
        self.tasks = []
        self._first = {}
        self.task = None

    @property
    def node(self):
        """The IPv4 node when present (the pre-BEP 32 single-node API)."""
        return self.nodes.get(4) or next(iter(self.nodes.values()))

    @property
    def errors(self):
        """Setup failures first, then each node's bounded query/lookup sample."""
        errors = list(self.setup_errors)
        for family, node in self.nodes.items():
            prefix = "" if family == 4 else "ipv6 "
            errors.extend(prefix + text for text in node.errors)
        return errors[:MAX_ERRORS]

    def start(self):
        self.tasks = []
        for family in self.nodes:
            self._first[family] = asyncio.Event()
            self.tasks.append(asyncio.create_task(self._run(family)))
        self.task = asyncio.create_task(self._watch_first())

    async def _watch_first(self):
        await asyncio.gather(*(event.wait() for event in self._first.values()))
        self.first_done.set()
        self.changed.set()

    def _cache_contacts(self):
        contacts = []
        for family, node in self.nodes.items():
            contacts.extend(node.table.closest(node.node_id, self.CACHE_SHARE[family]))
        return contacts

    async def _run(self, family):
        node = self.nodes[family]

        def found(peers):
            if self.on_peers is not None:
                self.on_peers(peers)
            self.changed.set()
        try:
            await node.start()
            if self.cache is not None and not self.torrent.private:
                for node_id, address in await self.cache.load_async():
                    try:
                        node.table.add(node_id, address)
                    except ValueError:
                        continue  # the other family's contact
            while True:
                peers = await node.discover(self.torrent.info_hash,
                                            port=self.port if family == 4 else self.port6,
                                            timeout=self.timeout, on_peers=found)
                self._first[family].set()
                self.changed.set()
                if self.cache is not None and not self.torrent.private:
                    contacts = self._cache_contacts()
                    if contacts:
                        await self.cache.save_async(contacts)
                # An empty lookup is retried sooner; the table now holds nodes
                # that replied, so the next lookup starts closer to the hash.
                await asyncio.sleep(REFRESH_SECONDS if peers else RETRY_SECONDS)
        except (OSError, ValueError) as error:
            node.metrics.dht_failures += 1
            if len(self.setup_errors) < MAX_ERRORS:
                label = "setup" if family == 4 else "ipv6 setup"
                self.setup_errors.append(f"{label}: {describe_error(error)}")
        finally:
            self._first[family].set()
            self.changed.set()
            await node.close()

    async def close(self):
        tasks = [t for t in (*self.tasks, self.task) if t is not None]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        self.first_done.set()
        if self.cache is not None:
            if not self.torrent.private:
                contacts = self._cache_contacts()
                if contacts:
                    try:
                        await self.cache.save_async(contacts)
                    except OSError:
                        pass
            self.cache.close()


_BEP42_V4_MASK = (0x03, 0x0F, 0x3F, 0xFF)
_BEP42_V6_MASK = (0x01, 0x03, 0x07, 0x0F, 0x1F, 0x3F, 0x7F, 0xFF)


def _crc32c(data: bytes) -> int:
    """Castagnoli CRC-32C (polynomial 0x82F63B78) used by BEP 42."""
    crc = 0xFFFFFFFF
    for byte in data:
        crc ^= byte
        for _ in range(8):
            if crc & 1:
                crc = (crc >> 1) ^ 0x82F63B78
            else:
                crc >>= 1
    return crc ^ 0xFFFFFFFF


def _bep42_prefix(host: str, rand: int) -> int | None:
    """Compute the BEP 42 CRC-32C prefix for a public IP, or None if exempt."""
    try:
        addr = ipaddress.ip_address(host.strip("[]"))
    except ValueError:
        return None
    if addr.is_private or addr.is_loopback or addr.is_link_local or addr.is_multicast:
        return None
    r = rand & 0xFF
    if addr.version == 4:
        raw = bytearray(b & m for b, m in zip(addr.packed, _BEP42_V4_MASK))
    else:
        raw = bytearray(b & m for b, m in zip(addr.packed[:8], _BEP42_V6_MASK))
    raw[0] |= (r & 0x07) << 5
    return _crc32c(bytes(raw))


def bep42_node_id(host: str, rand: int | None = None) -> bytes:
    """Generate a BEP 42 hardened 20-byte DHT node ID for `host`."""
    raw = bytearray(os.urandom(20))
    if rand is not None:
        raw[19] = rand & 0xFF
    crc = _bep42_prefix(host, raw[19])
    if crc is not None:
        raw[0] = (crc >> 24) & 0xFF
        raw[1] = (crc >> 16) & 0xFF
        raw[2] = ((crc >> 8) & 0xF8) | (raw[2] & 0x07)
    return bytes(raw)


def valid_bep42_node_id(node_id: bytes, host: str) -> bool:
    """Return True when `node_id` satisfies BEP 42 (or `host` is local/exempt)."""
    if len(node_id) != 20:
        return False
    crc = _bep42_prefix(host, node_id[19])
    if crc is None:
        return True
    return (
        node_id[0] == ((crc >> 24) & 0xFF)
        and node_id[1] == ((crc >> 16) & 0xFF)
        and (node_id[2] & 0xF8) == ((crc >> 8) & 0xF8)
    )
