"""Bounded persistent DHT routing-table cache for warm startups.

Stores only confirmed BEP 5/32 routing contacts (node_id, IPv4 or IPv6 host,
port), never torrent info hashes or peer lists. Atomic replacement prevents partial reads;
corrupt or unavailable cache files fall back cleanly to normal bootstrap DNS.
"""
from concurrent.futures import ThreadPoolExecutor
import asyncio
import ipaddress
import json
import os
from pathlib import Path
import tempfile
import time

from .dht import endpoint, endpoint_family, identity

MAX_CACHED_NODES = 128
MAX_CACHE_BYTES = 32 * 1024
MAX_AGE_SECONDS = 24 * 3600


def default_dht_cache_path() -> Path:
    return Path.home() / ".cbtorrent" / "dht_nodes.json"


def _valid_contact(node_id_hex, host, port, *, allow_local=False):
    if not isinstance(node_id_hex, str) or len(node_id_hex) != 40:
        return None
    try:
        node_id = identity(bytes.fromhex(node_id_hex))
        host, port = endpoint(host, port, endpoint_family(host))
        addr = ipaddress.ip_address(host)
    except (ValueError, TypeError):
        return None
    if not allow_local and not addr.is_global:
        return None
    return node_id, (host, port)


class DhtCache:
    """Thread-safe, bounded, atomic disk cache for confirmed DHT contacts."""

    def __init__(self, path: Path, *, max_nodes=MAX_CACHED_NODES,
                 max_age=MAX_AGE_SECONDS, allow_local=False, clock=time.time):
        if not 1 <= max_nodes <= 256:
            raise ValueError("max_nodes must be 1..256")
        if max_age <= 0:
            raise ValueError("max_age must be positive")
        self.path = Path(path)
        self.max_nodes = max_nodes
        self.max_age = max_age
        self.allow_local = allow_local
        self.clock = clock
        self._executor = None

    def _pool(self):
        if self._executor is None:
            self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="cbtorrent-dht-cache")
        return self._executor

    def load(self) -> list[tuple[bytes, tuple[str, int]]]:
        """Return validated cached (node_id, (host, port)) contacts, or [] on error."""
        try:
            if not self.path.exists() or self.path.is_symlink():
                return []
            if self.path.stat().st_size > MAX_CACHE_BYTES:
                return []
            raw = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, ValueError, UnicodeDecodeError):
            return []
        if not isinstance(raw, dict) or raw.get("version") != 1:
            return []
        saved_at = raw.get("saved_at")
        if not isinstance(saved_at, (int, float)):
            return []
        age = self.clock() - saved_at
        if age < -300 or age > self.max_age:
            return []
        entries = raw.get("nodes")
        if not isinstance(entries, list):
            return []
        result = []
        seen = set()
        for item in entries:
            if not isinstance(item, list) or len(item) != 3:
                continue
            parsed = _valid_contact(item[0], item[1], item[2], allow_local=self.allow_local)
            if parsed is None or parsed[1] in seen:
                continue
            seen.add(parsed[1])
            result.append(parsed)
            if len(result) >= self.max_nodes:
                break
        return result

    def save(self, contacts) -> int:
        """Atomically persist up to max_nodes validated contacts; return saved count."""
        rows = []
        seen = set()
        for contact in contacts:
            node_id = getattr(contact, "node_id", None)
            addr = getattr(contact, "address", None)
            if node_id is None or addr is None:
                try:
                    node_id, addr = contact
                except (TypeError, ValueError):
                    continue
            if not isinstance(node_id, bytes) or len(node_id) != 20:
                continue
            if not isinstance(addr, tuple) or len(addr) != 2:
                continue
            parsed = _valid_contact(node_id.hex(), addr[0], addr[1], allow_local=self.allow_local)
            if parsed is None or parsed[1] in seen:
                continue
            seen.add(parsed[1])
            rows.append([parsed[0].hex(), parsed[1][0], parsed[1][1]])
            if len(rows) >= self.max_nodes:
                break
        if not rows:
            return 0
        payload = json.dumps({"version": 1, "saved_at": round(self.clock(), 3), "nodes": rows},
                             separators=(",", ":")).encode("utf-8")
        if len(payload) > MAX_CACHE_BYTES:
            return 0
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            if self.path.is_symlink():
                return 0
            fd, tmp = tempfile.mkstemp(dir=self.path.parent, prefix=".dht-cache-")
            try:
                with os.fdopen(fd, "wb") as stream:
                    stream.write(payload)
                    stream.flush()
                os.replace(tmp, self.path)
            except BaseException:
                try:
                    os.unlink(tmp)
                except OSError:
                    pass
                raise
        except OSError:
            return 0
        return len(rows)

    async def load_async(self):
        return await asyncio.get_running_loop().run_in_executor(self._pool(), self.load)

    async def save_async(self, contacts):
        snapshot = list(contacts)
        return await asyncio.get_running_loop().run_in_executor(self._pool(), self.save, snapshot)

    def close(self):
        if self._executor is not None:
            self._executor.shutdown(wait=True)
            self._executor = None
