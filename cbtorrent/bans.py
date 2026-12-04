"""Bounded, expiring peer bans shared across runs.

A peer that breaks the protocol (a corrupt piece, a lying handshake) is banned
for the rest of the download. This module remembers those permanent bans for a
few days so the same address is not dialed again after a restart. Timeouts and
ordinary network errors are never persisted - only bans the downloader itself
marked permanent.

The file is small (at most MAX_ENTRIES addresses), written atomically, and read
only when it is a regular single-link file that is not a symlink.
"""
import json
import os
import stat
import tempfile
import threading
import time
from pathlib import Path

MAX_ENTRIES = 1000
MAX_FILE = 256 * 1024
DEFAULT_TTL = 7 * 24 * 3600


def default_ban_path():
    return Path.home() / ".cbtorrent" / "bans.json"


class PeerBans:
    """Address -> expiry, loaded once and saved after each new permanent ban.

    Thread-safe: the downloader records bans from its event loop while the GUI
    may read the same object. `clock` is injectable for tests.
    """

    def __init__(self, path=None, *, ttl=DEFAULT_TTL, clock=time.time):
        if not isinstance(ttl, (int, float)) or not ttl > 0:
            raise ValueError("ban ttl must be positive")
        self.path = Path(path) if path is not None else None
        self.ttl = ttl
        self.clock = clock
        self._lock = threading.Lock()
        self._entries = {}
        if self.path is not None:
            self._load()

    @staticmethod
    def _address(address):
        try:
            host, port = address
        except (TypeError, ValueError):
            raise ValueError("peer address must be (host, port)") from None
        if not isinstance(host, str) or not 0 < len(host) <= 253:
            raise ValueError("invalid peer host")
        if type(port) is not int or not 1 <= port <= 65535:
            raise ValueError("invalid peer port")
        return host, port

    def _load(self):
        try:
            info = self.path.lstat()
        except FileNotFoundError:
            return
        if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
                or getattr(info, "st_file_attributes", 0)
                & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
                or not 0 < info.st_size <= MAX_FILE):
            return
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return
        entries = raw.get("bans") if isinstance(raw, dict) else None
        if not isinstance(entries, list):
            return
        now = self.clock()
        for entry in entries[:MAX_ENTRIES]:
            if not isinstance(entry, list) or len(entry) != 3:
                continue
            host, port, until = entry
            if (isinstance(host, str) and 0 < len(host) <= 253
                    and type(port) is int and 1 <= port <= 65535
                    and type(until) in (int, float) and until > now):
                self._entries[(host, port)] = float(until)

    def is_banned(self, address):
        key = self._address(address)
        with self._lock:
            until = self._entries.get(key)
            if until is None:
                return False
            if until <= self.clock():
                self._entries.pop(key, None)
                return False
            return True

    def ban(self, address):
        """Remember a permanent ban. Returns True when it is newly recorded."""
        key = self._address(address)
        with self._lock:
            now = self.clock()
            if self._entries.get(key, 0) > now:
                return False
            self._entries[key] = now + self.ttl
            if len(self._entries) > MAX_ENTRIES:
                soonest = min(self._entries, key=self._entries.__getitem__)
                self._entries.pop(soonest)
            self._save()
            return True

    def clear(self):
        with self._lock:
            self._entries.clear()
            self._save()

    def __len__(self):
        with self._lock:
            now = self.clock()
            return sum(1 for until in self._entries.values() if until > now)

    def _save(self):
        if self.path is None:
            return
        now = self.clock()
        entries = [[host, port, until] for (host, port), until in sorted(self._entries.items())
                   if until > now]
        payload = json.dumps({"version": 1, "bans": entries}, indent=2) + "\n"
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd, name = tempfile.mkstemp(prefix=".bans-", suffix=".tmp", dir=self.path.parent)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as stream:
                stream.write(payload)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(name, self.path)
        finally:
            Path(name).unlink(missing_ok=True)
