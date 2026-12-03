"""Multi-torrent queue with JSON session persistence.

Pure status and ordering; GUI binds this to DownloadController for I/O.
"""
from __future__ import annotations

import json
import os
import tempfile
from dataclasses import dataclass
from pathlib import Path

STATUSES = frozenset({"queued", "downloading", "paused", "complete", "error"})


def default_session_path() -> Path:
    return Path.home() / ".cbtorrent" / "session.json"


@dataclass
class QueueItem:
    id: str
    torrent_path: Path
    output: Path
    policy: str
    status: str
    queue_order: float
    magnet_uri: str | None = None
    error: str | None = None

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "path": str(self.torrent_path),
            "magnet_uri": self.magnet_uri,
            "error": self.error,
            "output": str(self.output),
            "policy": self.policy,
            "status": self.status,
            "queue_order": self.queue_order,
        }

    @classmethod
    def from_dict(cls, data: dict) -> QueueItem:
        status = str(data.get("status", "paused"))
        if status not in STATUSES:
            status = "paused"
        magnet_uri = data.get("magnet_uri")
        if magnet_uri is not None:
            from .magnet import Magnet
            if Magnet.parse(magnet_uri).info_hash.hex() != str(data["id"]):
                raise ValueError("session magnet hash does not match item")
        return cls(
            id=str(data["id"]),
            magnet_uri=magnet_uri,
            error=data.get("error")[:512] if isinstance(data.get("error"), str) else None,
            torrent_path=Path(data.get("path") or data.get("torrent_path") or "."),
            output=Path(data["output"]),
            policy="flownet",
            status=status,
            queue_order=float(data.get("queue_order", 0)),
        )


class Session:
    """Ordered torrent queue persisted to a JSON file."""

    def __init__(self, path: Path | None = None, *, default_policy: str = "flownet",
                 download_folder: Path | None = None):
        self.path = Path(path) if path is not None else default_session_path()
        self.default_policy = "flownet" if not default_policy else default_policy
        self.download_folder = Path(download_folder) if download_folder is not None else Path("downloads")
        self._items: dict[str, QueueItem] = {}
        self.queue_running = False
        # Opaque, JSON-safe preferences owned by the GUI (validated there).
        self.settings: dict = {}

    def items(self) -> list[QueueItem]:
        return sorted(self._items.values(), key=lambda item: item.queue_order)

    def get(self, item_id: str) -> QueueItem | None:
        return self._items.get(item_id)

    def downloading_id(self) -> str | None:
        for item in self.items():
            if item.status == "downloading":
                return item.id
        return None

    def load(self) -> int:
        """Load from disk. Keep at most one downloading intent (first in order)."""
        self._items.clear()
        self.queue_running = False
        self.settings = {}
        if not self.path.exists():
            return 0
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError, UnicodeDecodeError):
            return 0
        if not isinstance(raw, dict):
            return 0
        if isinstance(raw.get("default_policy"), str) and raw["default_policy"]:
            self.default_policy = "flownet"
        folder = raw.get("download_folder")
        if isinstance(folder, str) and folder and len(folder) <= 4096 and "\x00" not in folder:
            self.download_folder = Path(folder)
        self.queue_running = raw.get("queue_running") is True
        settings = raw.get("settings")
        if isinstance(settings, dict) and len(settings) <= 64:
            self.settings = settings
        entries = raw.get("items") or []
        if not isinstance(entries, list):
            return 0
        loaded: list[QueueItem] = []
        for entry in entries:
            if not isinstance(entry, dict) or "id" not in entry or "output" not in entry:
                continue
            if not (entry.get("path") or entry.get("torrent_path") or entry.get("magnet_uri")):
                continue
            try:
                loaded.append(QueueItem.from_dict(entry))
            except (TypeError, ValueError, KeyError):
                continue
        loaded.sort(key=lambda item: item.queue_order)
        seen_downloading = False
        for item in loaded:
            if item.status == "downloading":
                if seen_downloading:
                    item.status = "paused"
                else:
                    seen_downloading = True
            self._items[item.id] = item
        return len(self._items)

    def save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "version": 2,
            "queue_running": self.queue_running,
            "default_policy": self.default_policy,
            "download_folder": str(self.download_folder),
            "settings": self.settings,
            "items": [item.to_dict() for item in self.items()],
        }
        text = json.dumps(payload, indent=2) + "\n"
        fd, tmp_name = tempfile.mkstemp(
            dir=str(self.path.parent), prefix=".session-", suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as stream:
                stream.write(text)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(tmp_name, self.path)
        except BaseException:
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
            raise

    def add(self, torrent_path: Path | str, output: Path | None = None, *,
            policy: str | None = None, status: str = "queued",
            download_folder: Path | None = None) -> QueueItem:
        from .magnet import Magnet, load_source

        meta = load_source(torrent_path)
        magnet_uri = meta.uri if isinstance(meta, Magnet) else None
        torrent_path = Path(".") if magnet_uri else Path(torrent_path)
        item_id = meta.info_hash.hex()
        if item_id in self._items:
            raise ValueError(f"torrent already in session: {item_id}")
        if status not in STATUSES:
            raise ValueError(f"invalid status: {status}")
        folder = Path(download_folder) if download_folder is not None else self.download_folder
        if output is None:
            output = folder / (meta.info_hash.hex() if magnet_uri else meta.name)
            if download_folder is not None:
                # Reserve a fresh destination without moving an existing item's
                # partial file. Explicit API destinations retain their semantics.
                original = output
                reserved = {item.output.absolute() for item in self._items.values()}
                for n in range(1000):
                    if n:
                        output = original.with_name(f"{original.stem}-{n}{original.suffix}")
                    partial = output.with_name(output.name + ".part")
                    if output.absolute() not in reserved and not output.exists() and not partial.exists():
                        break
                else:
                    raise ValueError("too many conflicting download destinations")
        else:
            output = Path(output)
        chosen = policy if policy is not None else self.default_policy
        order = max((item.queue_order for item in self._items.values()), default=0.0) + 1.0
        item = QueueItem(
            id=item_id,
            torrent_path=torrent_path,
            output=output,
            policy=chosen,
            status=status,
            queue_order=order,
            magnet_uri=magnet_uri,
        )
        self._items[item_id] = item
        previous_folder = self.download_folder
        self.download_folder = folder
        try:
            self.save()
        except BaseException:
            del self._items[item_id]
            self.download_folder = previous_folder
            raise
        return item

    def remove(self, item_id: str) -> None:
        item = self._require(item_id)
        if item.status == "downloading":
            item.status = "paused"
        del self._items[item_id]
        self.save()

    def pause(self, item_id: str) -> None:
        item = self._require(item_id)
        item.status = "paused"
        self.save()

    def resume(self, item_id: str) -> None:
        """Mark target downloading; pause any other downloading item first."""
        self._require(item_id)
        for other in self._items.values():
            if other.id != item_id and other.status == "downloading":
                other.status = "paused"
        self._items[item_id].status = "downloading"
        self._items[item_id].error = None
        self.save()

    def reorder(self, item_id: str, before_id: str | None) -> None:
        """Move item_id to sit before before_id (None = end). Session order only."""
        self._require(item_id)
        if before_id is not None:
            self._require(before_id)
            if before_id == item_id:
                return
        ordered = [item for item in self.items() if item.id != item_id]
        moving = self._items[item_id]
        if before_id is None:
            ordered.append(moving)
        else:
            index = next(i for i, item in enumerate(ordered) if item.id == before_id)
            ordered.insert(index, moving)
        for n, item in enumerate(ordered, start=1):
            item.queue_order = float(n)
        self.save()

    def set_policy(self, item_id: str, name: str) -> None:
        self._require(item_id).policy = name
        self.save()

    def set_status(self, item_id: str, status: str, *, error: str | None = None) -> None:
        if status not in STATUSES:
            raise ValueError(f"invalid status: {status}")
        item = self._require(item_id)
        item.status = status
        item.error = error[:512] if status == "error" and isinstance(error, str) else None
        self.save()

    def set_queue_running(self, running: bool) -> None:
        self.queue_running = bool(running)
        self.save()

    def set_settings(self, settings: dict, *, download_folder: Path | None = None) -> None:
        """Replace saved preferences atomically; on a failed save keep the old ones."""
        previous = self.settings, self.download_folder
        self.settings = dict(settings)
        if download_folder is not None:
            self.download_folder = Path(download_folder)
        try:
            self.save()
        except BaseException:
            self.settings, self.download_folder = previous
            raise

    def set_default_policy(self, name: str) -> None:
        self.default_policy = name
        self.save()

    def _require(self, item_id: str) -> QueueItem:
        item = self._items.get(item_id)
        if item is None:
            raise KeyError(item_id)
        return item
