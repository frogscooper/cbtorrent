"""Saved GUI preferences and their mapping onto ``download()`` keyword arguments.

Pure data: no tkinter. Every value read from disk is validated and replaced by
its default when it is the wrong type or out of range, so a hand-edited or
corrupt ``session.json`` can never crash the window or reach the engine.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass, field, fields, replace

APPEARANCES = ("light", "dark")
ENCRYPTION = ("off", "auto", "prefer", "require")
TRANSPORTS = ("tcp", "auto", "utp")
MAX_EXTRA_PEERS = 64

# User-facing names. Order matters: it is the order shown in the dialog.
ENCRYPTION_LABELS = {
    "auto": "Allow encrypted connections",
    "prefer": "Prefer encrypted connections",
    "require": "Only encrypted connections",
    "off": "Never encrypt",
}
TRANSPORT_LABELS = {
    "auto": "TCP, with uTP when TCP fails",
    "tcp": "TCP only",
    "utp": "uTP only",
}


@dataclass(frozen=True)
class Settings:
    appearance: str = "light"
    start_on_add: bool = False
    max_connections: int = 64
    listen_port: int = 0
    port_mapping: bool = True
    encryption: str = "auto"
    transport: str = "auto"
    ipv6: bool = True
    use_trackers: bool = True
    use_dht: bool = True
    use_lsd: bool = True
    use_pex: bool = True
    use_webseeds: bool = True
    network_priors: bool = False
    extra_peers: tuple[str, ...] = field(default_factory=tuple)
    metadata_timeout: float = 60.0
    max_download_rate: int = 0
    max_upload_rate: int = 0
    sequential: bool = False
    bind_host: str = ""

    def to_dict(self) -> dict:
        data = asdict(self)
        data["extra_peers"] = list(self.extra_peers)
        return data

    @classmethod
    def from_dict(cls, data) -> Settings:
        """Accept only known, valid values; anything else keeps the default."""
        if not isinstance(data, dict):
            return cls()
        default = cls()
        values = {}
        for spec in fields(cls):
            if spec.name not in data:
                continue
            value = data[spec.name]
            try:
                values[spec.name] = _validate(spec.name, value)
            except (TypeError, ValueError):
                values[spec.name] = getattr(default, spec.name)
        return cls(**values)

    def with_changes(self, **changes) -> Settings:
        """Validate edits from the dialog; raise ValueError with a readable message."""
        checked = {name: _validate(name, value) for name, value in changes.items()}
        return replace(self, **checked)


def _bool(value):
    if type(value) is not bool:
        raise TypeError("expected a boolean")
    return value


def _choice(options):
    def check(value):
        if value not in options:
            raise ValueError(f"choose one of {', '.join(options)}")
        return value
    return check


def _int_range(low, high, message):
    def check(value):
        if type(value) is bool:
            raise TypeError(message)
        if isinstance(value, str):
            value = value.strip()
        try:
            number = int(value)
        except (TypeError, ValueError):
            raise ValueError(message) from None
        if not low <= number <= high:
            raise ValueError(message)
        return number
    return check


def _timeout(value):
    if type(value) is bool:
        raise TypeError("timeout must be a number")
    number = float(value)
    if not 5.0 <= number <= 600.0:
        raise ValueError("Metadata wait must be between 5 and 600 seconds.")
    return number


def parse_peer(text: str) -> tuple[str, int]:
    """``HOST:PORT`` or ``[IPv6]:PORT``; raises ValueError naming the bad entry."""
    text = text.strip()
    message = f"“{text[:64]}” is not HOST:PORT (use [address]:port for IPv6)."
    host, sep, port = text.rpartition(":")
    if not sep or not host or len(text) > 300:
        raise ValueError(message)
    if host.startswith("["):
        if not host.endswith("]") or len(host) < 3:
            raise ValueError(message)
        host = host[1:-1]
    elif ":" in host:
        raise ValueError(message)
    if any(ch.isspace() for ch in host) or not port.isdigit() or not 1 <= int(port) <= 65535:
        raise ValueError(message)
    return host, int(port)


def _peers(value):
    if isinstance(value, str):
        value = value.replace(",", "\n").splitlines()
    if not isinstance(value, (list, tuple)):
        raise TypeError("peers must be a list")
    entries = []
    for entry in value:
        if not isinstance(entry, str):
            raise TypeError("peer must be text")
        if entry.strip():
            parse_peer(entry)
            entries.append(entry.strip())
    entries = list(dict.fromkeys(entries))
    if len(entries) > MAX_EXTRA_PEERS:
        raise ValueError(f"Add at most {MAX_EXTRA_PEERS} extra peers.")
    return tuple(entries)


def _bind_host(value):
    if not isinstance(value, str):
        raise TypeError("bind host must be text")
    text = value.strip()
    if len(text) > 256 or any(ch.isspace() for ch in text):
        raise ValueError("Bind address must be an IP literal or empty for automatic.")
    if text:
        import ipaddress
        try:
            ipaddress.ip_address(text)
        except ValueError as error:
            raise ValueError("Bind address must be a valid IPv4/IPv6 literal or empty.") from error
    return text


_VALIDATORS = {
    "appearance": _choice(APPEARANCES),
    "start_on_add": _bool,
    "max_connections": _int_range(4, 128, "Connections must be a whole number from 4 to 128."),
    "listen_port": _int_range(0, 65535, "Port must be 0 (automatic) or 1 to 65535."),
    "port_mapping": _bool,
    "encryption": _choice(ENCRYPTION),
    "transport": _choice(TRANSPORTS),
    "ipv6": _bool,
    "use_trackers": _bool,
    "use_dht": _bool,
    "use_lsd": _bool,
    "use_pex": _bool,
    "use_webseeds": _bool,
    "network_priors": _bool,
    "extra_peers": _peers,
    "metadata_timeout": _timeout,
    "max_download_rate": _int_range(0, 1024 * 1024 * 1024, "Download cap must be 0 or bytes/s up to 1 GiB/s."),
    "max_upload_rate": _int_range(0, 1024 * 1024 * 1024, "Upload cap must be 0 or bytes/s up to 1 GiB/s."),
    "sequential": _bool,
    "bind_host": _bind_host,
}


def _validate(name, value):
    return _VALIDATORS[name](value)


def download_options(settings: Settings, *, concurrency: int = 4) -> dict:
    """Keyword arguments for ``client.download`` / ``magnet.download_magnet``.

    Connection count is the only knob that interacts with another engine bound
    (``concurrency <= max_connections``), so it is clamped here.
    """
    return dict(
        max_connections=settings.max_connections,
        concurrency=max(1, min(concurrency, settings.max_connections)),
        listen_port=settings.listen_port,
        port_mapping=settings.port_mapping,
        encryption=settings.encryption,
        transport=settings.transport,
        ipv6=settings.ipv6,
        use_trackers=settings.use_trackers,
        use_dht=settings.use_dht,
        use_lsd=settings.use_lsd,
        use_pex=settings.use_pex,
        use_webseeds=settings.use_webseeds,
        max_download_rate=float(settings.max_download_rate),
        max_upload_rate=float(settings.max_upload_rate),
        sequential=settings.sequential,
        bind_host=settings.bind_host or None,
    )


def extra_peer_addresses(settings: Settings) -> list[tuple[str, int]]:
    return [parse_peer(entry) for entry in settings.extra_peers]
