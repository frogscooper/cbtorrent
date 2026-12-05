"""Opt-in privacy-safe local network priors for FlowNet.

Stores only aggregate, non-identifying link statistics (typical TCP connect p90,
learned slot ceiling, and discovery-source yield ratios). Never stores IP
addresses, peer IDs, torrent info hashes, or filenames.
"""
import json
import math
import os
from pathlib import Path
import tempfile

MAX_PRIOR_BYTES = 8 * 1024
ALLOWED_SOURCES = frozenset({"explicit", "tracker", "pex", "dht", "unknown"})
MAX_PRIOR_WEIGHT = 6.0  # Cap prior strength so live swarm evidence always dominates.
LINEAR_PRIOR_DIM = 13   # 1 bias + 12 canonical dimensionless features
LINEAR_PRIOR_DAMP = 0.35
LINEAR_PRIOR_CLAMP = 0.40


def _sanitize_linear_prior(values, *, damp: float = 1.0) -> list[float] | None:
    if not isinstance(values, (list, tuple)) or len(values) != LINEAR_PRIOR_DIM:
        return None
    out = []
    for v in values:
        if not isinstance(v, (int, float)) or isinstance(v, bool) or not math.isfinite(v):
            return None
        clamped = max(-LINEAR_PRIOR_CLAMP, min(LINEAR_PRIOR_CLAMP, float(v) * damp))
        out.append(round(clamped, 4))
    return out


def default_network_priors_path() -> Path:
    return Path.home() / ".cbtorrent" / "network_priors.json"


class NetworkPriors:
    """Atomic, bounded persistence for non-identifying local link priors."""

    def __init__(self, path: Path):
        self.path = Path(path)

    def load(self) -> dict:
        try:
            if not self.path.exists() or self.path.is_symlink():
                return {}
            if self.path.stat().st_size > MAX_PRIOR_BYTES:
                return {}
            raw = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, ValueError, UnicodeDecodeError):
            return {}
        if not isinstance(raw, dict) or raw.get("version") != 1:
            return {}
        out = {}
        cp90 = raw.get("connect_p90_s")
        if isinstance(cp90, (int, float)) and math.isfinite(cp90) and 0.005 <= cp90 <= 10.0:
            out["connect_p90_s"] = float(cp90)
        slots = raw.get("accepted_slots")
        if type(slots) is int and 2 <= slots <= 64:
            out["accepted_slots"] = slots
        sy = raw.get("source_yield")
        if isinstance(sy, dict):
            clean = {}
            for key, pair in sy.items():
                if not isinstance(key, str) or ":" not in key:
                    continue
                src, fam = key.split(":", 1)
                if src not in ALLOWED_SOURCES or fam not in ("v4", "v6"):
                    continue
                if (isinstance(pair, list) and len(pair) == 2
                        and all(isinstance(v, (int, float)) and math.isfinite(v) for v in pair)):
                    succ, att = float(pair[0]), float(pair[1])
                    if 0.0 <= succ <= att and att > 0.0:
                        # Decay weight so a stale prior never overrides the current swarm.
                        scale = min(1.0, MAX_PRIOR_WEIGHT / att)
                        clean[(src, fam == "v6")] = [max(0.5, succ * scale), max(1.0, att * scale)]
            if clean:
                out["source_yield"] = clean
        for key in ("win_linear", "hazard_linear"):
            vec = _sanitize_linear_prior(raw.get(key))
            if vec is not None:
                out[key] = vec
        return out

    def save(self, *, connect_p90_s: float | None = None,
             accepted_slots: int | None = None,
             source_yield: dict | None = None,
             win_linear: list[float] | None = None,
             hazard_linear: list[float] | None = None) -> bool:
        data = {"version": 1}
        if connect_p90_s is not None and math.isfinite(connect_p90_s) and 0.005 <= connect_p90_s <= 10.0:
            data["connect_p90_s"] = round(float(connect_p90_s), 4)
        if type(accepted_slots) is int and 2 <= accepted_slots <= 64:
            data["accepted_slots"] = accepted_slots
        if source_yield:
            encoded = {}
            for (src, is_v6), stats in source_yield.items():
                if src not in ALLOWED_SOURCES:
                    continue
                succ, att = float(stats[0]), float(stats[1])
                if 0.0 <= succ <= att and att > 0.0:
                    scale = min(1.0, MAX_PRIOR_WEIGHT / att)
                    encoded[f"{src}:{'v6' if is_v6 else 'v4'}"] = [
                        round(succ * scale, 3), round(att * scale, 3),
                    ]
            if encoded:
                data["source_yield"] = encoded
        if win_linear is not None:
            vec = _sanitize_linear_prior(win_linear, damp=LINEAR_PRIOR_DAMP)
            if vec is not None:
                data["win_linear"] = vec
        if hazard_linear is not None:
            vec = _sanitize_linear_prior(hazard_linear, damp=LINEAR_PRIOR_DAMP)
            if vec is not None:
                data["hazard_linear"] = vec
        if len(data) <= 1:
            return False
        payload = json.dumps(data, separators=(",", ":")).encode("utf-8")
        if len(payload) > MAX_PRIOR_BYTES:
            return False
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            if self.path.is_symlink():
                return False
            fd, tmp = tempfile.mkstemp(dir=self.path.parent, prefix=".priors-")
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
            return False
        return True
