"""Reciprocity-aware bounded outbound Tit-for-Tat choke controller (BEP 3).

Maintains up to `active_slots` simultaneously unchoked outbound peers:
`(active_slots - 1)` regular slots ranked by marginal download reciprocity
(verified bytes received weighted by return per uploaded byte), plus 1
optimistic slot that rotates faster during cold start to discover reciprocal
peers early. When `dynamic_slots=True`, `active_slots` scales smoothly with
observed upload bandwidth within `[min_slots, max_slots]`.
"""
import math
from time import monotonic


class ChokeController:
    def __init__(self, *, max_slots=4, min_slots=None, dynamic_slots=False,
                 rechoke_interval=10.0, optimistic_interval=30.0,
                 cold_optimistic_interval=10.0, cold_start_seconds=60.0,
                 clock=monotonic):
        if not 1 <= max_slots <= 16:
            raise ValueError("max_slots must be 1..16")
        if min_slots is None:
            min_slots = min(4, max_slots) if dynamic_slots else max_slots
        if not 1 <= min_slots <= max_slots:
            raise ValueError("require 1 <= min_slots <= max_slots")
        if rechoke_interval <= 0 or optimistic_interval <= 0 or cold_optimistic_interval <= 0:
            raise ValueError("intervals must be positive")
        self.max_slots = max_slots
        self.min_slots = min_slots
        self.dynamic_slots = bool(dynamic_slots)
        self.active_slots = min_slots if dynamic_slots else max_slots
        self.rechoke_interval = rechoke_interval
        self.optimistic_interval = optimistic_interval
        self.cold_optimistic_interval = min(cold_optimistic_interval, optimistic_interval)
        self.cold_start_seconds = max(0.0, float(cold_start_seconds))
        self.clock = clock
        self.started_at = clock()
        self.last_rechoke: float | None = None
        self.last_optimistic: float | None = None
        self.optimistic_peer = None
        self.optimistic_cursor = 0
        self.unchoked: set = set()
        self._last_verified: dict = {}
        self._last_uploaded: dict = {}

    def _update_dynamic_slots(self, ul_deltas: dict, elapsed: float):
        if not self.dynamic_slots or elapsed <= 0.0:
            return
        total_ul = sum(ul_deltas.values())
        upload_kib_s = (total_ul / elapsed) / 1024.0
        # Standard sqrt-bandwidth slot scaling: ~128 KiB/s -> 4, ~512 KiB/s -> 8, ~1.1 MiB/s -> 12.
        target = int(round(math.sqrt(max(upload_kib_s, 1.0) / 8.0)))
        self.active_slots = max(self.min_slots, min(self.max_slots, target))

    def select_unchoked(self, interested_peers, observations, *,
                        uploaded_by_peer: dict | None = None) -> set:
        """Choose up to active_slots interested peers to unchoke."""
        interested = list(interested_peers)
        if not interested:
            self.unchoked.clear()
            self.optimistic_peer = None
            return set()

        now = self.clock()
        dl_deltas = {}
        ul_deltas = {}
        for addr in interested:
            obs = observations.get(addr)
            total_dl = obs.verified_bytes if obs is not None else 0
            dl_deltas[addr] = max(0, total_dl - self._last_verified.get(addr, 0))
            if uploaded_by_peer is not None:
                total_ul = uploaded_by_peer.get(addr, 0)
                ul_deltas[addr] = max(0, total_ul - self._last_uploaded.get(addr, 0))
            else:
                ul_deltas[addr] = 0

        rechoke_due = self.last_rechoke is not None and now - self.last_rechoke >= self.rechoke_interval
        if rechoke_due:
            self._update_dynamic_slots(ul_deltas, now - self.last_rechoke)

        slot_budget = self.active_slots if self.dynamic_slots else self.max_slots
        regular_cap = max(0, slot_budget - 1) if len(interested) > slot_budget else slot_budget

        def reciprocity_key(addr):
            dl = dl_deltas[addr]
            ul = ul_deltas[addr]
            obs = observations.get(addr)
            total = obs.verified_bytes if obs is not None else 0
            # Marginal return: dl * (dl / max(ul, 64 KiB)) rewards peers that
            # return more verified bytes per uploaded KiB while preferring volume.
            marginal = (dl * dl) / max(ul, 65536)
            return (dl > 0, marginal, dl, total)

        ranked = sorted(interested, key=reciprocity_key, reverse=True)
        chosen = set(ranked[:regular_cap])

        if len(chosen) < slot_budget:
            remaining = [a for a in interested if a not in chosen]
            if remaining:
                reciprocators = sum(1 for a in chosen if dl_deltas[a] > 0)
                in_cold_start = (
                    (now - self.started_at < self.cold_start_seconds)
                    or (reciprocators < regular_cap)
                )
                opt_interval = self.cold_optimistic_interval if in_cold_start else self.optimistic_interval
                if (self.optimistic_peer not in remaining
                        or self.last_optimistic is None
                        or now - self.last_optimistic >= opt_interval):
                    self.optimistic_peer = remaining[self.optimistic_cursor % len(remaining)]
                    self.optimistic_cursor += 1
                    self.last_optimistic = now
                chosen.add(self.optimistic_peer)

        if self.last_rechoke is None or now - self.last_rechoke >= self.rechoke_interval:
            for addr in interested:
                obs = observations.get(addr)
                self._last_verified[addr] = obs.verified_bytes if obs is not None else 0
                if uploaded_by_peer is not None:
                    self._last_uploaded[addr] = uploaded_by_peer.get(addr, 0)
            self.last_rechoke = now

        self.unchoked = chosen
        return chosen

    async def rebalance(self, sessions: dict, observations: dict, *, force=False):
        """Apply choke/unchoke decisions across active outbound sessions."""
        now = self.clock()
        interested = [addr for addr, peer in sessions.items()
                      if peer.handshake_done and peer.peer_interested and not peer.writer.is_closing()]
        slot_budget = self.active_slots if self.dynamic_slots else self.max_slots
        if not force and self.last_rechoke is not None and now - self.last_rechoke < self.rechoke_interval:
            # Fast-path: immediately unchoke a newly interested peer if slots are free.
            if len(self.unchoked & set(interested)) >= slot_budget:
                return
        uploaded_by_peer = {addr: peer.sent_bytes for addr, peer in sessions.items()}
        chosen = self.select_unchoked(interested, observations, uploaded_by_peer=uploaded_by_peer)
        for addr, peer in tuple(sessions.items()):
            if not peer.handshake_done or peer.writer.is_closing():
                continue
            should_choke = addr not in chosen
            if peer.am_choking != should_choke:
                try:
                    await peer.set_choking(should_choke)
                except OSError:
                    pass
