"""Bounded outbound Tit-for-Tat choke controller (BEP 3 reciprocity).

Maintains at most `max_slots` simultaneously unchoked outbound peers:
`(max_slots - 1)` regular slots ranked by recent verified download bytes from
each peer, plus 1 optimistic slot that rotates periodically so newly connected
leechers can prove reciprocity.
"""
from time import monotonic


class ChokeController:
    def __init__(self, *, max_slots=4, rechoke_interval=10.0, optimistic_interval=30.0,
                 clock=monotonic):
        if not 1 <= max_slots <= 16:
            raise ValueError("max_slots must be 1..16")
        if rechoke_interval <= 0 or optimistic_interval <= 0:
            raise ValueError("intervals must be positive")
        self.max_slots = max_slots
        self.rechoke_interval = rechoke_interval
        self.optimistic_interval = optimistic_interval
        self.clock = clock
        self.last_rechoke = 0.0
        self.last_optimistic = 0.0
        self.optimistic_peer = None
        self.optimistic_cursor = 0
        self.unchoked: set = set()
        self._last_verified: dict = {}

    def select_unchoked(self, interested_peers, observations) -> set:
        """Choose up to max_slots interested peers to unchoke."""
        interested = list(interested_peers)
        if not interested:
            self.unchoked.clear()
            self.optimistic_peer = None
            return set()

        now = self.clock()
        # Measure delta verified bytes since last rechoke for recency-weighted reciprocity.
        deltas = {}
        for addr in interested:
            obs = observations.get(addr)
            total = obs.verified_bytes if obs is not None else 0
            prev = self._last_verified.get(addr, 0)
            deltas[addr] = max(0, total - prev)

        regular_cap = max(0, self.max_slots - 1) if len(interested) > self.max_slots else self.max_slots
        ranked = sorted(interested, key=lambda a: (deltas[a], observations.get(a).verified_bytes if a in observations else 0),
                        reverse=True)
        chosen = set(ranked[:regular_cap])

        if len(chosen) < self.max_slots:
            remaining = [a for a in interested if a not in chosen]
            if remaining:
                if (self.optimistic_peer not in remaining
                        or now - self.last_optimistic >= self.optimistic_interval):
                    self.optimistic_peer = remaining[self.optimistic_cursor % len(remaining)]
                    self.optimistic_cursor += 1
                    self.last_optimistic = now
                chosen.add(self.optimistic_peer)

        if now - self.last_rechoke >= self.rechoke_interval:
            for addr in interested:
                obs = observations.get(addr)
                self._last_verified[addr] = obs.verified_bytes if obs is not None else 0
            self.last_rechoke = now

        self.unchoked = chosen
        return chosen

    async def rebalance(self, sessions: dict, observations: dict, *, force=False):
        """Apply choke/unchoke decisions across active outbound sessions."""
        now = self.clock()
        interested = [addr for addr, peer in sessions.items()
                      if peer.handshake_done and peer.peer_interested and not peer.writer.is_closing()]
        if not force and self.last_rechoke > 0 and now - self.last_rechoke < self.rechoke_interval:
            # Fast-path: immediately unchoke a newly interested peer if slots are free.
            if len(self.unchoked & set(interested)) >= self.max_slots:
                return
        chosen = self.select_unchoked(interested, observations)
        for addr, peer in tuple(sessions.items()):
            if not peer.handshake_done or peer.writer.is_closing():
                continue
            should_choke = addr not in chosen
            if peer.am_choking != should_choke:
                try:
                    await peer.set_choking(should_choke)
                except OSError:
                    pass
