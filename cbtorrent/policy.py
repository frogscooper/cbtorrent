"""The policy boundary takes observations only, never future peer performance."""
from dataclasses import dataclass, field
from typing import Protocol, Sequence
import math


@dataclass
class Observation:
    verified_bytes: int = 0
    seconds: float = 0.0
    failures: int = 0
    samples: int = 0
    reward_sum: float = 0.0
    wire_bytes: int = 0

    def record(self, verified_bytes, seconds, wire_bytes, failed=False):
        self.verified_bytes += verified_bytes
        self.seconds += seconds
        self.wire_bytes += wire_bytes
        self.failures += int(failed)
        self.samples += 1
        speed = verified_bytes / max(seconds, 0.001)
        # Bounded goodput reward with an explicit penalty for non-useful bytes.
        efficiency = verified_bytes / max(wire_bytes, 1)
        self.reward_sum += max(0.0, speed / (speed + 1024 * 1024) - 0.2 * (1 - efficiency))


class PeerPolicy(Protocol):
    def choose(self, peers: Sequence[tuple[str, int]], observations: dict) -> tuple[str, int]: ...


class ThroughputPolicy:
    """Explore each peer once, then use observed verified throughput."""

    def choose(self, peers, observations):
        unseen = [peer for peer in peers if peer not in observations]
        if unseen:
            return unseen[0]
        return max(peers, key=lambda peer: observations[peer].verified_bytes /
                   max(observations[peer].seconds, 0.001) /
                   (1 + observations[peer].failures))


class BanditPolicy:
    """UCB1-style online learning with a bounded throughput/overhead reward.

    This is a non-contextual multi-armed bandit, not a pretrained predictor.
    State is per download; unseen peers receive initial exploration.
    """

    def __init__(self, exploration=0.25):
        if not math.isfinite(exploration) or exploration < 0:
            raise ValueError("exploration must be finite and nonnegative")
        self.exploration = exploration

    def choose(self, peers, observations):
        for peer in peers:
            if peer not in observations or observations[peer].samples == 0:
                return peer
        total = max(2, sum(item.samples for item in observations.values()))
        return max(peers, key=lambda peer: observations[peer].reward_sum / observations[peer].samples
                   + self.exploration * math.sqrt(2 * math.log(total) / observations[peer].samples))


@dataclass
class ActiveTransfer:
    index: int
    size: int
    received: int
    last_progress: float


@dataclass(frozen=True)
class SchedulingContext:
    now: float
    unclaimed_count: int
    missing: dict[int, int]
    available: dict[tuple[str, int], frozenset[int]]
    active: dict[tuple[str, int], ActiveTransfer]
    concurrency: int
    piece_size: int = 16384
    total_pieces: int = 0
    unexplored_count: int = 0
    max_connections: int = 16
    avail_counts: dict[tuple[str, int], int] = field(default_factory=dict)


@dataclass
class ServiceModel:
    """Exponentially weighted least squares: seconds = cost * 16-KiB units.

    Fit only verified transfer durations, excluding connection setup. The small
    model has constant memory and does not need a numerical dependency.
    """
    forgetting: float = 0.8
    xx: float = 0.0
    xy: float = 0.0
    yy: float = 0.0
    mass: float = 0.0
    samples: int = 0

    def update(self, size, seconds):
        if size <= 0 or not math.isfinite(seconds) or seconds <= 0:
            raise ValueError("training requires positive bytes and finite positive time")
        x = size / 16384
        decay = self.forgetting
        self.xx = decay * self.xx + x * x
        self.xy = decay * self.xy + x * seconds
        self.yy = decay * self.yy + seconds * seconds
        self.mass = decay * self.mass + 1
        self.samples += 1

    def predict(self, size):
        if not self.samples:
            return None
        return max(0.0001, self.xy / self.xx * size / 16384)

    def relative_error(self):
        if self.samples < 2:
            return 0.25
        residual = max(0.0, self.yy - self.xy * self.xy / self.xx)
        return min(1.0, math.sqrt(residual / max(self.yy, 1e-12)))


class AdaptivePolicy:
    """Recent learned service costs, bounded exploration, and tail deferral.

    The regression is an online prediction model, not a contextual-bandit regret
    guarantee. The planner uses only observed availability and in-flight progress.
    """

    def __init__(self, *, forgetting=0.8, defer=True):
        if not math.isfinite(forgetting) or not 0 < forgetting <= 1:
            raise ValueError("forgetting must be in (0, 1]")
        self.forgetting = forgetting
        self.defer = defer
        self.models = {}
        self.fallback = ThroughputPolicy()

    def observe(self, peer, size, seconds):
        model = self.models.setdefault(peer, ServiceModel(self.forgetting))
        model.update(size, seconds)

    def choose(self, peers, observations):
        unseen = [peer for peer in peers if peer not in self.models]
        if unseen:
            return unseen[0]
        return min(peers, key=lambda p: self.models[p].predict(16384))

    def choose_with_context(self, peers, observations, context):
        known = [p for p in peers if p in self.models]
        unseen = [p for p in peers if p not in self.models]
        # Explore once while enough work remains to amortize discovering a peer.
        # No late UCB optimism sends a tail piece back to a proven slow peer.
        if unseen and (not known or context.unclaimed_count > 2 * context.concurrency):
            return unseen[0]
        if not known:
            return self.fallback.choose(peers, observations)
        peer = min(known, key=lambda p: self.models[p].predict(16384))
        if not self.defer or not context.active or context.unclaimed_count > context.concurrency:
            return peer
        useful = context.available.get(peer, frozenset()) & context.missing.keys()
        if not useful:
            return peer
        model = self.models[peer]
        # Compare a conservative busy-peer prediction to an optimistic idle one.
        idle_time = min(model.predict(context.missing[i]) for i in useful)
        idle_time *= max(0.5, 1 - model.relative_error())
        for other, active in context.active.items():
            busy_model = self.models.get(other)
            if busy_model is None or busy_model.samples < 2:
                continue
            if not context.missing.keys() <= context.available.get(other, frozenset()):
                continue
            if context.now - active.last_progress > max(0.1, 2 * busy_model.predict(16384)):
                continue  # A silent/stalled peer must not hold up fallback work.
            remaining_bytes = max(0, active.size - active.received) + sum(context.missing.values())
            busy_time = busy_model.predict(remaining_bytes) * (1 + busy_model.relative_error())
            if busy_time < 0.9 * idle_time:
                return None
        return peer


class LearnedPolicy:
    """Online-learned transfer control: per-peer rates, request windows, and slot count.

    Three estimates are learned during the download, from its own verified pieces:

    1. Each peer's delivery rate, an EWMA of verified bytes per transfer second.
    2. That peer's request window: enough blocks in flight to cover `queue_seconds`
       at its learned rate (bandwidth-delay sizing). A window-limited peer delivers
       about window/RTT, so the next window grows by queue_seconds/RTT until the
       peer's real capacity, not the window, limits the rate.
    3. The number of concurrent transfer slots, by noisy hill climbing on measured
       aggregate goodput (payload bytes per second, counted per block): try more
       slots for one epoch, keep them only if goodput rose by `min_gain`,
       otherwise return to the previous count and wait.

    Unknown peers get one exploration piece while enough work remains; then
    slots go to the fastest learned peers. Near the end, a piece is not handed to
    a peer whose learned rate would finish it well after all other remaining work
    (it is deferred to a faster peer instead). Nothing is pretrained or fitted to
    benchmark scenarios. `clock` is injectable so tests are deterministic.
    """

    stream = True  # the client keeps each connection busy across pieces

    def __init__(self, *, start_slots=8, max_slots=14, epoch_seconds=2.0, min_gain=0.05,
                 queue_seconds=1.5, initial_window=16, max_window=64, rate_weight=0.5,
                 clock=None):
        if not 1 <= start_slots <= max_slots <= 64:
            raise ValueError("require 1 <= start_slots <= max_slots <= 64")
        if not all(math.isfinite(x) and x > 0 for x in (epoch_seconds, queue_seconds)):
            raise ValueError("epoch_seconds and queue_seconds must be positive and finite")
        if not 0 <= min_gain < 1 or not 0 < rate_weight <= 1:
            raise ValueError("min_gain must be in [0, 1) and rate_weight in (0, 1]")
        if not 1 <= initial_window <= max_window <= 128:
            raise ValueError("require 1 <= initial_window <= max_window <= 128")
        from time import perf_counter
        self.clock = clock or perf_counter
        self.max_slots, self.epoch_seconds, self.min_gain = max_slots, epoch_seconds, min_gain
        self.queue_seconds, self.initial_window, self.max_window = queue_seconds, initial_window, max_window
        self.rate_weight = rate_weight
        self.rates = {}       # peer -> EWMA bytes/second over transfer time
        self.samples = {}
        self.slots = start_slots
        self.accepted = start_slots   # last count whose goodput was confirmed
        self.reference = None         # goodput (bytes/s) measured at `accepted`
        self.trial = False            # this epoch tests slots > accepted
        self.cooldown = 0
        self.epoch_start = None
        self.epoch_bytes = 0
        self.total_bytes = 0
        self.recent_goodput = None    # last epoch's goodput, for the tail rule
        self.deferrals = 0
        self.stops = 0
        self.rotations = 0
        self.abandons = 0
        self.history = []             # (slots, goodput) per finished epoch, for reports

    # Learning ----------------------------------------------------------------------

    def observe(self, peer, size, seconds):
        if size <= 0 or not math.isfinite(seconds) or seconds <= 0:
            raise ValueError("training requires positive bytes and finite positive time")
        rate = size / seconds
        old = self.rates.get(peer)
        self.rates[peer] = rate if old is None else (1 - self.rate_weight) * old + self.rate_weight * rate
        self.samples[peer] = self.samples.get(peer, 0) + 1

    def record_bytes(self, size):
        """Payload progress as blocks arrive: a smoother goodput signal than pieces."""
        now = self.clock()
        if self.epoch_start is None:
            self.epoch_start = now
        self.epoch_bytes += size
        self.total_bytes += size
        self._maybe_end_epoch(now)

    def _maybe_end_epoch(self, now):
        if self.epoch_start is None or now - self.epoch_start < self.epoch_seconds:
            return
        goodput = self.epoch_bytes / (now - self.epoch_start)
        self.recent_goodput = goodput
        self.history.append((self.slots, round(goodput)))
        if len(self.history) > 64:
            del self.history[0]
        self.epoch_start, self.epoch_bytes = now, 0
        if self.trial:
            if goodput > self.reference * (1 + self.min_gain):
                self.accepted, self.reference = self.slots, goodput
            else:
                self.slots, self.cooldown = self.accepted, 2
            self.trial = False
        elif self.reference is None or self.slots == self.accepted:
            # Track drift at the accepted count, so a growing swarm is not
            # compared to a stale, low reference.
            self.reference = goodput if self.reference is None else max(goodput, 0.5 * self.reference + 0.5 * goodput)
        if self.cooldown:
            self.cooldown -= 1
        elif not self.trial and self.slots < self.max_slots:
            self.slots = min(self.max_slots, 2 * self.slots)
            self.trial = True

    # Decisions ---------------------------------------------------------------------

    def target_concurrency(self):
        self._maybe_end_epoch(self.clock())
        return self.slots

    def pipeline_for(self, peer):
        rate = self.rates.get(peer)
        if rate is None:
            return self.initial_window
        return max(4, min(self.max_window, math.ceil(rate * self.queue_seconds / 16384)))

    def choose(self, peers, observations):
        unseen = [p for p in peers if p not in self.rates
                  and not (p in observations and observations[p].failures)]
        if unseen:
            return unseen[0]
        return max(peers, key=lambda p: self.rates.get(p, 0.0) / (1 + observations.get(p, Observation()).failures))

    def choose_with_context(self, peers, observations, context):
        known = [p for p in peers if p in self.rates]
        unseen = [p for p in peers if p not in self.rates]
        # Exploring costs one piece at an unknown speed; skip it near the tail,
        # where a slow newcomer would hold the last piece.
        if unseen and (not known or context.unclaimed_count > 2 * context.concurrency):
            return unseen[0]
        if not known:
            return self.choose(peers, observations)
        peer = max(known, key=lambda p: self.rates[p] / (1 + observations.get(p, Observation()).failures))
        if context.active and self.too_slow_for_tail(peer, context):
            self.deferrals += 1
            return None
        return peer

    def too_slow_for_tail(self, peer, context):
        """Would one more piece from peer finish well after all other remaining work?"""
        if not self.recent_goodput or context.unclaimed_count > 2 * context.concurrency:
            return False
        piece_time = context.piece_size / self.rates[peer]
        in_flight = sum(max(0, a.size - a.received) for a in context.active.values())
        finish_time = (context.unclaimed_count * context.piece_size + in_flight) / self.recent_goodput
        return piece_time > 2 * finish_time

    def continue_stream(self, peer, context, idle):
        """May a streaming peer claim another piece? (Called before each claim.)"""
        rate = self.rates.get(peer)
        if rate is None:
            return True  # still delivering its first piece; nothing learned yet
        if self.too_slow_for_tail(peer, context):
            self.stops += 1
            return False
        if len(context.active) >= context.concurrency:
            # Every slot is busy: hand this slot to a much faster idle peer.
            if any(self.rates.get(other, 0.0) > 2 * rate for other in idle):
                self.rotations += 1
                return False
        return True

    def abandon(self, peer, rate, context, idle):
        """End a slow stream mid-piece? rate is its measured payload rate so far."""
        active = context.active.get(peer)
        if active is None or rate <= 0 or not self.recent_goodput:
            return False
        projected = max(0, active.size - active.received) / rate
        if projected < 2.0:
            return False  # nearly done: finishing is cheaper than starting over
        in_flight = sum(max(0, a.size - a.received) for a in context.active.values())
        finish_time = (context.unclaimed_count * context.piece_size + in_flight) / self.recent_goodput
        if projected > 3 * finish_time:
            self.abandons += 1
            return True
        if len(context.active) >= context.concurrency and any(self.rates.get(o, 0.0) > 4 * rate for o in idle):
            self.abandons += 1
            return True
        return False

    def diagnostics(self):
        return dict(slots=self.slots, accepted_slots=self.accepted, deferrals=self.deferrals,
                    abandons=self.abandons,
                    tail_stops=self.stops, rotations=self.rotations,
                    learned_peers=len(self.rates), epochs=list(self.history),
                    median_window=sorted(self.pipeline_for(p) for p in self.rates)[len(self.rates) // 2]
                    if self.rates else None)


class PlannedHeuristic(AdaptivePolicy):
    """Evaluation ablation: the same planner with lifetime throughput estimates."""

    def choose_with_context(self, peers, observations, context):
        for peer, observation in observations.items():
            if observation.verified_bytes:
                model = ServiceModel()
                model.update(observation.verified_bytes, observation.seconds)
                model.samples = observation.samples
                self.models[peer] = model
        return super().choose_with_context(peers, observations, context)

    def observe(self, peer, size, seconds):
        pass


class OptimisticPolicy(AdaptivePolicy):
    """EWLS ranking with an optimistic residual discount among known peers.

    score = predict(piece) * (1 - beta * relative_error()); pick the minimum.
    Unseen exploration matches AdaptivePolicy. Deferral stays off in v1 so the
    residual term is not mixed with busy-peer wait logic.
    """

    def __init__(self, *, beta=0.25, forgetting=0.8):
        if not math.isfinite(beta) or not 0 <= beta <= 0.5:
            raise ValueError("beta must be finite and in [0, 0.5]")
        super().__init__(forgetting=forgetting, defer=False)
        self.beta = beta

    def observe(self, peer, size, seconds):
        model = self.models.get(peer) or ServiceModel(self.forgetting)
        model.update(size, seconds)
        self.models[peer] = model

    def score(self, peer, size=16384):
        model = self.models[peer]
        return model.predict(size) * (1 - self.beta * model.relative_error())

    def choose(self, peers, observations):
        unseen = [peer for peer in peers if peer not in self.models]
        if unseen:
            return unseen[0]
        return min(peers, key=self.score)

    def choose_with_context(self, peers, observations, context):
        known = [p for p in peers if p in self.models]
        unseen = [p for p in peers if p not in self.models]
        if unseen and (not known or context.unclaimed_count > 2 * context.concurrency):
            return unseen[0]
        if not known:
            return self.fallback.choose(peers, observations)
        return min(known, key=lambda peer: self.score(peer, context.piece_size))


@dataclass
class ResponsiveModel(ServiceModel):
    """Reset stale history only after two consistent, large prediction errors.

    A single outlier still receives the ordinary exponentially weighted update.
    The second sample is compared to the frozen pre-change prediction, avoiding
    a moving threshold. No timing or peer identity from a fixture is used.
    """
    pending: tuple | None = None
    resets: int = 0

    def update(self, size, seconds):
        if size <= 0 or not math.isfinite(seconds) or seconds <= 0:
            raise ValueError("training requires positive bytes and finite positive time")
        cost = seconds / (size / 16384)
        reference = self.pending[0] if self.pending else self.predict(16384)
        direction = 0 if reference is None else (1 if cost > 2 * reference else
                                                 -1 if cost < reference / 2 else 0)
        if self.pending and direction == self.pending[1] and direction:
            _, _, old_size, old_seconds = self.pending
            self.xx = self.xy = self.yy = self.mass = 0.0
            self.samples -= 1  # Reinsert the first change sample, once.
            super().update(old_size, old_seconds)
            self.pending = None
            self.resets += 1
        else:
            self.pending = (reference, direction, size, seconds) if direction else None
        super().update(size, seconds)


@dataclass
class EWMAModel:
    """Stronger simple baseline: an EWMA of seconds per 16 KiB."""
    forgetting: float = 0.8
    cost: float | None = None
    samples: int = 0

    def update(self, size, seconds):
        if size <= 0 or not math.isfinite(seconds) or seconds <= 0:
            raise ValueError("training requires positive bytes and finite positive time")
        cost = seconds / (size / 16384)
        self.cost = cost if self.cost is None else self.forgetting * self.cost + (1 - self.forgetting) * cost
        self.samples += 1

    def predict(self, size):
        return None if self.cost is None else max(0.0001, self.cost * size / 16384)

    def relative_error(self):
        return 0.25


class RecoveryPolicy(AdaptivePolicy):
    """Revisit stale cached peers with a verified-byte exploration budget.

    At most 1/16 of bytes already verified may be committed to revisits. They
    fetch useful, unclaimed pieces, never duplicates. This is a byte allocation
    bound, not a guarantee on elapsed time: a probe may still stall until the
    engine's existing deadlines. Initial discovery is outside this budget.
    """

    def __init__(self, *, model_factory=ResponsiveModel, probe=True):
        super().__init__(defer=False)
        self.model_factory = model_factory
        self.probe = probe
        self.epoch = 0
        self.last_seen = {}
        self.verified_bytes = 0
        self.probe_bytes = 0
        self.probes = 0
        self.probe_intervals = {}
        self.pending_probes = {}

    def diagnostics(self):
        return dict(probes=self.probes, reserved_probe_bytes=self.probe_bytes,
                    training_bytes=self.verified_bytes,
                    model_resets=sum(getattr(m, "resets", 0) for m in self.models.values()))

    def observe(self, peer, size, seconds):
        model = self.models.setdefault(peer, self.model_factory(self.forgetting))
        model.update(size, seconds)
        expected = self.pending_probes.pop(peer, None)
        if expected is not None:
            cost = seconds / (size / 16384)
            interval = self.probe_intervals.get(peer, 16)
            # Unchanged peers need fewer revisits. A material change sets
            # interval 1 so the next epoch can re-admit a confirmation probe.
            self.probe_intervals[peer] = min(256, interval * 2) if expected / 2 <= cost <= 2 * expected else 1
        self.epoch += 1
        self.last_seen[peer] = self.epoch
        self.verified_bytes += size

    def choose_with_context(self, peers, observations, context):
        best = super().choose_with_context(peers, observations, context)
        if (not self.probe or best not in self.models
                or context.unclaimed_count <= 4 * context.concurrency
                or self.probe_bytes + context.piece_size > self.verified_bytes / 16):
            return best
        best_time = self.models[best].predict(context.piece_size)
        # Avoid an expensive known slow probe when too little work remains to
        # amortize it. This is a prediction gate, not a runtime time budget.
        horizon = best_time * context.unclaimed_count / context.concurrency
        stale = [p for p in peers if p != best and p in self.models
                 and p in context.available  # Only cached sessions; no reconnection cost.
                 and self.epoch - self.last_seen.get(p, self.epoch) >= self.probe_intervals.get(p, 16)
                 and self.models[p].predict(context.piece_size) <= 0.2 * horizon]
        if not stale:
            return best
        peer = self.select_probe(stale, best, context)
        if peer is None:
            return best
        self.reserve_probe(peer, best, context)
        return peer

    def select_probe(self, stale, best, context):
        return min(stale, key=lambda p: self.last_seen[p])

    def reserve_probe(self, peer, best, context):
        self.last_seen[peer] = self.epoch  # Reserve before another concurrent decision.
        self.pending_probes[peer] = self.models[peer].predict(16384)
        self.probe_bytes += context.piece_size
        self.probes += 1


class TimeBudgetPolicy(RecoveryPolicy):
    """Charge revisits for predicted extra service time, then settle on outcome.

    Credit is a fraction of observed service time plus estimated remaining work.
    Pending probes reserve credit before another slot can spend it. A successful
    recovery can release the reservation; a slow/failed attempt can overspend it
    and block subsequent probes. This is admission control, not a time guarantee.
    """

    def __init__(self, *, time_fraction=0.02):
        if not math.isfinite(time_fraction) or not 0 <= time_fraction <= 1:
            raise ValueError("time_fraction must be finite and in [0, 1]")
        super().__init__()
        self.time_fraction = time_fraction
        self.training_seconds = 0.0
        self.extra_seconds = 0.0
        self.time_reservations = {}
        self.budget_denials = 0
        self.max_admission_fraction = 0.0

    def observe(self, peer, size, seconds):
        super().observe(peer, size, seconds)
        self.training_seconds += seconds

    def probe_cost(self, peer, best, context):
        baseline = self.models[best].predict(context.piece_size)
        model = self.models[peer]
        predicted = model.predict(context.piece_size) * (1 + model.relative_error())
        return max(0, predicted - baseline), baseline

    def estimated_work(self, best, context):
        return self.training_seconds + self.models[best].predict(context.piece_size) * context.unclaimed_count

    def select_probe(self, stale, best, context):
        if self.time_fraction == 0:
            self.budget_denials += 1
            return None
        committed = self.extra_seconds + sum(cost for cost, _ in self.time_reservations.values())
        allowance = self.time_fraction * self.estimated_work(best, context)
        for peer in sorted(stale, key=lambda p: self.last_seen[p]):
            cost, _ = self.probe_cost(peer, best, context)
            if committed + cost <= allowance:
                return peer
        self.budget_denials += 1
        return None

    def reserve_probe(self, peer, best, context):
        cost, baseline = self.probe_cost(peer, best, context)
        self.time_reservations[peer] = (cost, baseline)
        committed = self.extra_seconds + sum(c for c, _ in self.time_reservations.values())
        self.max_admission_fraction = max(self.max_admission_fraction,
                                         committed / self.estimated_work(best, context))
        super().reserve_probe(peer, best, context)

    def attempt_finished(self, peer, seconds):
        """Account for all attempts, including corruption, timeout, and cancel.

        This does not train the speed model. The baseline is a prior prediction,
        so the debit estimates opportunity cost, not measured counterfactual delay.
        """
        if not math.isfinite(seconds) or seconds < 0:
            raise ValueError("attempt duration must be finite and nonnegative")
        reservation = self.time_reservations.pop(peer, None)
        if reservation is not None:
            _, baseline = reservation
            self.extra_seconds += max(0, seconds - baseline)
            self.pending_probes.pop(peer, None)

    def diagnostics(self):
        result = super().diagnostics()
        result.update(probe_extra_seconds=self.extra_seconds,
                      probe_pending_seconds=sum(c for c, _ in self.time_reservations.values()),
                      probe_budget_denials=self.budget_denials,
                      probe_max_admission_fraction=self.max_admission_fraction,
                      probe_time_fraction=self.time_fraction)
        return result


from .neural import NeuralPolicy, OnlineFlowNet  # noqa: E402, F401
