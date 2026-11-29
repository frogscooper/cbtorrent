"""The policy boundary takes observations only, never future peer performance."""
from dataclasses import dataclass, field
from typing import Protocol, Sequence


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


from .neural import FlowNetPolicy, NeuralPolicy, OnlineFlowNet  # noqa: E402, F401
