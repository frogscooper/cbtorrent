from dataclasses import asdict, dataclass
from time import perf_counter, process_time


@dataclass
class Metrics:
    wire_sent_bytes: int = 0
    wire_received_bytes: int = 0
    payload_received_bytes: int = 0
    verified_bytes: int = 0
    resumed_bytes: int = 0
    uploaded_bytes: int = 0
    tracker_response_bytes: int = 0
    tracker_requests: int = 0
    tracker_failures: int = 0
    dht_sent_bytes: int = 0
    dht_received_bytes: int = 0
    dht_requests: int = 0
    dht_failures: int = 0
    dht_peers: int = 0
    connections: int = 0
    incoming_peers: int = 0
    peer_failures: int = 0
    hash_failures: int = 0
    peer_retries: int = 0
    peers_banned: int = 0
    endgame_transfers: int = 0
    endgame_requested_bytes: int = 0
    endgame_duplicate_bytes: int = 0
    endgame_verified_bytes: int = 0
    cancel_requests: int = 0
    pex_messages_sent: int = 0
    pex_messages_received: int = 0
    pex_sent_bytes: int = 0
    pex_received_bytes: int = 0
    pex_peers: int = 0
    lsd_announces: int = 0
    lsd_sent_bytes: int = 0
    lsd_received_bytes: int = 0
    lsd_rejected: int = 0
    lsd_failures: int = 0
    lsd_peers: int = 0
    policy_seconds: float = 0.0
    policy_update_seconds: float = 0.0
    policy_deferrals: int = 0

    def start(self):
        self._started = perf_counter()
        self._cpu_started = process_time()

    def report(self, *, complete: bool):
        result = asdict(self)
        result.update(
            complete=complete,
            elapsed_seconds=perf_counter() - self._started,
            cpu_seconds=process_time() - self._cpu_started,
            protocol_overhead_bytes=self.wire_sent_bytes + self.wire_received_bytes - self.payload_received_bytes - self.uploaded_bytes,
            wasted_payload_bytes=self.payload_received_bytes - self.verified_bytes,
        )
        result["completion_seconds"] = result["elapsed_seconds"] if complete else None
        return result
