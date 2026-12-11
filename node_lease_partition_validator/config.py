"""Deterministic timing and memory bounds for the lease partition validator."""

from __future__ import annotations

from dataclasses import asdict, dataclass


@dataclass(frozen=True)
class ValidatorConfig:
    """All time values are logical milliseconds.

    The model is deterministic: no wall clock, network socket, Kubernetes
    client, or random source is used by the canonical scenarios.
    """

    lease_ttl_ms: int = 1000
    tick_ms: int = 50
    renew_interval_ms: int = 250
    not_ready_deadline_multiplier: int = 2
    eviction_grace_ms: int = 100
    admission_delay_ms: int = 50
    termination_grace_ms: int = 150

    max_leases: int = 256
    max_lease_bytes: int = 1 * 1024 * 1024
    max_node_states: int = 256
    max_node_state_bytes: int = 1 * 1024 * 1024
    max_eviction_records: int = 1024
    max_eviction_bytes: int = 4 * 1024 * 1024
    max_waiting_pods: int = 1024
    max_waiting_pod_bytes: int = 2 * 1024 * 1024
    max_pods: int = 1024
    max_pod_bytes: int = 4 * 1024 * 1024
    max_trace_events: int = 4096
    max_trace_bytes: int = 8 * 1024 * 1024

    def __post_init__(self) -> None:
        positive_int_fields = (
            "lease_ttl_ms",
            "tick_ms",
            "renew_interval_ms",
            "not_ready_deadline_multiplier",
            "eviction_grace_ms",
            "admission_delay_ms",
            "termination_grace_ms",
            "max_leases",
            "max_lease_bytes",
            "max_node_states",
            "max_node_state_bytes",
            "max_eviction_records",
            "max_eviction_bytes",
            "max_waiting_pods",
            "max_waiting_pod_bytes",
            "max_pods",
            "max_pod_bytes",
            "max_trace_events",
            "max_trace_bytes",
        )
        for field_name in positive_int_fields:
            value = getattr(self, field_name)
            if not isinstance(value, int) or value <= 0:
                raise ValueError(f"{field_name} must be a positive integer")
        if self.tick_ms > self.lease_ttl_ms:
            raise ValueError("tick_ms must not exceed lease_ttl_ms")
        if self.not_ready_deadline_multiplier < 1:
            raise ValueError("not_ready_deadline_multiplier must be at least 1")

    @property
    def not_ready_deadline_ms(self) -> int:
        """Maximum age of the last visible heartbeat at NotReady detection."""
        return self.lease_ttl_ms * self.not_ready_deadline_multiplier

    def to_dict(self) -> dict[str, int]:
        result = asdict(self)
        result["not_ready_deadline_ms"] = self.not_ready_deadline_ms
        return result


DEFAULT_CONFIG = ValidatorConfig()
