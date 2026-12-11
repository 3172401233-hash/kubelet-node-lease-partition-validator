"""Domain objects for the node lease partition validation model."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any


PHASE_HEALTHY = "Healthy"
PHASE_SUSPECT = "Suspect"
PHASE_NOT_READY = "NotReady"
PHASE_DRAINING = "Draining"
PHASE_DRAINED = "Drained"
PHASE_STALE = "Stale"

EVICTION_PENDING_GRACE = "PendingGrace"
EVICTION_HELD_PARTITION = "HeldPartition"
EVICTION_DELETE_ISSUED = "DeleteIssued"
EVICTION_IDENTITY_REVALIDATED = "IdentityRevalidated"
EVICTION_POD_TERMINATED = "PodTerminated"
EVICTION_COMPLETED = "Completed"
EVICTION_CANCELLED_RECOVERED = "CancelledRecovered"

POD_PENDING = "Pending"
POD_SCHEDULED = "Scheduled"
POD_RUNNING = "Running"
POD_DELETING = "Deleting"
POD_TERMINATED = "Terminated"

WAITING_DRAIN = "WaitingDrain"

SEVERITY_INFO = "info"
SEVERITY_WARNING = "warning"
SEVERITY_ERROR = "error"


@dataclass(frozen=True)
class NodeIdentity:
    """The exact identity tuple used by the fencing authority.

    ``lease_generation`` is the monotonic Lease fencing generation. It advances
    when a kubelet instance/certificate epoch is re-established.
    ``renewal_sequence`` orders renewals inside one Lease generation.
    """

    node: str
    kubelet_instance_id: str
    certificate_fingerprint: str
    lease_generation: int
    renewal_sequence: int

    def rank(self) -> tuple[int, int]:
        return (self.lease_generation, self.renewal_sequence)

    def memory_size(self) -> int:
        return (
            len(self.node.encode())
            + len(self.kubelet_instance_id.encode())
            + len(self.certificate_fingerprint.encode())
            + 80
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class LeaseUpdate:
    message_id: str
    node: str
    identity: NodeIdentity
    renew_time_ms: int
    sent_at_ms: int
    delay_ms: int = 0

    def memory_size(self) -> int:
        return len(self.message_id.encode()) + self.identity.memory_size() + 48

    def to_dict(self) -> dict[str, Any]:
        return {
            "message_id": self.message_id,
            "node": self.node,
            "identity": self.identity.to_dict(),
            "renew_time_ms": self.renew_time_ms,
            "sent_at_ms": self.sent_at_ms,
            "delay_ms": self.delay_ms,
        }


@dataclass
class LeaseRecord:
    node: str
    identity: NodeIdentity
    last_renew_ms: int
    accepted_at_ms: int
    message_id: str
    status: str = "active"

    def expires_at_ms(self, lease_ttl_ms: int) -> int:
        return self.last_renew_ms + lease_ttl_ms

    def is_fresh(self, now_ms: int, lease_ttl_ms: int) -> bool:
        return now_ms < self.expires_at_ms(lease_ttl_ms)

    def memory_size(self) -> int:
        return (
            len(self.node.encode())
            + self.identity.memory_size()
            + len(self.message_id.encode())
            + len(self.status.encode())
            + 72
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "node": self.node,
            "identity": self.identity.to_dict(),
            "last_renew_ms": self.last_renew_ms,
            "accepted_at_ms": self.accepted_at_ms,
            "message_id": self.message_id,
            "status": self.status,
            "expires_at_ms": self.expires_at_ms(1000),
        }


@dataclass
class NodeState:
    node: str
    phase: str
    observed_at_ms: int
    identity: NodeIdentity | None = None
    ready: bool | None = None
    cordoned: bool = False
    partition_active: bool = False
    taints: list[str] = field(default_factory=list)
    not_ready_since_ms: int | None = None
    last_transition_at_ms: int = 0
    service_probes_total: int = 0
    service_probes_failed: int = 0

    def memory_size(self) -> int:
        taint_bytes = sum(len(item.encode()) for item in self.taints)
        identity_bytes = self.identity.memory_size() if self.identity else 0
        return (
            len(self.node.encode())
            + len(self.phase.encode())
            + taint_bytes
            + identity_bytes
            + 112
        )

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["identity"] = self.identity.to_dict() if self.identity else None
        return data


@dataclass
class PodRecord:
    uid: str
    workload: str
    namespace: str
    node: str | None
    phase: str
    created_at_ms: int
    updated_at_ms: int
    fence_generation: int | None = None
    running_at_ms: int | None = None
    terminated_at_ms: int | None = None

    def memory_size(self) -> int:
        return (
            len(self.uid.encode())
            + len(self.workload.encode())
            + len(self.namespace.encode())
            + (len(self.node.encode()) if self.node else 0)
            + len(self.phase.encode())
            + 104
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class EvictionRecord:
    eviction_id: str
    node: str
    workload: str
    pod_uid: str
    reason: str
    fence_generation: int
    state: str
    created_at_ms: int
    updated_at_ms: int
    identity: NodeIdentity | None = None
    partition_active: bool = False
    deletion_issued_at_ms: int | None = None
    completed_at_ms: int | None = None
    wrong_eviction: bool = False
    note: str = ""

    def memory_size(self) -> int:
        identity_bytes = self.identity.memory_size() if self.identity else 0
        return (
            sum(
                len(value.encode())
                for value in (
                    self.eviction_id,
                    self.node,
                    self.workload,
                    self.pod_uid,
                    self.reason,
                    self.state,
                    self.note,
                )
            )
            + identity_bytes
            + 144
        )

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["identity"] = self.identity.to_dict() if self.identity else None
        return data


@dataclass
class WaitingPod:
    waiting_id: str
    workload: str
    pod_uid: str
    target_node: str
    blocked_by_eviction: str
    created_at_ms: int
    updated_at_ms: int
    state: str = WAITING_DRAIN

    def memory_size(self) -> int:
        return (
            len(self.waiting_id.encode())
            + len(self.workload.encode())
            + len(self.pod_uid.encode())
            + len(self.target_node.encode())
            + len(self.blocked_by_eviction.encode())
            + len(self.state.encode())
            + 96
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class TraceEvent:
    event_id: str
    time_ms: int
    event_type: str
    severity: str = SEVERITY_INFO
    node: str | None = None
    message: str = ""
    data: dict[str, Any] = field(default_factory=dict)

    def memory_size(self) -> int:
        data_bytes = len(repr(self.data).encode("utf-8"))
        return (
            len(self.event_id.encode())
            + len(self.event_type.encode())
            + len(self.severity.encode())
            + (len(self.node.encode()) if self.node else 0)
            + len(self.message.encode())
            + data_bytes
            + 80
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "time_ms": self.time_ms,
            "type": self.event_type,
            "severity": self.severity,
            "node": self.node,
            "message": self.message,
            "data": self.data,
        }


@dataclass
class Finding:
    code: str
    time_ms: int
    severity: str
    message: str
    evidence: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)
