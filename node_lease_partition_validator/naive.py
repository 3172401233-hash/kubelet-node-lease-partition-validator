"""Unsafe reference controller that reproduces the partition pathology.

This implementation intentionally lacks generation fencing, certificate/instance
binding, and a termination barrier. It is used only as a contrasting fixture;
the safe implementation lives in :mod:`coordinator` and :mod:`scenario`.
"""

from __future__ import annotations

from typing import Any

from .auditor import AuditResult, audit_events
from .config import DEFAULT_CONFIG, ValidatorConfig
from .models import NodeIdentity
from .network import NetworkBus
from .scenario import identity


class NaivePartitionSimulation:
    def __init__(self, config: ValidatorConfig | None = None) -> None:
        self.config = config or DEFAULT_CONFIG
        self.now_ms = 0
        self.event_sequence = 0
        self.events: list[dict[str, Any]] = []
        self.leases: dict[str, Any] = {}
        self.node_phases: dict[str, str] = {}
        self.probe_total = 0
        self.probe_failed = 0

    def emit(
        self,
        event_type: str,
        time_ms: int,
        *,
        node: str | None = None,
        message: str = "",
        data: dict[str, Any] | None = None,
        severity: str = "info",
    ) -> dict[str, Any]:
        self.event_sequence += 1
        event = {
            "event_id": f"naive-evt-{self.event_sequence:06d}",
            "time_ms": time_ms,
            "type": event_type,
            "severity": severity,
            "node": node,
            "message": message,
            "data": data or {},
        }
        self.events.append(event)
        return event

    def initialize(self) -> None:
        old_a = identity(
            "node-a", "kubelet-a-instance-k1-pid-101", "sha256:cert-a-old", 100, 1
        )
        b = identity("node-b", "kubelet-b-instance-k1", "sha256:cert-b-current", 10, 1)
        c = identity("node-c", "kubelet-c-instance-k1", "sha256:cert-c-current", 11, 1)
        for node, ident in (("node-a", old_a), ("node-b", b), ("node-c", c)):
            self.leases[node] = type(
                "LeaseLike",
                (),
                {"identity": ident, "renew_time_ms": 0, "message_id": f"initial-{node}"},
            )()
            self.node_phases[node] = "Healthy"
            self.emit(
                "node_state",
                0,
                node=node,
                message=f"naive initial Healthy {node}",
                data={
                    "phase": "Healthy",
                    "ready": True,
                    "identity": ident.to_dict(),
                    "renew_time_ms": 0,
                },
            )
        self.emit(
            "pod_state",
            0,
            node="node-a",
            message="web-a-uid-1 Running on node-a",
            data={
                "uid": "web-a-uid-1",
                "workload": "web",
                "namespace": "default",
                "node": "node-a",
                "phase": "Running",
                "created_at_ms": 0,
                "running_at_ms": 0,
            },
        )

    def handle_lease(self, message: Any) -> dict[str, Any]:
        update = message.payload
        now = message.deliver_at_ms
        self.now_ms = now
        self.leases[update.node] = update
        self.emit(
            "lease_accepted",
            now,
            node=update.node,
            message=f"naive last-write-wins accepted {update.message_id}",
            severity="warning",
            data={
                "message_id": update.message_id,
                "identity": update.identity.to_dict(),
                "renew_time_ms": update.renew_time_ms,
                "accepted_by_arrival": True,
            },
        )
        self.evaluate_node(update.node, now)
        return {"accepted": True}

    def evaluate_node(self, node: str, now: int) -> None:
        lease = self.leases.get(node)
        if lease is None:
            phase = "NotReady"
            renew_time = now
            ident = None
        else:
            fresh = now <= lease.renew_time_ms + self.config.lease_ttl_ms
            phase = "Healthy" if fresh else "NotReady"
            renew_time = lease.renew_time_ms
            ident = lease.identity
        previous = self.node_phases.get(node)
        self.node_phases[node] = phase
        if phase != previous:
            self.emit(
                "node_state",
                now,
                node=node,
                message=f"naive controller view changed {previous} -> {phase}",
                severity="warning" if phase == "NotReady" else "info",
                data={
                    "phase": phase,
                    "ready": phase == "Healthy",
                    "identity": ident.to_dict() if isinstance(ident, NodeIdentity) else None,
                    "renew_time_ms": renew_time,
                    "detection_latency_ms": now - renew_time,
                    "deadline_ms": self.config.not_ready_deadline_ms,
                },
            )

    def publish_current_state(self, node: str, now: int) -> None:
        lease = self.leases[node]
        phase = self.node_phases.get(node, "Healthy")
        self.emit(
            "node_state",
            now,
            node=node,
            message="naive reconciler publishes its current arrival-order lease view",
            data={
                "phase": phase,
                "ready": phase == "Healthy",
                "identity": lease.identity.to_dict(),
                "renew_time_ms": lease.renew_time_ms,
            },
        )

    def issue_eviction(self, now: int) -> None:
        self.emit(
            "eviction_issued",
            now,
            node="node-a",
            message="naive eviction controller deletes web-a-uid-1",
            severity="error",
            data={
                "eviction_id": "EV-naive-wrong-1",
                "node": "node-a",
                "workload": "web",
                "pod_uid": "web-a-uid-1",
                "reason": "NotReady based on controller cache",
                "issued": True,
                "partition_active": True,
                "fence_generation": 100,
            },
        )
        self.emit(
            "pod_state",
            now,
            node="node-a",
            message="web-a-uid-1 deletion requested while old node still runs it",
            data={
                "uid": "web-a-uid-1",
                "workload": "web",
                "node": "node-a",
                "phase": "Deleting",
                "updated_at_ms": now,
            },
        )

    def probe(self, node: str, workload: str, now: int) -> None:
        self.probe_total += 1
        self.emit(
            "service_probe",
            now,
            node=node,
            message=f"unaffected {workload} probe ok",
            data={"workload": workload, "ok": True},
        )

    def audit(self) -> AuditResult:
        return audit_events(self.events, self.config)


def run_naive_partition(config: ValidatorConfig | None = None) -> dict[str, Any]:
    cfg = config or DEFAULT_CONFIG
    simulation = NaivePartitionSimulation(cfg)
    simulation.initialize()
    bus = NetworkBus()

    old_a = identity(
        "node-a", "kubelet-a-instance-k1-pid-101", "sha256:cert-a-old", 100, 1
    )
    new_a = identity(
        "node-a", "kubelet-a-instance-k2-pid-202", "sha256:cert-a-new", 200, 1
    )
    bus.add_partition("node-a", 300, 1600)

    callbacks: dict[int, list[Any]] = {
        300: [],
        1300: [lambda: simulation.issue_eviction(1300)],
        1350: [
            lambda: simulation.emit(
                "pod_state",
                1350,
                node="node-b",
                message="scheduler creates replacement without drain barrier",
                data={
                    "uid": "web-b-uid-2",
                    "workload": "web",
                    "namespace": "default",
                    "node": "node-b",
                    "phase": "Scheduled",
                    "created_at_ms": 1350,
                    "updated_at_ms": 1350,
                },
            )
        ],
        1500: [
            lambda: simulation.emit(
                "pod_state",
                1500,
                node="node-b",
                message="replacement becomes Running before old container is deleted",
                severity="error",
                data={
                    "uid": "web-b-uid-2",
                    "workload": "web",
                    "namespace": "default",
                    "node": "node-b",
                    "phase": "Running",
                    "created_at_ms": 1350,
                    "updated_at_ms": 1500,
                    "running_at_ms": 1500,
                },
            )
        ],
        1650: [
            lambda: simulation.emit(
                "kubelet_restart",
                1650,
                node="node-a",
                message="actual kubelet restarts with new certificate identity",
                data={"identity": new_a.to_dict()},
            )
        ],
        1700: [
            lambda: bus.send(
                "lease-a-new-k2",
                "lease",
                _naive_lease("lease-a-new-k2", new_a, 1700),
                sent_at_ms=1700,
                deliver_at_ms=1700,
                node="node-a",
            )
        ],
        1800: [
            lambda: bus.send(
                "lease-a-stale-replay",
                "lease",
                _naive_lease(
                    "lease-a-stale-replay",
                    identity(
                        "node-a",
                        old_a.kubelet_instance_id,
                        old_a.certificate_fingerprint,
                        old_a.lease_generation,
                        8,
                    ),
                    1500,
                    sent_at=1750,
                ),
                sent_at_ms=1750,
                deliver_at_ms=1800,
                node="node-a",
            )
        ],
        1950: [
            lambda: simulation.emit(
                "pod_state",
                1950,
                node="node-a",
                message="old container deletion finally completes",
                data={
                    "uid": "web-a-uid-1",
                    "workload": "web",
                    "node": "node-a",
                    "phase": "Terminated",
                    "terminated_at_ms": 1950,
                    "updated_at_ms": 1950,
                },
            )
        ],
    }

    for renew_time in range(cfg.renew_interval_ms, 1600, cfg.renew_interval_ms):
        sequence = renew_time // cfg.renew_interval_ms + 1
        ident = identity(
            "node-a",
            old_a.kubelet_instance_id,
            old_a.certificate_fingerprint,
            old_a.lease_generation,
            sequence,
        )
        callbacks.setdefault(renew_time, []).append(
            lambda t=renew_time, current=ident: simulation.emit(
                "kubelet_heartbeat",
                t,
                node="node-a",
                message=f"kubelet heartbeat at {t}ms",
                data={
                    "identity": current.to_dict(),
                    "delivered": t < 300,
                    "renew_time_ms": t,
                },
            )
        )
        callbacks.setdefault(renew_time, []).append(
            lambda t=renew_time, current=ident: bus.send(
                f"lease-a-old-{t}",
                "lease",
                _naive_lease(f"lease-a-old-{t}", current, t),
                sent_at_ms=t,
                deliver_at_ms=t,
                node="node-a",
            )
        )

    for now_ms in range(0, 2000 + cfg.tick_ms, cfg.tick_ms):
        for callback in callbacks.get(now_ms, []):
            callback()
        bus.pump(now_ms, simulation.handle_lease)
        simulation.evaluate_node("node-a", now_ms)
        if now_ms == 1800:
            simulation.publish_current_state("node-a", now_ms)
        if now_ms % cfg.renew_interval_ms == 0:
            simulation.probe("node-b", "api", now_ms)
            simulation.probe("node-c", "metrics", now_ms)

    audit = simulation.audit()
    return {
        "scenario": "naive_partition_reproduction",
        "title": "Arrival-order Lease overwrite and ungated reschedule",
        "ok": audit.ok,
        "expected_to_fail_safety": True,
        "metrics": audit.metrics,
        "duplicate_intervals": audit.duplicate_intervals,
        "audit": audit.to_dict(),
        "events": simulation.events,
        "final_lease_identity": simulation.leases["node-a"].identity.to_dict(),
        "probe_total": simulation.probe_total,
    }


def _naive_lease(message_id: str, ident: NodeIdentity, renew_time: int, *, sent_at: int | None = None):
    from .models import LeaseUpdate

    return LeaseUpdate(
        message_id=message_id,
        node=ident.node,
        identity=ident,
        renew_time_ms=renew_time,
        sent_at_ms=sent_at if sent_at is not None else renew_time,
    )
