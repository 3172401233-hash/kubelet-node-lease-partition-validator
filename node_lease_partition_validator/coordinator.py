"""Fenced node/lease/eviction coordinator used by the safe reference model."""

from __future__ import annotations

from typing import Any

from .bounded import BoundedRing, BoundedStore
from .config import ValidatorConfig
from .models import (
    EVICTION_CANCELLED_RECOVERED,
    EVICTION_COMPLETED,
    EVICTION_DELETE_ISSUED,
    EVICTION_HELD_PARTITION,
    EVICTION_PENDING_GRACE,
    EVICTION_POD_TERMINATED,
    POD_DELETING,
    POD_PENDING,
    POD_RUNNING,
    POD_SCHEDULED,
    POD_TERMINATED,
    PHASE_DRAINING,
    PHASE_HEALTHY,
    PHASE_NOT_READY,
    SEVERITY_ERROR,
    SEVERITY_WARNING,
    EvictionRecord,
    LeaseRecord,
    LeaseUpdate,
    NodeIdentity,
    NodeState,
    PodRecord,
    TraceEvent,
    WaitingPod,
)
from .network import Message


class FencedNodeCoordinator:
    """Serialize identity checks, node transitions, evictions and handoffs.

    The coordinator is an offline protocol model. It does not call Kubernetes or
    a node; every state change is driven by explicit logical events.
    """

    def __init__(self, config: ValidatorConfig | None = None) -> None:
        self.config = config or ValidatorConfig()
        self.now_ms = 0
        self.event_sequence = 0
        self.leases = BoundedStore(
            "leases", self.config.max_leases, self.config.max_lease_bytes
        )
        self.nodes = BoundedStore(
            "node_states", self.config.max_node_states, self.config.max_node_state_bytes
        )
        self.pods = BoundedStore("pods", self.config.max_pods, self.config.max_pod_bytes)
        self.evictions = BoundedStore(
            "eviction_records",
            self.config.max_eviction_records,
            self.config.max_eviction_bytes,
        )
        self.waiting_pods = BoundedStore(
            "waiting_pods",
            self.config.max_waiting_pods,
            self.config.max_waiting_pod_bytes,
        )
        self.trace = BoundedRing(
            "trace_events", self.config.max_trace_events, self.config.max_trace_bytes
        )
        self.counters: dict[str, int] = {
            "lease_accepted": 0,
            "lease_rejected": 0,
            "stale_identity_rejected": 0,
            "identity_binding_rejected": 0,
            "not_ready_transitions": 0,
            "held_eviction_intents": 0,
            "evictions_issued": 0,
            "evictions_completed": 0,
            "evictions_cancelled": 0,
            "waiting_pods_created": 0,
            "waiting_pods_released": 0,
            "service_probes_total": 0,
            "service_probes_failed": 0,
        }

    def emit(
        self,
        event_type: str,
        time_ms: int | None = None,
        *,
        severity: str = "info",
        node: str | None = None,
        message: str = "",
        data: dict[str, Any] | None = None,
    ) -> TraceEvent:
        self.event_sequence += 1
        event = TraceEvent(
            event_id=f"evt-{self.event_sequence:06d}",
            time_ms=self.now_ms if time_ms is None else time_ms,
            event_type=event_type,
            severity=severity,
            node=node,
            message=message,
            data=data or {},
        )
        self.trace.append(event)
        return event

    def trace_events(self) -> list[TraceEvent]:
        return self.trace.values()

    def register_node(
        self,
        node: str,
        identity: NodeIdentity,
        *,
        last_renew_ms: int | None = None,
        now_ms: int = 0,
    ) -> NodeState:
        self.now_ms = now_ms
        renew_ms = now_ms if last_renew_ms is None else last_renew_ms
        state = NodeState(
            node=node,
            phase=PHASE_HEALTHY,
            observed_at_ms=now_ms,
            identity=identity,
            ready=True,
            last_transition_at_ms=now_ms,
        )
        self.nodes.put(node, state)
        lease = LeaseRecord(
            node=node,
            identity=identity,
            last_renew_ms=renew_ms,
            accepted_at_ms=now_ms,
            message_id=f"initial-lease-{node}",
        )
        self.leases.put(node, lease)
        self.emit(
            "node_registered",
            now_ms,
            node=node,
            message=f"registered {node} with {identity.kubelet_instance_id}",
            data={"identity": identity.to_dict(), "last_renew_ms": renew_ms},
        )
        self.emit(
            "lease_accepted",
            now_ms,
            node=node,
            data={
                "message_id": lease.message_id,
                "identity": identity.to_dict(),
                "renew_time_ms": renew_ms,
            },
        )
        self.counters["lease_accepted"] += 1
        return state

    def register_pod(self, pod: PodRecord) -> PodRecord:
        self.pods.put(pod.uid, pod)
        self.emit(
            "pod_state",
            pod.created_at_ms,
            node=pod.node,
            message=f"{pod.workload}/{pod.uid} registered as {pod.phase}",
            data=pod.to_dict(),
        )
        return pod

    def set_partition_active(self, node: str, active: bool, now_ms: int) -> None:
        self.now_ms = now_ms
        state = self.nodes.get(node)
        if state is None:
            return
        state.partition_active = active
        self.nodes.put(node, state)
        self.emit(
            "partition_state",
            now_ms,
            node=node,
            message=f"network partition {'started' if active else 'recovered'}",
            data={"active": active},
        )

    def note_kubelet_restart(self, node: str, identity: NodeIdentity, now_ms: int) -> None:
        self.now_ms = now_ms
        self.emit(
            "kubelet_restart",
            now_ms,
            node=node,
            message=f"kubelet instance {identity.kubelet_instance_id} reported",
            data={"identity": identity.to_dict()},
        )

    def handle_message(self, message: Message) -> dict[str, Any]:
        if message.kind == "lease":
            return self.receive_lease(message.payload, message.deliver_at_ms)
        self.emit(
            "unsupported_message",
            message.deliver_at_ms,
            severity=SEVERITY_WARNING,
            node=message.node,
            message=f"unsupported message kind {message.kind}",
        )
        return {"accepted": False, "reason": "UNSUPPORTED_MESSAGE"}

    def receive_lease(self, update: LeaseUpdate, now_ms: int | None = None) -> dict[str, Any]:
        now = self.now_ms if now_ms is None else now_ms
        self.now_ms = now
        node = update.node
        state = self.nodes.get(node)
        if state is None:
            state = NodeState(node=node, phase=PHASE_NOT_READY, observed_at_ms=now)
            self.nodes.put(node, state)

        current_lease = self.leases.get(node)
        current_identity = current_lease.identity if current_lease else state.identity
        candidate = update.identity

        if current_identity is not None:
            if candidate.lease_generation < current_identity.lease_generation:
                return self._reject_lease(
                    update,
                    now,
                    current_identity,
                    "STALE_IDENTITY",
                    "lease generation is older than the fenced current generation",
                )
            if candidate.lease_generation == current_identity.lease_generation:
                if (
                    candidate.kubelet_instance_id != current_identity.kubelet_instance_id
                    or candidate.certificate_fingerprint
                    != current_identity.certificate_fingerprint
                ):
                    return self._reject_lease(
                        update,
                        now,
                        current_identity,
                        "IDENTITY_BINDING_MISMATCH",
                        "same lease generation changed kubelet instance or certificate",
                        error=True,
                    )
                if candidate.renewal_sequence <= current_identity.renewal_sequence:
                    return self._reject_lease(
                        update,
                        now,
                        current_identity,
                        "STALE_SEQUENCE",
                        "renewal sequence is not monotonic",
                    )

        record = LeaseRecord(
            node=node,
            identity=candidate,
            last_renew_ms=update.renew_time_ms,
            accepted_at_ms=now,
            message_id=update.message_id,
        )
        self.leases.put(node, record)
        state.identity = candidate
        state.observed_at_ms = now
        self.nodes.put(node, state)
        self.counters["lease_accepted"] += 1
        self.emit(
            "lease_accepted",
            now,
            node=node,
            message=f"accepted lease {update.message_id} generation {candidate.lease_generation}",
            data={
                "message_id": update.message_id,
                "identity": candidate.to_dict(),
                "renew_time_ms": update.renew_time_ms,
            },
        )
        self.evaluate_node(node, now)
        return {"accepted": True, "message_id": update.message_id}

    def _reject_lease(
        self,
        update: LeaseUpdate,
        now: int,
        current_identity: NodeIdentity,
        reason: str,
        detail: str,
        *,
        error: bool = False,
    ) -> dict[str, Any]:
        self.counters["lease_rejected"] += 1
        if reason == "STALE_IDENTITY":
            self.counters["stale_identity_rejected"] += 1
        if reason == "IDENTITY_BINDING_MISMATCH":
            self.counters["identity_binding_rejected"] += 1
        self.emit(
            "lease_rejected",
            now,
            severity=SEVERITY_ERROR if error else SEVERITY_WARNING,
            node=update.node,
            message=f"rejected {update.message_id}: {detail}",
            data={
                "reason": reason,
                "candidate": update.identity.to_dict(),
                "current": current_identity.to_dict(),
                "renew_time_ms": update.renew_time_ms,
            },
        )
        return {"accepted": False, "reason": reason}

    def evaluate_node(self, node: str, now_ms: int | None = None) -> NodeState:
        now = self.now_ms if now_ms is None else now_ms
        self.now_ms = now
        state = self.nodes[node]
        lease = self.leases.get(node)
        expired = lease is None or not lease.is_fresh(now, self.config.lease_ttl_ms)

        if state.phase == PHASE_DRAINING:
            state.observed_at_ms = now
            self.nodes.put(node, state)
            return state

        if expired:
            if state.phase != PHASE_NOT_READY:
                state.phase = PHASE_NOT_READY
                state.ready = False
                state.not_ready_since_ms = now
                state.last_transition_at_ms = now
                state.cordoned = True
                taint = "node.kubernetes.io/unreachable:NoExecute"
                if taint not in state.taints:
                    state.taints.append(taint)
                self.counters["not_ready_transitions"] += 1
                last_renew = lease.last_renew_ms if lease else now
                self.emit(
                    "node_state",
                    now,
                    severity=SEVERITY_WARNING,
                    node=node,
                    message=f"node {node} became NotReady",
                    data={
                        "phase": PHASE_NOT_READY,
                        "ready": False,
                        "identity": state.identity.to_dict() if state.identity else None,
                        "renew_time_ms": last_renew,
                        "detection_latency_ms": now - last_renew,
                        "deadline_ms": self.config.not_ready_deadline_ms,
                        "partition_active": state.partition_active,
                    },
                )
                self._create_eviction_intent(node, now)
            state.observed_at_ms = now
            self.nodes.put(node, state)
            return state

        if state.phase == PHASE_NOT_READY:
            previous_since = state.not_ready_since_ms
            state.phase = PHASE_HEALTHY
            state.ready = True
            state.not_ready_since_ms = None
            state.last_transition_at_ms = now
            state.cordoned = False
            state.taints = [
                taint
                for taint in state.taints
                if taint != "node.kubernetes.io/unreachable:NoExecute"
            ]
            self.emit(
                "node_state",
                now,
                node=node,
                message=f"node {node} recovered to Healthy",
                data={
                    "phase": PHASE_HEALTHY,
                    "ready": True,
                    "identity": state.identity.to_dict() if state.identity else None,
                    "renew_time_ms": lease.last_renew_ms if lease else now,
                    "not_ready_duration_ms": (
                        now - previous_since if previous_since is not None else None
                    ),
                },
            )
            self._cancel_held_intents(node, now)

        state.ready = True
        state.observed_at_ms = now
        self.nodes.put(node, state)
        return state

    def tick(self, now_ms: int) -> None:
        self.now_ms = now_ms
        for node in list(self.nodes.keys()):
            self.evaluate_node(node, now_ms)

    def _active_intent(self, node: str) -> EvictionRecord | None:
        for record in self.evictions.values():
            if record.node != node:
                continue
            if record.state in {EVICTION_PENDING_GRACE, EVICTION_HELD_PARTITION}:
                return record
        return None

    def _create_eviction_intent(self, node: str, now: int) -> EvictionRecord | None:
        existing = self._active_intent(node)
        if existing is not None:
            return existing
        state = self.nodes[node]
        pod = next(
            (
                candidate
                for candidate in self.pods.values()
                if candidate.node == node and candidate.phase == POD_RUNNING
            ),
            None,
        )
        record = EvictionRecord(
            eviction_id=f"EV-{node}-INTENT",
            node=node,
            workload=pod.workload if pod else "unknown-workload",
            pod_uid=pod.uid if pod else "unknown-pod",
            reason="Lease expired and Node transitioned to NotReady",
            fence_generation=state.identity.lease_generation if state.identity else 0,
            state=(
                EVICTION_HELD_PARTITION
                if state.partition_active
                else EVICTION_PENDING_GRACE
            ),
            created_at_ms=now,
            updated_at_ms=now,
            identity=state.identity,
            partition_active=state.partition_active,
            note=(
                "Hold deletion while the API cannot distinguish a live partitioned "
                "kubelet from a dead node"
                if state.partition_active
                else "Waiting for the configured NotReady grace period"
            ),
        )
        self.evictions.put(record.eviction_id, record)
        self.counters["held_eviction_intents"] += 1
        self.emit(
            "eviction_record",
            now,
            severity=SEVERITY_WARNING,
            node=node,
            message=f"created {record.state} eviction intent {record.eviction_id}",
            data=record.to_dict(),
        )
        return record

    def _cancel_held_intents(self, node: str, now: int) -> None:
        for record in self.evictions.values():
            if record.node != node:
                continue
            if record.state not in {EVICTION_PENDING_GRACE, EVICTION_HELD_PARTITION}:
                continue
            record.state = EVICTION_CANCELLED_RECOVERED
            record.updated_at_ms = now
            record.note = "Current fenced lease recovered before deletion was issued"
            self.evictions.put(record.eviction_id, record)
            self.counters["evictions_cancelled"] += 1
            self.emit(
                "eviction_cancelled",
                now,
                node=node,
                message=f"cancelled held eviction {record.eviction_id}",
                data=record.to_dict(),
            )

    def issue_eviction(
        self,
        eviction_id: str,
        now_ms: int,
        *,
        replacement_uid: str,
        replacement_workload: str | None = None,
        target_node: str,
        namespace: str = "default",
    ) -> EvictionRecord:
        self.now_ms = now_ms
        record = self.evictions.get(eviction_id)
        if record is None:
            raise KeyError(f"unknown eviction {eviction_id}")
        if record.state not in {EVICTION_PENDING_GRACE, EVICTION_HELD_PARTITION}:
            raise RuntimeError(f"eviction {eviction_id} is already {record.state}")
        node_state = self.nodes[record.node]
        record.state = EVICTION_DELETE_ISSUED
        record.deletion_issued_at_ms = now_ms
        record.updated_at_ms = now_ms
        record.partition_active = node_state.partition_active
        record.note = "Fenced deletion issued; replacement stays pending until termination barrier"
        self.evictions.put(record.eviction_id, record)
        self.counters["evictions_issued"] += 1

        old_pod = self.pods.get(record.pod_uid)
        if old_pod is not None:
            old_pod.phase = POD_DELETING
            old_pod.updated_at_ms = now_ms
            self.pods.put(old_pod.uid, old_pod)
            self.emit(
                "pod_state",
                now_ms,
                node=record.node,
                message=f"old pod {old_pod.uid} enters Deleting",
                data=old_pod.to_dict(),
            )

        node_state.phase = PHASE_DRAINING
        node_state.cordoned = True
        node_state.observed_at_ms = now_ms
        self.nodes.put(node_state.node, node_state)

        workload = replacement_workload or record.workload
        waiting = WaitingPod(
            waiting_id=f"WAIT-{replacement_uid}",
            workload=workload,
            pod_uid=replacement_uid,
            target_node=target_node,
            blocked_by_eviction=record.eviction_id,
            created_at_ms=now_ms,
            updated_at_ms=now_ms,
        )
        self.waiting_pods.put(waiting.waiting_id, waiting)
        self.counters["waiting_pods_created"] += 1
        replacement = PodRecord(
            uid=replacement_uid,
            workload=workload,
            namespace=namespace,
            node=target_node,
            phase=POD_PENDING,
            created_at_ms=now_ms,
            updated_at_ms=now_ms,
            fence_generation=record.fence_generation,
        )
        self.pods.put(replacement.uid, replacement)
        self.emit(
            "waiting_pod_added",
            now_ms,
            node=target_node,
            message=f"replacement {replacement_uid} waits for drain barrier",
            data=waiting.to_dict(),
        )
        self.emit(
            "pod_state",
            now_ms,
            node=target_node,
            message=f"replacement {replacement_uid} is Pending",
            data=replacement.to_dict(),
        )
        self.emit(
            "eviction_issued",
            now_ms,
            severity=SEVERITY_WARNING,
            node=record.node,
            message=f"eviction {record.eviction_id} deletion issued",
            data=record.to_dict(),
        )
        return record

    def mark_pod_terminated(self, pod_uid: str, now_ms: int) -> EvictionRecord | None:
        self.now_ms = now_ms
        pod = self.pods.get(pod_uid)
        if pod is None:
            raise KeyError(f"unknown pod {pod_uid}")
        pod.phase = POD_TERMINATED
        pod.terminated_at_ms = now_ms
        pod.updated_at_ms = now_ms
        self.pods.put(pod.uid, pod)
        self.emit(
            "pod_state",
            now_ms,
            node=pod.node,
            message=f"old pod {pod_uid} terminated",
            data=pod.to_dict(),
        )

        related = next(
            (record for record in self.evictions.values() if record.pod_uid == pod_uid),
            None,
        )
        if related is None:
            return None
        related.state = EVICTION_POD_TERMINATED
        related.updated_at_ms = now_ms
        self.evictions.put(related.eviction_id, related)
        related.state = EVICTION_COMPLETED
        related.completed_at_ms = now_ms
        related.updated_at_ms = now_ms
        related.note = "Termination barrier observed before replacement admission"
        self.evictions.put(related.eviction_id, related)
        self.counters["evictions_completed"] += 1
        self.emit(
            "eviction_completed",
            now_ms,
            node=related.node,
            message=f"eviction {related.eviction_id} completed",
            data=related.to_dict(),
        )

        for waiting in list(self.waiting_pods.values()):
            if waiting.blocked_by_eviction != related.eviction_id:
                continue
            self.waiting_pods.pop(waiting.waiting_id)
            self.counters["waiting_pods_released"] += 1
            self.emit(
                "waiting_pod_released",
                now_ms,
                node=waiting.target_node,
                message=f"waiting pod {waiting.pod_uid} released after drain",
                data=waiting.to_dict(),
            )
        return related

    def schedule_pod(self, pod_uid: str, now_ms: int) -> PodRecord:
        self.now_ms = now_ms
        pod = self.pods[pod_uid]
        pod.phase = POD_SCHEDULED
        pod.updated_at_ms = now_ms
        self.pods.put(pod.uid, pod)
        self.emit("pod_state", now_ms, node=pod.node, message=f"{pod_uid} scheduled", data=pod.to_dict())
        return pod

    def start_pod(self, pod_uid: str, now_ms: int) -> PodRecord:
        self.now_ms = now_ms
        pod = self.pods[pod_uid]
        pod.phase = POD_RUNNING
        pod.running_at_ms = now_ms
        pod.updated_at_ms = now_ms
        self.pods.put(pod.uid, pod)
        self.emit(
            "pod_state",
            now_ms,
            node=pod.node,
            message=f"{pod_uid} is Running",
            data=pod.to_dict(),
        )
        return pod

    def record_service_probe(self, node: str, workload: str, now_ms: int, *, ok: bool = True) -> None:
        self.now_ms = now_ms
        state = self.nodes.get(node)
        self.counters["service_probes_total"] += 1
        if not ok:
            self.counters["service_probes_failed"] += 1
        if state is not None:
            state.service_probes_total += 1
            if not ok:
                state.service_probes_failed += 1
            self.nodes.put(node, state)
        self.emit(
            "service_probe",
            now_ms,
            severity="info" if ok else SEVERITY_ERROR,
            node=node,
            message=f"{workload} probe {'ok' if ok else 'failed'}",
            data={"workload": workload, "ok": ok},
        )

    def resource_usage(self) -> dict[str, dict[str, int]]:
        return {
            "leases": self.leases.usage(),
            "node_states": self.nodes.usage(),
            "pods": self.pods.usage(),
            "eviction_records": self.evictions.usage(),
            "waiting_pods": self.waiting_pods.usage(),
            "trace_events": self.trace.usage(),
        }

    def snapshot(self) -> dict[str, Any]:
        return {
            "counters": dict(self.counters),
            "nodes": [state.to_dict() for state in self.nodes.values()],
            "leases": [lease.to_dict() for lease in self.leases.values()],
            "pods": [pod.to_dict() for pod in self.pods.values()],
            "eviction_records": [record.to_dict() for record in self.evictions.values()],
            "waiting_pods": [waiting.to_dict() for waiting in self.waiting_pods.values()],
            "resource_usage": self.resource_usage(),
        }
