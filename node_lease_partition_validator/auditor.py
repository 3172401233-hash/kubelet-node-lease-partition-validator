"""Pure event-log auditor for lease/partition/drain traces."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Iterable

from .config import ValidatorConfig
from .models import SEVERITY_ERROR, SEVERITY_WARNING, Finding, NodeIdentity


def identity_from_dict(value: Any) -> NodeIdentity | None:
    if value is None:
        return None
    if isinstance(value, NodeIdentity):
        return value
    if not isinstance(value, dict):
        return None
    return NodeIdentity(
        node=str(value.get("node", "")),
        kubelet_instance_id=str(value.get("kubelet_instance_id", "")),
        certificate_fingerprint=str(value.get("certificate_fingerprint", "")),
        lease_generation=int(value.get("lease_generation", 0)),
        renewal_sequence=int(value.get("renewal_sequence", 0)),
    )


def _event_dict(event: Any) -> dict[str, Any]:
    if hasattr(event, "to_dict"):
        return event.to_dict()
    return dict(event)


@dataclass
class AuditResult:
    ok: bool
    findings: list[Finding] = field(default_factory=list)
    metrics: dict[str, int | float | bool] = field(default_factory=dict)
    duplicate_intervals: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "findings": [finding.to_dict() for finding in self.findings],
            "metrics": self.metrics,
            "duplicate_intervals": self.duplicate_intervals,
        }


class TraceAuditor:
    def __init__(self, config: ValidatorConfig) -> None:
        self.config = config
        self.findings: list[Finding] = []
        self.duplicate_intervals: list[dict[str, Any]] = []
        self.accepted_identity: dict[str, NodeIdentity] = {}
        self.current_instance: dict[str, NodeIdentity] = {}
        self.last_lease_renew: dict[str, int] = {}
        self.heartbeats: dict[str, list[int]] = {}
        self.not_ready_detected: dict[str, int] = {}
        self.active_placements: dict[str, dict[str, dict[str, Any]]] = {}
        self.terminated_at: dict[str, int] = {}
        self.waiting_pods: dict[str, dict[str, Any]] = {}
        self.peak_concurrent: dict[str, int] = {}
        self.open_overlaps: dict[str, dict[str, Any]] = {}
        self.wrong_evictions = 0
        self.stale_overwrites = 0
        self.duplicate_count = 0
        self.drain_violations = 0
        self.false_healthy = 0
        self.slow_not_ready = 0

    def _add(
        self,
        code: str,
        time_ms: int,
        message: str,
        *,
        severity: str = SEVERITY_ERROR,
        evidence: dict[str, Any] | None = None,
    ) -> None:
        self.findings.append(
            Finding(code, time_ms, severity, message, evidence or {})
        )

    def audit(self, events: Iterable[Any]) -> AuditResult:
        normalized = [_event_dict(event) for event in events]
        normalized.sort(key=lambda event: int(event.get("time_ms", 0)))
        for event in normalized:
            self._process(event)

        for workload, overlap in list(self.open_overlaps.items()):
            overlap["end_ms"] = int(normalized[-1].get("time_ms", overlap["start_ms"])) if normalized else overlap["start_ms"]
            overlap["closed"] = False
            self.duplicate_intervals.append(overlap)
            self.open_overlaps.pop(workload, None)

        critical = sum(1 for finding in self.findings if finding.severity == SEVERITY_ERROR)
        metrics: dict[str, int | float | bool] = {
            "events_audited": len(normalized),
            "critical_findings": critical,
            "wrong_evictions": self.wrong_evictions,
            "stale_identity_overwrites": self.stale_overwrites,
            "duplicate_placement_events": self.duplicate_count,
            "drain_order_violations": self.drain_violations,
            "false_healthy_identity_events": self.false_healthy,
            "slow_not_ready": self.slow_not_ready,
            "orphan_waiting_pods": len(self.waiting_pods),
        }
        for workload, peak in self.peak_concurrent.items():
            metrics[f"max_concurrent_{workload}"] = peak
        return AuditResult(ok=critical == 0, findings=self.findings, metrics=metrics, duplicate_intervals=self.duplicate_intervals)

    def _process(self, event: dict[str, Any]) -> None:
        time_ms = int(event.get("time_ms", 0))
        event_type = str(event.get("type", ""))
        data = event.get("data") if isinstance(event.get("data"), dict) else event
        node = str(data.get("node") or event.get("node") or "")

        if event_type in {"kubelet_heartbeat", "heartbeat"}:
            identity = identity_from_dict(data.get("identity"))
            self.heartbeats.setdefault(node, []).append(time_ms)
            if identity is not None:
                self.last_lease_renew[node] = max(
                    self.last_lease_renew.get(node, 0), time_ms
                )
            return

        if event_type in {"kubelet_restart", "identity_registered", "kubelet_identity_changed"}:
            identity = identity_from_dict(data.get("identity"))
            if identity is not None:
                self.current_instance[node] = identity
            return

        if event_type == "lease_accepted":
            identity = identity_from_dict(data.get("identity"))
            if identity is None:
                return
            previous = self.accepted_identity.get(node)
            if previous is not None and identity.rank() <= previous.rank():
                self.stale_overwrites += 1
                self._add(
                    "STALE_IDENTITY_OVERWRITE",
                    time_ms,
                    f"{node} accepted lease identity {identity.to_dict()} after current {previous.to_dict()}",
                    evidence={"candidate": identity.to_dict(), "current": previous.to_dict()},
                )
            self.accepted_identity[node] = identity
            renew_time = int(data.get("renew_time_ms", time_ms))
            self.last_lease_renew[node] = max(self.last_lease_renew.get(node, 0), renew_time)
            return

        if event_type == "lease_rejected":
            reason = str(data.get("reason", "rejected"))
            if reason == "STALE_IDENTITY":
                return
            self._add(
                "LEASE_REJECTED",
                time_ms,
                f"{node} lease rejected: {reason}",
                severity=SEVERITY_WARNING,
                evidence=data,
            )
            return

        if event_type == "node_state":
            phase = str(data.get("phase", ""))
            identity = identity_from_dict(data.get("identity"))
            if phase in {"Healthy", "Ready"}:
                self._check_healthy(node, time_ms, phase, identity, data)
            elif phase == "NotReady" and node not in self.not_ready_detected:
                self.not_ready_detected[node] = time_ms
                last_heartbeat = self.last_lease_renew.get(node)
                if last_heartbeat is not None:
                    latency = time_ms - last_heartbeat
                    if latency > self.config.not_ready_deadline_ms:
                        self.slow_not_ready += 1
                        self._add(
                            "SLOW_NOT_READY_DETECTION",
                            time_ms,
                            f"{node} NotReady detected {latency}ms after last heartbeat; deadline {self.config.not_ready_deadline_ms}ms",
                            evidence={
                                "detection_latency_ms": latency,
                                "deadline_ms": self.config.not_ready_deadline_ms,
                            },
                        )
            return

        if event_type in {"eviction_issued", "eviction"}:
            self._check_eviction(node, time_ms, data)
            return

        if event_type == "pod_state":
            self._process_pod_state(time_ms, data)
            return

        if event_type == "waiting_pod_added":
            uid = str(data.get("pod_uid", data.get("uid", "")))
            self.waiting_pods[uid] = data
            return

        if event_type == "waiting_pod_released":
            uid = str(data.get("pod_uid", data.get("uid", "")))
            self.waiting_pods.pop(uid, None)
            return

    def _check_healthy(
        self,
        node: str,
        time_ms: int,
        phase: str,
        identity: NodeIdentity | None,
        data: dict[str, Any],
    ) -> None:
        if identity is not None:
            current = self.current_instance.get(node)
            if current is not None and identity.rank() < current.rank():
                self.false_healthy += 1
                self._add(
                    "STALE_INSTANCE_HEALTH",
                    time_ms,
                    f"{node} reported {phase} with old identity {identity.to_dict()}; current instance is {current.to_dict()}",
                    evidence={"reported": identity.to_dict(), "current": current.to_dict()},
                )
            renew_time = int(data.get("renew_time_ms", self.last_lease_renew.get(node, time_ms)))
            if time_ms > renew_time + self.config.lease_ttl_ms:
                self.false_healthy += 1
                self._add(
                    "FALSE_HEALTHY_LEASE_EXPIRED",
                    time_ms,
                    f"{node} reported {phase} after lease expired at {renew_time + self.config.lease_ttl_ms}",
                    evidence={"renew_time_ms": renew_time, "expires_at_ms": renew_time + self.config.lease_ttl_ms},
                )

    def _check_eviction(self, node: str, time_ms: int, data: dict[str, Any]) -> None:
        if data.get("issued") is False or data.get("state") in {
            "PendingGrace",
            "HeldPartition",
            "CancelledRecovered",
        }:
            return

        recent_heartbeat = any(
            0 <= time_ms - heartbeat_at <= self.config.lease_ttl_ms
            for heartbeat_at in self.heartbeats.get(node, [])
        )
        last_renew = self.last_lease_renew.get(node)
        fresh_lease = (
            last_renew is not None
            and time_ms <= last_renew + self.config.lease_ttl_ms
        )
        actually_alive = bool(data.get("actually_alive", False))
        if recent_heartbeat or fresh_lease or actually_alive:
            self.wrong_evictions += 1
            self._add(
                "WRONG_EVICTION_LIVE_NODE",
                time_ms,
                f"eviction {data.get('eviction_id', '?')} targeted {node} while a heartbeat/lease was still within the TTL",
                evidence={
                    "eviction_id": data.get("eviction_id"),
                    "node": node,
                    "workload": data.get("workload"),
                    "pod_uid": data.get("pod_uid"),
                    "recent_heartbeat": recent_heartbeat,
                    "fresh_lease": fresh_lease,
                    "heartbeats": self.heartbeats.get(node, []),
                },
            )

    def _process_pod_state(self, time_ms: int, data: dict[str, Any]) -> None:
        uid = str(data.get("uid", data.get("pod_uid", "")))
        workload = str(data.get("workload", ""))
        node = data.get("node")
        phase = str(data.get("phase", ""))
        if not uid or not workload:
            return

        if phase == "Terminated":
            self.terminated_at[uid] = time_ms
            placements = self.active_placements.setdefault(workload, {})
            placements.pop(uid, None)
            overlap = self.open_overlaps.pop(workload, None)
            if overlap is not None:
                overlap["end_ms"] = time_ms
                overlap["closed"] = True
                self.duplicate_intervals.append(overlap)
            return

        if phase == "Running":
            placements = self.active_placements.setdefault(workload, {})
            if uid not in placements:
                placements[uid] = {"node": node, "since_ms": time_ms}
            peak = len(placements)
            self.peak_concurrent[workload] = max(
                self.peak_concurrent.get(workload, 0), peak
            )
            if peak >= 2:
                self.duplicate_count += 1
                uids = sorted(placements.keys())
                nodes = [item.get("node") for item in placements.values()]
                overlap = {
                    "workload": workload,
                    "start_ms": max(item["since_ms"] for item in placements.values()),
                    "uids": uids,
                    "nodes": nodes,
                    "end_ms": None,
                    "closed": False,
                }
                self.open_overlaps[workload] = overlap
                self._add(
                    "DUPLICATE_WORKLOAD_PLACEMENT",
                    time_ms,
                    f"workload {workload} is Running on {len(placements)} nodes: {list(zip(uids, nodes))}",
                    evidence=overlap,
                )
                old_uids = [old_uid for old_uid in placements if old_uid != uid]
                for old_uid in old_uids:
                    terminated = self.terminated_at.get(old_uid)
                    if terminated is None or terminated > time_ms:
                        self.drain_violations += 1
                        self._add(
                            "DRAIN_ORDER_VIOLATION",
                            time_ms,
                            f"replacement {uid} started before old pod {old_uid} was terminated",
                            evidence={
                                "workload": workload,
                                "old_uid": old_uid,
                                "new_uid": uid,
                                "old_terminated_at_ms": terminated,
                                "new_running_at_ms": time_ms,
                            },
                            severity=SEVERITY_WARNING,
                        )


def audit_events(events: Iterable[Any], config: ValidatorConfig | None = None) -> AuditResult:
    return TraceAuditor(config or ValidatorConfig()).audit(events)
