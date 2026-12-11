"""Deterministic canonical scenarios for the lease partition validator."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from .auditor import AuditResult, audit_events
from .config import DEFAULT_CONFIG, ValidatorConfig
from .controllers import build_partition_controller_views
from .coordinator import FencedNodeCoordinator
from .models import (
    EvictionRecord,
    LeaseRecord,
    LeaseUpdate,
    NodeIdentity,
    NodeState,
    PodRecord,
    WaitingPod,
)
from .network import NetworkBus


PARTITION_DURATION_MS = 2000
DRAIN_DURATION_MS = 2100


def identity(
    node: str,
    instance_id: str,
    certificate: str,
    generation: int,
    sequence: int,
) -> NodeIdentity:
    return NodeIdentity(
        node=node,
        kubelet_instance_id=instance_id,
        certificate_fingerprint=certificate,
        lease_generation=generation,
        renewal_sequence=sequence,
    )


def _lease_update(
    message_id: str,
    node: str,
    ident: NodeIdentity,
    renew_time_ms: int,
    sent_at_ms: int,
    deliver_at_ms: int | None = None,
) -> LeaseUpdate:
    return LeaseUpdate(
        message_id=message_id,
        node=node,
        identity=ident,
        renew_time_ms=renew_time_ms,
        sent_at_ms=sent_at_ms,
        delay_ms=max(0, (deliver_at_ms or sent_at_ms) - sent_at_ms),
    )


def _run_timeline(
    config: ValidatorConfig,
    duration_ms: int,
    callbacks: dict[int, list[Callable[[], None]]],
    *,
    probe_nodes: tuple[tuple[str, str], ...] = (
        ("node-b", "api"),
        ("node-c", "metrics"),
    ),
    coordinator: FencedNodeCoordinator | None = None,
) -> FencedNodeCoordinator:
    coord = coordinator or FencedNodeCoordinator(config)
    for now_ms in range(0, duration_ms + config.tick_ms, config.tick_ms):
        for callback in callbacks.get(now_ms, []):
            callback()
        coord.tick(now_ms)
        if now_ms % config.renew_interval_ms == 0:
            for node, workload in probe_nodes:
                coord.record_service_probe(node, workload, now_ms, ok=True)
    return coord


def _detection_metrics(coord: FencedNodeCoordinator) -> dict[str, Any]:
    for event in coord.trace_events():
        if event.event_type == "node_state" and event.data.get("phase") == "NotReady":
            return {
                "detected_at_ms": event.time_ms,
                "detection_latency_ms": event.data.get("detection_latency_ms"),
                "deadline_ms": event.data.get("deadline_ms"),
                "detected_after_expiry_ms": (
                    int(event.data.get("detection_latency_ms", 0))
                    - int(config_ttl(coord))
                ),
            }
    return {
        "detected_at_ms": None,
        "detection_latency_ms": None,
        "deadline_ms": coord.config.not_ready_deadline_ms,
        "detected_after_expiry_ms": None,
    }


def config_ttl(coord: FencedNodeCoordinator) -> int:
    return coord.config.lease_ttl_ms


def _audit(coord: FencedNodeCoordinator, config: ValidatorConfig) -> AuditResult:
    return audit_events(coord.trace_events(), config)


def run_partition_recovery(
    config: ValidatorConfig | None = None,
) -> dict[str, Any]:
    """Run the exact partition/restart/stale-Lease recovery scenario safely."""
    cfg = config or DEFAULT_CONFIG
    coord = FencedNodeCoordinator(cfg)
    bus = NetworkBus()

    old_a = identity(
        "node-a", "kubelet-a-instance-k1-pid-101", "sha256:cert-a-old", 100, 1
    )
    new_a = identity(
        "node-a", "kubelet-a-instance-k2-pid-202", "sha256:cert-a-new", 200, 1
    )
    b_identity = identity(
        "node-b", "kubelet-b-instance-k1", "sha256:cert-b-current", 10, 1
    )
    c_identity = identity(
        "node-c", "kubelet-c-instance-k1", "sha256:cert-c-current", 11, 1
    )

    coord.register_node("node-a", old_a, last_renew_ms=0, now_ms=0)
    coord.register_node("node-b", b_identity, last_renew_ms=0, now_ms=0)
    coord.register_node("node-c", c_identity, last_renew_ms=0, now_ms=0)
    coord.register_pod(
        PodRecord(
            uid="web-a-uid-1",
            workload="web",
            namespace="default",
            node="node-a",
            phase="Running",
            created_at_ms=0,
            updated_at_ms=0,
            running_at_ms=0,
        )
    )
    coord.register_pod(
        PodRecord(
            uid="api-b-uid-1",
            workload="api",
            namespace="default",
            node="node-b",
            phase="Running",
            created_at_ms=0,
            updated_at_ms=0,
            running_at_ms=0,
        )
    )
    coord.register_pod(
        PodRecord(
            uid="metrics-c-uid-1",
            workload="metrics",
            namespace="monitoring",
            node="node-c",
            phase="Running",
            created_at_ms=0,
            updated_at_ms=0,
            running_at_ms=0,
        )
    )

    bus.add_partition("node-a", 300, 1600)
    callbacks: dict[int, list[Callable[[], None]]] = {
        300: [lambda: coord.set_partition_active("node-a", True, 300)],
        1600: [lambda: coord.set_partition_active("node-a", False, 1600)],
        1650: [lambda: coord.note_kubelet_restart("node-a", new_a, 1650)],
        1700: [
            lambda: bus.send(
                "lease-a-new-k2",
                "lease",
                _lease_update(
                    "lease-a-new-k2", "node-a", new_a, 1700, 1700, 1700
                ),
                sent_at_ms=1700,
                deliver_at_ms=1700,
                node="node-a",
            )
        ],
        1800: [
            lambda: bus.send(
                "lease-a-stale-replay",
                "lease",
                _lease_update(
                    "lease-a-stale-replay",
                    "node-a",
                    identity(
                        "node-a",
                        old_a.kubelet_instance_id,
                        old_a.certificate_fingerprint,
                        old_a.lease_generation,
                        8,
                    ),
                    1500,
                    1750,
                    1800,
                ),
                sent_at_ms=1750,
                deliver_at_ms=1800,
                node="node-a",
            )
        ],
    }

    for renew_time in range(cfg.renew_interval_ms, 1600, cfg.renew_interval_ms):
        sequence = renew_time // cfg.renew_interval_ms + 1
        callbacks.setdefault(renew_time, []).append(
            lambda t=renew_time, seq=sequence: bus.send(
                f"lease-a-old-{t}",
                "lease",
                _lease_update(
                    f"lease-a-old-{t}",
                    "node-a",
                    identity(
                        "node-a",
                        old_a.kubelet_instance_id,
                        old_a.certificate_fingerprint,
                        old_a.lease_generation,
                        seq,
                    ),
                    t,
                    t,
                    t,
                ),
                sent_at_ms=t,
                deliver_at_ms=t,
                node="node-a",
            )
        )

    for unaffected_node, unaffected_identity in (("node-b", b_identity), ("node-c", c_identity)):
        for sequence, renew_time in enumerate(
            range(cfg.renew_interval_ms, PARTITION_DURATION_MS + 1, cfg.renew_interval_ms),
            start=2,
        ):
            current_identity = identity(
                unaffected_node,
                unaffected_identity.kubelet_instance_id,
                unaffected_identity.certificate_fingerprint,
                unaffected_identity.lease_generation,
                sequence,
            )
            callbacks.setdefault(renew_time, []).append(
                lambda t=renew_time, current=current_identity, node=unaffected_node: bus.send(
                    f"lease-{node}-healthy-{t}",
                    "lease",
                    _lease_update(f"lease-{node}-healthy-{t}", node, current, t, t, t),
                    sent_at_ms=t,
                    deliver_at_ms=t,
                    node=node,
                )
            )

    for now_ms in range(0, PARTITION_DURATION_MS + cfg.tick_ms, cfg.tick_ms):
        for callback in callbacks.get(now_ms, []):
            callback()
        bus.pump(now_ms, coord.handle_message)
        coord.tick(now_ms)
        if now_ms % cfg.renew_interval_ms == 0:
            coord.record_service_probe("node-b", "api", now_ms, ok=True)
            coord.record_service_probe("node-c", "metrics", now_ms, ok=True)

    audit = _audit(coord, cfg)
    detection = _detection_metrics(coord)
    final_a = coord.nodes["node-a"]
    probe_total = coord.counters["service_probes_total"]
    probe_failed = coord.counters["service_probes_failed"]
    controller_views = [view.to_dict() for view in build_partition_controller_views(cfg)]
    result = {
        "scenario": "partition_recovery",
        "title": "Partition, kubelet restart, and stale Lease replay",
        "ok": audit.ok
        and coord.counters["evictions_issued"] == 0
        and coord.counters["stale_identity_rejected"] >= 1
        and final_a.identity == new_a,
        "duration_ms": PARTITION_DURATION_MS,
        "config": cfg.to_dict(),
        "metrics": {
            **detection,
            "wrong_evictions": audit.metrics["wrong_evictions"],
            "evictions_issued": coord.counters["evictions_issued"],
            "held_intents": coord.counters["held_eviction_intents"],
            "held_intents_cancelled": coord.counters["evictions_cancelled"],
            "stale_leases_rejected": coord.counters["stale_identity_rejected"],
            "stale_identity_overwrites": audit.metrics["stale_identity_overwrites"],
            "duplicate_workload_placements": audit.metrics["duplicate_placement_events"],
            "max_concurrent_web": audit.metrics.get("max_concurrent_web", 1),
            "orphan_waiting_pods": audit.metrics["orphan_waiting_pods"],
            "unaffected_probes_total": probe_total,
            "unaffected_probes_failed": probe_failed,
            "final_node_a_phase": final_a.phase,
            "final_node_a_identity": final_a.identity.to_dict() if final_a.identity else None,
        },
        "audit": audit.to_dict(),
        "controller_views": controller_views,
        "resource_usage": coord.resource_usage(),
        "state": coord.snapshot(),
        "trace": [event.to_dict() for event in coord.trace_events()],
    }
    return result


def run_ordered_drain(config: ValidatorConfig | None = None) -> dict[str, Any]:
    """Run a real NotReady drain with a termination barrier before reschedule."""
    cfg = config or DEFAULT_CONFIG
    coord = FencedNodeCoordinator(cfg)
    bus = NetworkBus()

    old_a = identity(
        "node-a", "kubelet-a-instance-k1-pid-101", "sha256:cert-a", 100, 1
    )
    restarted_a = identity(
        "node-a", "kubelet-a-instance-k2-pid-303", "sha256:cert-a", 200, 1
    )
    b_identity = identity(
        "node-b", "kubelet-b-instance-k1", "sha256:cert-b-current", 10, 1
    )
    c_identity = identity(
        "node-c", "kubelet-c-instance-k1", "sha256:cert-c-current", 11, 1
    )

    coord.register_node("node-a", old_a, last_renew_ms=0, now_ms=0)
    coord.register_node("node-b", b_identity, last_renew_ms=0, now_ms=0)
    coord.register_node("node-c", c_identity, last_renew_ms=0, now_ms=0)
    coord.register_pod(
        PodRecord(
            uid="web-a-uid-1",
            workload="web",
            namespace="default",
            node="node-a",
            phase="Running",
            created_at_ms=0,
            updated_at_ms=0,
            running_at_ms=0,
        )
    )
    coord.register_pod(
        PodRecord(
            uid="api-b-uid-1",
            workload="api",
            namespace="default",
            node="node-b",
            phase="Running",
            created_at_ms=0,
            updated_at_ms=0,
            running_at_ms=0,
        )
    )
    coord.register_pod(
        PodRecord(
            uid="metrics-c-uid-1",
            workload="metrics",
            namespace="monitoring",
            node="node-c",
            phase="Running",
            created_at_ms=0,
            updated_at_ms=0,
            running_at_ms=0,
        )
    )

    callbacks: dict[int, list[Callable[[], None]]] = {
        250: [
            lambda: bus.send(
                "lease-a-old-250",
                "lease",
                _lease_update(
                    "lease-a-old-250",
                    "node-a",
                    identity(
                        "node-a",
                        old_a.kubelet_instance_id,
                        old_a.certificate_fingerprint,
                        old_a.lease_generation,
                        2,
                    ),
                    250,
                    250,
                    250,
                ),
                sent_at_ms=250,
                deliver_at_ms=250,
                node="node-a",
            )
        ],
        1350: [
            lambda: coord.issue_eviction(
                "EV-node-a-INTENT",
                1350,
                replacement_uid="web-b-uid-2",
                replacement_workload="web",
                target_node="node-b",
                namespace="default",
            )
        ],
        1600: [lambda: coord.note_kubelet_restart("node-a", restarted_a, 1600)],
        1650: [
            lambda: bus.send(
                "lease-a-restart-1650",
                "lease",
                _lease_update(
                    "lease-a-restart-1650", "node-a", restarted_a, 1650, 1650, 1650
                ),
                sent_at_ms=1650,
                deliver_at_ms=1650,
                node="node-a",
            )
        ],
        1800: [
            lambda: coord.mark_pod_terminated("web-a-uid-1", 1800),
            lambda: coord.schedule_pod("web-b-uid-2", 1800),
        ],
        1850: [lambda: coord.start_pod("web-b-uid-2", 1850)],
        2000: [
            lambda: bus.send(
                "lease-a-stale-after-drain",
                "lease",
                _lease_update(
                    "lease-a-stale-after-drain",
                    "node-a",
                    identity(
                        "node-a",
                        old_a.kubelet_instance_id,
                        old_a.certificate_fingerprint,
                        old_a.lease_generation,
                        9,
                    ),
                    1500,
                    1950,
                    2000,
                ),
                sent_at_ms=1950,
                deliver_at_ms=2000,
                node="node-a",
            )
        ],
    }

    for unaffected_node, unaffected_identity in (("node-b", b_identity), ("node-c", c_identity)):
        for sequence, renew_time in enumerate(
            range(cfg.renew_interval_ms, DRAIN_DURATION_MS + 1, cfg.renew_interval_ms),
            start=2,
        ):
            current_identity = identity(
                unaffected_node,
                unaffected_identity.kubelet_instance_id,
                unaffected_identity.certificate_fingerprint,
                unaffected_identity.lease_generation,
                sequence,
            )
            callbacks.setdefault(renew_time, []).append(
                lambda t=renew_time, current=current_identity, node=unaffected_node: bus.send(
                    f"lease-{node}-healthy-{t}",
                    "lease",
                    _lease_update(f"lease-{node}-healthy-{t}", node, current, t, t, t),
                    sent_at_ms=t,
                    deliver_at_ms=t,
                    node=node,
                )
            )

    for now_ms in range(0, DRAIN_DURATION_MS + cfg.tick_ms, cfg.tick_ms):
        for callback in callbacks.get(now_ms, []):
            callback()
        bus.pump(now_ms, coord.handle_message)
        coord.tick(now_ms)
        if now_ms % cfg.renew_interval_ms == 0:
            coord.record_service_probe("node-b", "api", now_ms, ok=True)
            coord.record_service_probe("node-c", "metrics", now_ms, ok=True)

    audit = _audit(coord, cfg)
    detection = _detection_metrics(coord)
    old_pod = coord.pods["web-a-uid-1"]
    new_pod = coord.pods["web-b-uid-2"]
    completed = [
        record
        for record in coord.evictions.values()
        if record.state == "Completed" and record.eviction_id == "EV-node-a-INTENT"
    ]
    handoff_ordered = (
        old_pod.terminated_at_ms is not None
        and new_pod.running_at_ms is not None
        and old_pod.terminated_at_ms < new_pod.running_at_ms
    )
    probe_total = coord.counters["service_probes_total"]
    probe_failed = coord.counters["service_probes_failed"]
    result = {
        "scenario": "ordered_drain",
        "title": "NotReady drain with termination barrier and ordered reschedule",
        "ok": audit.ok
        and handoff_ordered
        and len(completed) == 1
        and len(coord.waiting_pods) == 0,
        "duration_ms": DRAIN_DURATION_MS,
        "config": cfg.to_dict(),
        "metrics": {
            **detection,
            "wrong_evictions": audit.metrics["wrong_evictions"],
            "completed_evictions": len(completed),
            "waiting_pods_final": len(coord.waiting_pods),
            "waiting_pods_peak": coord.waiting_pods.peak_entries,
            "old_pod_terminated_at_ms": old_pod.terminated_at_ms,
            "new_pod_running_at_ms": new_pod.running_at_ms,
            "handoff_ordered": handoff_ordered,
            "duplicate_workload_placements": audit.metrics["duplicate_placement_events"],
            "drain_order_violations": audit.metrics["drain_order_violations"],
            "stale_leases_rejected": coord.counters["stale_identity_rejected"],
            "unaffected_probes_total": probe_total,
            "unaffected_probes_failed": probe_failed,
            "old_pod_phase": old_pod.phase,
            "new_pod_phase": new_pod.phase,
            "new_pod_node": new_pod.node,
        },
        "audit": audit.to_dict(),
        "resource_usage": coord.resource_usage(),
        "state": coord.snapshot(),
        "trace": [event.to_dict() for event in coord.trace_events()],
    }
    return result


def run_memory_pressure() -> dict[str, Any]:
    """Exercise tiny fixed caps and verify overflow is bounded/rejected."""
    cfg = ValidatorConfig(
        lease_ttl_ms=1000,
        tick_ms=50,
        max_leases=4,
        max_lease_bytes=2048,
        max_node_states=4,
        max_node_state_bytes=2048,
        max_eviction_records=4,
        max_eviction_bytes=4096,
        max_waiting_pods=4,
        max_waiting_pod_bytes=2048,
        max_pods=8,
        max_pod_bytes=4096,
        max_trace_events=16,
        max_trace_bytes=4096,
    )
    coord = FencedNodeCoordinator(cfg)
    rejections: dict[str, int] = {}

    for index in range(4):
        node = f"pressure-node-{index}"
        coord.register_node(
            node,
            identity(node, f"kubelet-{index}", f"cert-{index}", index + 1, 1),
            now_ms=index * 10,
        )

    def expect_rejection(store_name: str, operation: Callable[[], Any]) -> None:
        before = coord.resource_usage()[store_name]["rejected_writes"]
        try:
            operation()
        except Exception as exc:
            rejections[store_name] = rejections.get(store_name, 0) + 1
            rejections[store_name + "_error"] = f"{type(exc).__name__}: {exc}"
        after = coord.resource_usage()[store_name]["rejected_writes"]
        rejections[store_name + "_counter_delta"] = (
            rejections.get(store_name + "_counter_delta", 0) + max(0, after - before)
        )

    expect_rejection(
        "leases",
        lambda: coord.leases.put(
            "overflow-lease",
            LeaseRecord(
                node="pressure-overflow",
                identity=identity(
                    "pressure-overflow", "kubelet-overflow", "cert-overflow", 99, 1
                ),
                last_renew_ms=0,
                accepted_at_ms=0,
                message_id="overflow",
            ),
        ),
    )
    expect_rejection(
        "node_states",
        lambda: coord.nodes.put(
            "pressure-overflow-node",
            NodeState(
                node="pressure-overflow-node",
                phase="NotReady",
                observed_at_ms=0,
            ),
        ),
    )

    for index in range(4):
        record = EvictionRecord(
            eviction_id=f"EV-pressure-{index}",
            node=f"pressure-node-{index}",
            workload="pressure",
            pod_uid=f"pod-pressure-{index}",
            reason="capacity pressure",
            fence_generation=index + 1,
            state="Completed",
            created_at_ms=index,
            updated_at_ms=index,
        )
        coord.evictions.put(record.eviction_id, record)
    expect_rejection(
        "eviction_records",
        lambda: coord.evictions.put(
            "EV-pressure-overflow",
            EvictionRecord(
                eviction_id="EV-pressure-overflow",
                node="pressure-node-0",
                workload="pressure",
                pod_uid="pod-overflow",
                reason="overflow",
                fence_generation=99,
                state="Completed",
                created_at_ms=100,
                updated_at_ms=100,
            ),
        ),
    )

    for index in range(4):
        waiting = WaitingPod(
            waiting_id=f"WAIT-pressure-{index}",
            workload="pressure",
            pod_uid=f"waiting-pod-{index}",
            target_node="pressure-node-0",
            blocked_by_eviction=f"EV-pressure-{index}",
            created_at_ms=index,
            updated_at_ms=index,
        )
        coord.waiting_pods.put(waiting.waiting_id, waiting)
    expect_rejection(
        "waiting_pods",
        lambda: coord.waiting_pods.put(
            "WAIT-pressure-overflow",
            WaitingPod(
                waiting_id="WAIT-pressure-overflow",
                workload="pressure",
                pod_uid="waiting-overflow",
                target_node="pressure-node-0",
                blocked_by_eviction="EV-pressure-0",
                created_at_ms=100,
                updated_at_ms=100,
            ),
        ),
    )

    for index in range(100):
        coord.emit(
            "pressure-event",
            index,
            message=f"capacity pressure event {index}",
            data={"index": index, "payload": "x" * 24},
        )

    usage = coord.resource_usage()
    caps_ok = all(
        usage[name]["peak_entries"] <= usage[name]["max_entries"]
        and usage[name]["peak_bytes"] <= usage[name]["max_bytes"]
        for name in (
            "leases",
            "node_states",
            "eviction_records",
            "waiting_pods",
            "trace_events",
        )
    )
    return {
        "scenario": "memory_pressure",
        "ok": caps_ok and len(rejections) >= 4,
        "caps_enforced": caps_ok,
        "rejections": rejections,
        "trace_events_after_pressure": len(coord.trace),
        "resource_usage": usage,
    }


def run_all_scenarios(config: ValidatorConfig | None = None) -> dict[str, Any]:
    cfg = config or DEFAULT_CONFIG
    partition = run_partition_recovery(cfg)
    drain = run_ordered_drain(cfg)
    pressure = run_memory_pressure()
    return {
        "config": cfg.to_dict(),
        "partition_recovery": partition,
        "ordered_drain": drain,
        "memory_pressure": pressure,
    }
