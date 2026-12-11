"""Aggregate deterministic acceptance gates and JSON report generation."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .config import DEFAULT_CONFIG, ValidatorConfig
from .naive import run_naive_partition
from .scenario import (
    run_memory_pressure,
    run_ordered_drain,
    run_partition_recovery,
)


VALIDATOR_NAME = "kubelet-node-lease-partition-validator"
VERSION = "1.0.0"


@dataclass(frozen=True)
class Gate:
    name: str
    passed: bool
    detail: str
    expected: Any = None
    actual: Any = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "passed": self.passed,
            "detail": self.detail,
            "expected": self.expected,
            "actual": self.actual,
        }


def _gate(
    gates: list[Gate],
    name: str,
    passed: bool,
    detail: str,
    *,
    expected: Any = None,
    actual: Any = None,
) -> None:
    gates.append(Gate(name, bool(passed), detail, expected, actual))


def _usage_within_bounds(usage: dict[str, dict[str, int]], names: tuple[str, ...]) -> bool:
    return all(
        usage[name]["peak_entries"] <= usage[name]["max_entries"]
        and usage[name]["peak_bytes"] <= usage[name]["max_bytes"]
        for name in names
    )


def build_gates(
    partition: dict[str, Any],
    drain: dict[str, Any],
    naive: dict[str, Any],
    pressure: dict[str, Any],
    config: ValidatorConfig,
) -> list[Gate]:
    gates: list[Gate] = []
    pm = partition["metrics"]
    dm = drain["metrics"]
    nm = naive["metrics"]
    pu = partition["resource_usage"]
    du = drain["resource_usage"]
    pressure_usage = pressure["resource_usage"]

    _gate(
        gates,
        "config.lease_detection_deadline_is_two_ttl",
        config.not_ready_deadline_ms == 2 * config.lease_ttl_ms,
        f"lease TTL={config.lease_ttl_ms}ms, deadline={config.not_ready_deadline_ms}ms",
        expected=2 * config.lease_ttl_ms,
        actual=config.not_ready_deadline_ms,
    )
    for name in (
        "max_leases",
        "max_lease_bytes",
        "max_node_states",
        "max_node_state_bytes",
        "max_eviction_records",
        "max_eviction_bytes",
        "max_waiting_pods",
        "max_waiting_pod_bytes",
    ):
        _gate(gates, f"config.positive_{name}", getattr(config, name) > 0, f"{name}={getattr(config, name)}")

    _gate(
        gates,
        "partition.audit_has_no_critical_findings",
        partition["audit"]["ok"],
        f"critical findings={partition['audit']['metrics']['critical_findings']}",
        expected=0,
        actual=partition["audit"]["metrics"]["critical_findings"],
    )
    controller_views = partition.get("controller_views", [])
    views_at_detection = [
        view for view in controller_views if view.get("observed_at_ms") == pm.get("detected_at_ms")
    ]
    controller_view_mix = {str(view.get("phase")) for view in views_at_detection}
    _gate(
        gates,
        "partition.multiple_controller_views_disagree_but_authority_decides",
        len(controller_views) >= 10
        and controller_view_mix == {"Healthy", "NotReady"}
        and pm["wrong_evictions"] == 0
        and pm["evictions_issued"] == 0,
        f"views={len(controller_views)}, phases at detection={sorted(controller_view_mix)}",
        expected="same timestamp has Healthy and NotReady cache views; safe authority issues no eviction",
        actual=sorted(controller_view_mix),
    )
    _gate(
        gates,
        "partition.not_ready_detection_within_two_lease_windows",
        pm["detection_latency_ms"] is not None
        and pm["detection_latency_ms"] <= config.not_ready_deadline_ms,
        f"detected at {pm['detected_at_ms']}ms, latency={pm['detection_latency_ms']}ms",
        expected=f"<= {config.not_ready_deadline_ms}ms from last heartbeat",
        actual=pm["detection_latency_ms"],
    )
    _gate(
        gates,
        "partition.zero_wrong_evictions",
        pm["wrong_evictions"] == 0 and pm["evictions_issued"] == 0,
        f"wrong={pm['wrong_evictions']}, issued={pm['evictions_issued']}",
        expected=0,
        actual={"wrong": pm["wrong_evictions"], "issued": pm["evictions_issued"]},
    )
    _gate(
        gates,
        "partition.no_stale_identity_overwrite",
        pm["stale_identity_overwrites"] == 0,
        "authority rejects older Lease generation instead of last-write-wins",
        expected=0,
        actual=pm["stale_identity_overwrites"],
    )
    _gate(
        gates,
        "partition.stale_lease_replayed_after_recovery_is_rejected",
        pm["stale_leases_rejected"] >= 1,
        f"rejected stale Lease writes={pm['stale_leases_rejected']}",
        expected=">= 1",
        actual=pm["stale_leases_rejected"],
    )
    _gate(
        gates,
        "partition.no_duplicate_workload",
        pm["duplicate_workload_placements"] == 0 and pm["max_concurrent_web"] == 1,
        f"duplicate events={pm['duplicate_workload_placements']}, max concurrent web={pm['max_concurrent_web']}",
        expected=1,
        actual=pm["max_concurrent_web"],
    )
    _gate(
        gates,
        "partition.no_orphan_waiting_pod",
        pm["orphan_waiting_pods"] == 0,
        "no replacement is left without a destination or drain record",
        expected=0,
        actual=pm["orphan_waiting_pods"],
    )
    _gate(
        gates,
        "partition.unaffected_nodes_keep_serving",
        pm["unaffected_probes_failed"] == 0 and pm["unaffected_probes_total"] > 0,
        f"probes={pm['unaffected_probes_total']}, failed={pm['unaffected_probes_failed']}",
        expected="0 failed",
        actual={"total": pm["unaffected_probes_total"], "failed": pm["unaffected_probes_failed"]},
    )
    final_identity = pm["final_node_a_identity"] or {}
    _gate(
        gates,
        "partition.final_state_uses_current_kubelet_certificate_and_generation",
        pm["final_node_a_phase"] == "Healthy"
        and final_identity.get("kubelet_instance_id") == "kubelet-a-instance-k2-pid-202"
        and final_identity.get("certificate_fingerprint") == "sha256:cert-a-new"
        and final_identity.get("lease_generation") == 200,
        f"phase={pm['final_node_a_phase']}, identity={final_identity}",
        expected="Healthy with k2/cert-a-new/generation-200",
        actual=pm["final_node_a_phase"],
    )
    _gate(
        gates,
        "partition.held_eviction_is_cancelled_after_identity_recovery",
        pm["held_intents"] == 1 and pm["held_intents_cancelled"] == 1,
        f"held={pm['held_intents']}, cancelled={pm['held_intents_cancelled']}",
        expected={"held": 1, "cancelled": 1},
        actual={"held": pm["held_intents"], "cancelled": pm["held_intents_cancelled"]},
    )
    _gate(
        gates,
        "partition.four_required_stores_within_fixed_limits",
        _usage_within_bounds(pu, ("leases", "node_states", "eviction_records", "waiting_pods")),
        json.dumps(
            {name: pu[name] for name in ("leases", "node_states", "eviction_records", "waiting_pods")},
            ensure_ascii=False,
            sort_keys=True,
        ),
        expected="peak entries/bytes <= configured caps",
        actual="within bounds",
    )
    _gate(
        gates,
        "partition.trace_ring_within_cap",
        len(partition["trace"]) <= config.max_trace_events
        and pu["trace_events"]["peak_bytes"] <= config.max_trace_bytes,
        f"trace events={len(partition['trace'])}",
        expected=f"<= {config.max_trace_events} events",
        actual=len(partition["trace"]),
    )

    _gate(
        gates,
        "drain.audit_has_no_critical_findings",
        drain["audit"]["ok"],
        f"critical findings={drain['audit']['metrics']['critical_findings']}",
        expected=0,
        actual=drain["audit"]["metrics"]["critical_findings"],
    )
    _gate(
        gates,
        "drain.not_ready_detection_within_two_lease_windows",
        dm["detection_latency_ms"] is not None
        and dm["detection_latency_ms"] <= config.not_ready_deadline_ms,
        f"latency={dm['detection_latency_ms']}ms",
        expected=f"<= {config.not_ready_deadline_ms}ms",
        actual=dm["detection_latency_ms"],
    )
    _gate(
        gates,
        "drain.zero_wrong_evictions",
        dm["wrong_evictions"] == 0,
        f"wrong={dm['wrong_evictions']}",
        expected=0,
        actual=dm["wrong_evictions"],
    )
    _gate(
        gates,
        "drain.legitimate_eviction_completes_once",
        dm["completed_evictions"] == 1,
        f"completed={dm['completed_evictions']}",
        expected=1,
        actual=dm["completed_evictions"],
    )
    _gate(
        gates,
        "drain.old_pod_terminates_before_replacement_runs",
        dm["handoff_ordered"] is True,
        f"old terminated={dm['old_pod_terminated_at_ms']}ms, new running={dm['new_pod_running_at_ms']}ms",
        expected="old termination < new Running",
        actual={
            "old_terminated": dm["old_pod_terminated_at_ms"],
            "new_running": dm["new_pod_running_at_ms"],
        },
    )
    _gate(
        gates,
        "drain.no_duplicate_or_order_violation",
        dm["duplicate_workload_placements"] == 0 and dm["drain_order_violations"] == 0,
        f"duplicates={dm['duplicate_workload_placements']}, order violations={dm['drain_order_violations']}",
        expected=0,
        actual={
            "duplicates": dm["duplicate_workload_placements"],
            "order_violations": dm["drain_order_violations"],
        },
    )
    _gate(
        gates,
        "drain.waiting_pod_queue_is_bounded_and_drained",
        dm["waiting_pods_final"] == 0 and 1 <= dm["waiting_pods_peak"] <= config.max_waiting_pods,
        f"final={dm['waiting_pods_final']}, peak={dm['waiting_pods_peak']}",
        expected="final 0; peak >= 1 and <= cap",
        actual={"final": dm["waiting_pods_final"], "peak": dm["waiting_pods_peak"]},
    )
    _gate(
        gates,
        "drain.final_pod_locations_are_exactly_one_placement",
        dm["old_pod_phase"] == "Terminated"
        and dm["new_pod_phase"] == "Running"
        and dm["new_pod_node"] == "node-b",
        f"old={dm['old_pod_phase']} on node-a, new={dm['new_pod_phase']} on {dm['new_pod_node']}",
        expected="old Terminated on node-a; new Running on node-b",
        actual={"old": dm["old_pod_phase"], "new": dm["new_pod_phase"], "node": dm["new_pod_node"]},
    )
    _gate(
        gates,
        "drain.stale_lease_after_handoff_is_rejected",
        dm["stale_leases_rejected"] >= 1,
        f"rejected={dm['stale_leases_rejected']}",
        expected=">= 1",
        actual=dm["stale_leases_rejected"],
    )
    _gate(
        gates,
        "drain.unaffected_nodes_keep_serving",
        dm["unaffected_probes_failed"] == 0 and dm["unaffected_probes_total"] > 0,
        f"probes={dm['unaffected_probes_total']}, failed={dm['unaffected_probes_failed']}",
        expected="0 failed",
        actual={"total": dm["unaffected_probes_total"], "failed": dm["unaffected_probes_failed"]},
    )
    _gate(
        gates,
        "drain.required_stores_within_fixed_limits",
        _usage_within_bounds(du, ("leases", "node_states", "eviction_records", "waiting_pods")),
        "all drain stores respect entry and byte caps",
        expected="within bounds",
        actual="within bounds",
    )

    _gate(
        gates,
        "naive.unsafe_controller_reproduces_failure",
        naive["ok"] is False and naive["expected_to_fail_safety"] is True,
        "the arrival-order reference must not pass the safety audit",
        expected="audit failures",
        actual=nm["critical_findings"],
    )
    _gate(
        gates,
        "naive.reproduces_wrong_eviction",
        nm["wrong_evictions"] >= 1,
        f"wrong evictions={nm['wrong_evictions']}",
        expected=">= 1",
        actual=nm["wrong_evictions"],
    )
    _gate(
        gates,
        "naive.reproduces_stale_identity_overwrite",
        nm["stale_identity_overwrites"] >= 1,
        f"stale overwrites={nm['stale_identity_overwrites']}",
        expected=">= 1",
        actual=nm["stale_identity_overwrites"],
    )
    _gate(
        gates,
        "naive.reproduces_dual_node_placement",
        nm["duplicate_placement_events"] >= 1 and nm.get("max_concurrent_web", 0) >= 2,
        f"duplicate events={nm['duplicate_placement_events']}, max concurrent web={nm.get('max_concurrent_web')}",
        expected="max concurrent >= 2",
        actual=nm.get("max_concurrent_web"),
    )
    _gate(
        gates,
        "naive.reproduces_drain_order_interleaving",
        nm["drain_order_violations"] >= 1,
        f"order violations={nm['drain_order_violations']}",
        expected=">= 1",
        actual=nm["drain_order_violations"],
    )
    _gate(
        gates,
        "naive.detects_old_instance_reported_as_healthy",
        any(finding["code"] == "STALE_INSTANCE_HEALTH" for finding in naive["audit"]["findings"]),
        "stale Lease causes a brief Healthy view with the dead kubelet identity",
        expected="STALE_INSTANCE_HEALTH finding",
        actual=[finding["code"] for finding in naive["audit"]["findings"]],
    )

    _gate(
        gates,
        "pressure.capacity_overflow_is_rejected",
        pressure["ok"] is True and pressure["caps_enforced"] is True,
        f"rejection counters={pressure['rejections']}",
        expected="all four required stores enforce caps",
        actual=pressure["rejections"],
    )
    _gate(
        gates,
        "pressure.trace_ring_stays_at_cap",
        pressure["trace_events_after_pressure"] <= config.max_trace_events
        and pressure_usage["trace_events"]["peak_bytes"] <= config.max_trace_bytes,
        f"trace retained={pressure['trace_events_after_pressure']}",
        expected=f"<= {config.max_trace_events}",
        actual=pressure["trace_events_after_pressure"],
    )
    _gate(
        gates,
        "pressure.all_stores_peak_within_small_caps",
        _usage_within_bounds(
            pressure_usage,
            ("leases", "node_states", "eviction_records", "waiting_pods", "trace_events"),
        ),
        "small-cap pressure configuration never exceeds fixed bounds",
        expected="within small caps",
        actual="within bounds",
    )
    return gates


def run_acceptance(
    artifacts_dir: str | Path | None = "artifacts",
    *,
    write: bool = True,
    config: ValidatorConfig | None = None,
) -> dict[str, Any]:
    cfg = config or DEFAULT_CONFIG
    partition = run_partition_recovery(cfg)
    drain = run_ordered_drain(cfg)
    naive = run_naive_partition(cfg)
    pressure = run_memory_pressure()
    gates = build_gates(partition, drain, naive, pressure, cfg)
    passed = sum(1 for gate in gates if gate.passed)
    verdict = "PASS" if passed == len(gates) else "FAIL"
    report = {
        "validator": VALIDATOR_NAME,
        "version": VERSION,
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "verdict": verdict,
        "summary": {
            "total_gates": len(gates),
            "passed_gates": passed,
            "failed_gates": len(gates) - passed,
            "wrong_evictions_safe_scenarios": (
                partition["metrics"]["wrong_evictions"] + drain["metrics"]["wrong_evictions"]
            ),
            "safe_not_ready_detection_max_latency_ms": max(
                partition["metrics"]["detection_latency_ms"] or 0,
                drain["metrics"]["detection_latency_ms"] or 0,
            ),
            "not_ready_deadline_ms": cfg.not_ready_deadline_ms,
        },
        "gates": [gate.to_dict() for gate in gates],
        "scenarios": {
            "partition_recovery": partition,
            "ordered_drain": drain,
            "naive_partition_reproduction": naive,
            "memory_pressure": pressure,
        },
    }

    if write and artifacts_dir is not None:
        directory = Path(artifacts_dir)
        directory.mkdir(parents=True, exist_ok=True)
        report_path = directory / "node-lease-partition-report.json"
        summary_path = directory / "acceptance-summary.json"
        report_path.write_text(
            json.dumps(report, ensure_ascii=False, indent=2, sort_keys=False) + "\n",
            encoding="utf-8",
        )
        summary = {
            "validator": VALIDATOR_NAME,
            "version": VERSION,
            "generated_at_utc": report["generated_at_utc"],
            "verdict": verdict,
            "summary": report["summary"],
            "failed_gates": [gate.to_dict() for gate in gates if not gate.passed],
            "report_path": str(report_path),
        }
        summary_path.write_text(
            json.dumps(summary, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
    return report
