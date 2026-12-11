"""Command line interface for the node lease partition validator."""

from __future__ import annotations

import argparse
import dataclasses
import json
import sys
from pathlib import Path
from typing import Any, Sequence

from .acceptance import run_acceptance
from .auditor import audit_events
from .config import ValidatorConfig
from .naive import run_naive_partition
from .scenario import (
    run_memory_pressure,
    run_ordered_drain,
    run_partition_recovery,
)


def _jsonable(value: Any) -> Any:
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return dataclasses.asdict(value)
    if isinstance(value, dict):
        return {key: _jsonable(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(item) for item in value]
    return value


def _print_json(value: Any, output: str | None) -> None:
    text = json.dumps(_jsonable(value), ensure_ascii=False, indent=2, sort_keys=False) + "\n"
    if output:
        path = Path(output)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
    else:
        sys.stdout.write(text)


def _config_from_payload(payload: dict[str, Any]) -> ValidatorConfig:
    raw_config = payload.get("config", {})
    if not isinstance(raw_config, dict):
        raise ValueError("config must be a JSON object")
    allowed = {field.name for field in dataclasses.fields(ValidatorConfig)}
    kwargs = {key: value for key, value in raw_config.items() if key in allowed}
    return ValidatorConfig(**kwargs)


def _run_scenario(name: str) -> dict[str, Any]:
    if name == "partition":
        return run_partition_recovery()
    if name == "drain":
        return run_ordered_drain()
    if name == "naive":
        return run_naive_partition()
    if name == "pressure":
        return run_memory_pressure()
    if name == "all":
        return {
            "partition_recovery": run_partition_recovery(),
            "ordered_drain": run_ordered_drain(),
            "naive_partition_reproduction": run_naive_partition(),
            "memory_pressure": run_memory_pressure(),
        }
    raise ValueError(f"unknown scenario {name}")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python3 run_validator.py",
        description="Deterministic validator for Node Lease partition fencing and drain ordering.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    acceptance = subparsers.add_parser("acceptance", help="run all gates and write JSON reports")
    acceptance.add_argument("--artifacts-dir", default="artifacts", help="report directory")
    acceptance.add_argument("--no-write", action="store_true", help="do not write report files")

    run = subparsers.add_parser("run", help="run one deterministic scenario")
    run.add_argument(
        "--scenario",
        choices=("partition", "drain", "naive", "pressure", "all"),
        default="partition",
    )
    run.add_argument("--output", help="write JSON to this file instead of stdout")

    validate_trace = subparsers.add_parser(
        "validate-trace", help="audit a JSON event trace with the pure invariant checker"
    )
    validate_trace.add_argument("trace_path", help="JSON file containing events or an object with events")

    pressure = subparsers.add_parser("pressure", help="run fixed-capacity pressure reproduction")
    pressure.add_argument("--output", help="write JSON to this file instead of stdout")

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "acceptance":
        report = run_acceptance(
            artifacts_dir=None if args.no_write else args.artifacts_dir,
            write=not args.no_write,
        )
        summary = report["summary"]
        print(
            f"{report['verdict']}: {summary['passed_gates']}/{summary['total_gates']} gates passed; "
            f"safe wrong evictions={summary['wrong_evictions_safe_scenarios']}; "
            f"max NotReady latency={summary['safe_not_ready_detection_max_latency_ms']}ms "
            f"<= {summary['not_ready_deadline_ms']}ms"
        )
        for gate in report["gates"]:
            if not gate["passed"]:
                print(f"FAIL {gate['name']}: {gate['detail']}")
        return 0 if report["verdict"] == "PASS" else 1

    if args.command == "run":
        result = _run_scenario(args.scenario)
        _print_json(result, args.output)
        if args.scenario == "naive":
            return 0
        if isinstance(result, dict) and "ok" in result and result["ok"] is False:
            return 1
        return 0

    if args.command == "pressure":
        result = run_memory_pressure()
        _print_json(result, args.output)
        return 0 if result["ok"] else 1

    if args.command == "validate-trace":
        path = Path(args.trace_path)
        payload = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(payload, list):
            events = payload
            config = ValidatorConfig()
        elif isinstance(payload, dict):
            events = payload.get("events", [])
            config = _config_from_payload(payload)
        else:
            raise ValueError("trace JSON must be a list or an object with events")
        result = audit_events(events, config)
        _print_json(result.to_dict(), None)
        return 0 if result.ok else 1

    parser.error(f"unsupported command {args.command}")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
