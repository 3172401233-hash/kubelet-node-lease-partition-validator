#!/usr/bin/env python3
"""Run the three core checks and print the validator's key numbers."""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from node_lease_partition_validator import (  # noqa: E402
    run_naive_partition,
    run_ordered_drain,
    run_partition_recovery,
)


def main() -> int:
    partition = run_partition_recovery()
    drain = run_ordered_drain()
    naive = run_naive_partition()

    print("partition recovery:")
    print(f"  ok={partition['ok']}")
    print(f"  detection_latency_ms={partition['metrics']['detection_latency_ms']}")
    print(f"  wrong_evictions={partition['metrics']['wrong_evictions']}")
    print(f"  stale_leases_rejected={partition['metrics']['stale_leases_rejected']}")
    print(f"  max_concurrent_web={partition['metrics']['max_concurrent_web']}")

    print("ordered drain:")
    print(f"  ok={drain['ok']}")
    print(f"  handoff_ordered={drain['metrics']['handoff_ordered']}")
    print(f"  old_terminated_at={drain['metrics']['old_pod_terminated_at_ms']}ms")
    print(f"  new_running_at={drain['metrics']['new_pod_running_at_ms']}ms")
    print(f"  waiting_pods_peak={drain['metrics']['waiting_pods_peak']}")

    print("naive contrast:")
    print(f"  safety_audit_ok={naive['ok']}")
    print(f"  wrong_evictions={naive['metrics']['wrong_evictions']}")
    print(f"  stale_overwrites={naive['metrics']['stale_identity_overwrites']}")
    print(f"  max_concurrent_web={naive['metrics']['max_concurrent_web']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
