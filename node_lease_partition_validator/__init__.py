"""Deterministic validator for Node Lease partition and drain consistency."""

from .acceptance import VERSION, run_acceptance
from .auditor import AuditResult, audit_events
from .bounded import CapacityExceeded, BoundedStore, BoundedRing
from .config import DEFAULT_CONFIG, ValidatorConfig
from .controllers import ControllerView, build_partition_controller_views
from .coordinator import FencedNodeCoordinator
from .naive import run_naive_partition
from .scenario import (
    run_memory_pressure,
    run_ordered_drain,
    run_partition_recovery,
    run_all_scenarios,
)

__all__ = [
    "AuditResult",
    "BoundedRing",
    "BoundedStore",
    "CapacityExceeded",
    "DEFAULT_CONFIG",
    "ControllerView",
    "build_partition_controller_views",
    "FencedNodeCoordinator",
    "ValidatorConfig",
    "VERSION",
    "audit_events",
    "run_acceptance",
    "run_all_scenarios",
    "run_memory_pressure",
    "run_naive_partition",
    "run_ordered_drain",
    "run_partition_recovery",
]

__version__ = VERSION
