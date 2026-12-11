"""Deterministic controller cache views with explicit observation lag."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from .config import ValidatorConfig
from .models import PHASE_HEALTHY, PHASE_NOT_READY


@dataclass(frozen=True)
class ControllerView:
    controller_id: str
    node: str
    observed_at_ms: int
    view_time_ms: int
    lag_ms: int
    known_last_renew_ms: int | None
    phase: str
    not_ready: bool
    identity_generation: int | None = None

    def memory_size(self) -> int:
        return (
            len(self.controller_id.encode())
            + len(self.node.encode())
            + len(self.phase.encode())
            + 88
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "controller_id": self.controller_id,
            "node": self.node,
            "observed_at_ms": self.observed_at_ms,
            "view_time_ms": self.view_time_ms,
            "lag_ms": self.lag_ms,
            "known_last_renew_ms": self.known_last_renew_ms,
            "phase": self.phase,
            "not_ready": self.not_ready,
            "identity_generation": self.identity_generation,
        }


def evaluate_controller_view(
    controller_id: str,
    node: str,
    observed_at_ms: int,
    known_last_renew_ms: int | None,
    config: ValidatorConfig,
    *,
    lag_ms: int = 0,
    identity_generation: int | None = None,
) -> ControllerView:
    """Evaluate one controller's cached time view.

    ``observed_at_ms`` is when the controller processes the sample; ``lag_ms``
    models an older cache/event-stream view. The lease boundary is evaluated at
    the controller's view time, not at the global authoritative clock.
    """
    if lag_ms < 0:
        raise ValueError("lag_ms must be non-negative")
    view_time_ms = max(0, observed_at_ms - lag_ms)
    if known_last_renew_ms is None:
        not_ready = True
    else:
        not_ready = view_time_ms >= known_last_renew_ms + config.lease_ttl_ms
    return ControllerView(
        controller_id=controller_id,
        node=node,
        observed_at_ms=observed_at_ms,
        view_time_ms=view_time_ms,
        lag_ms=lag_ms,
        known_last_renew_ms=known_last_renew_ms,
        phase=PHASE_NOT_READY if not_ready else PHASE_HEALTHY,
        not_ready=not_ready,
        identity_generation=identity_generation,
    )


def build_partition_controller_views(config: ValidatorConfig) -> list[ControllerView]:
    """Sample the divergent controller views in the canonical partition timeline.

    Before recovery the API-visible last accepted Lease renewal is 250ms. Three
    controllers process that same fact with different cache lag, so at 1250ms
    they can disagree even though the authoritative coordinator has already
    reached the TTL boundary.
    """
    views: list[ControllerView] = []
    samples = (
        (1250, "lease-view-controller", 0, 250, 100),
        (1250, "node-status-controller", 100, 250, 100),
        (1250, "eviction-controller", 250, 250, 100),
        (1300, "node-status-controller", 100, 250, 100),
        (1300, "eviction-controller", 250, 250, 100),
        (1350, "node-status-controller", 100, 250, 100),
        (1350, "eviction-controller", 250, 250, 100),
        (1400, "node-status-controller", 100, 250, 100),
        (1450, "eviction-controller", 250, 250, 100),
        (1500, "eviction-controller", 250, 250, 100),
        (1600, "lease-view-controller", 0, 1500, 100),
        (1700, "lease-view-controller", 0, 1700, 200),
        (1800, "legacy-arrival-controller", 0, 1500, 100),
    )
    for observed_at, controller_id, lag, last_renew, generation in samples:
        views.append(
            evaluate_controller_view(
                controller_id,
                "node-a",
                observed_at,
                last_renew,
                config,
                lag_ms=lag,
                identity_generation=generation,
            )
        )
    return views
