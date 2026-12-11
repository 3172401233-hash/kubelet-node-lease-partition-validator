import unittest

from node_lease_partition_validator.config import ValidatorConfig
from node_lease_partition_validator.controllers import build_partition_controller_views, evaluate_controller_view


class ControllerViewTests(unittest.TestCase):
    def test_lag_creates_different_views_at_same_time(self) -> None:
        config = ValidatorConfig()
        views = build_partition_controller_views(config)
        at_detection = {
            view.controller_id: view
            for view in views
            if view.observed_at_ms == 1250
        }
        self.assertEqual(
            at_detection["lease-view-controller"].phase,
            "NotReady",
        )
        self.assertEqual(at_detection["node-status-controller"].phase, "Healthy")
        self.assertEqual(at_detection["eviction-controller"].phase, "Healthy")
        self.assertTrue(
            any(
                view.controller_id == "eviction-controller" and view.not_ready
                for view in views
            )
        )

    def test_boundary_uses_view_time(self) -> None:
        config = ValidatorConfig(lease_ttl_ms=1000)
        view = evaluate_controller_view(
            "c", "node-a", 1200, 250, config, lag_ms=100
        )
        self.assertEqual(view.view_time_ms, 1100)
        self.assertFalse(view.not_ready)
        boundary = evaluate_controller_view(
            "c", "node-a", 1350, 250, config, lag_ms=100
        )
        self.assertEqual(boundary.view_time_ms, 1250)
        self.assertTrue(boundary.not_ready)


if __name__ == "__main__":
    unittest.main()
