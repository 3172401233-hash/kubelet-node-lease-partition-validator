import unittest

from node_lease_partition_validator.scenario import (
    run_memory_pressure,
    run_ordered_drain,
    run_partition_recovery,
)


class CanonicalScenarioTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.partition = run_partition_recovery()
        cls.drain = run_ordered_drain()
        cls.pressure = run_memory_pressure()

    def test_partition_recovery_safe_invariants(self) -> None:
        metrics = self.partition["metrics"]
        self.assertTrue(self.partition["ok"])
        self.assertTrue(self.partition["audit"]["ok"])
        self.assertLessEqual(
            metrics["detection_latency_ms"], self.partition["config"]["not_ready_deadline_ms"]
        )
        self.assertEqual(metrics["detection_latency_ms"], 1000)
        self.assertEqual(metrics["detected_after_expiry_ms"], 0)
        self.assertEqual(metrics["wrong_evictions"], 0)
        self.assertEqual(metrics["evictions_issued"], 0)
        self.assertEqual(metrics["stale_identity_overwrites"], 0)
        self.assertGreaterEqual(metrics["stale_leases_rejected"], 1)
        self.assertEqual(metrics["duplicate_workload_placements"], 0)
        self.assertEqual(metrics["max_concurrent_web"], 1)
        self.assertEqual(metrics["orphan_waiting_pods"], 0)
        self.assertEqual(metrics["unaffected_probes_failed"], 0)
        self.assertEqual(metrics["final_node_a_phase"], "Healthy")
        self.assertEqual(metrics["final_node_a_identity"]["lease_generation"], 200)
        self.assertEqual(metrics["final_node_a_identity"]["certificate_fingerprint"], "sha256:cert-a-new")

    def test_ordered_drain_waits_for_termination_barrier(self) -> None:
        metrics = self.drain["metrics"]
        self.assertTrue(self.drain["ok"])
        self.assertTrue(self.drain["audit"]["ok"])
        self.assertLessEqual(
            metrics["detection_latency_ms"], self.drain["config"]["not_ready_deadline_ms"]
        )
        self.assertEqual(metrics["detection_latency_ms"], 1000)
        self.assertEqual(metrics["detected_after_expiry_ms"], 0)
        self.assertEqual(metrics["wrong_evictions"], 0)
        self.assertEqual(metrics["completed_evictions"], 1)
        self.assertTrue(metrics["handoff_ordered"])
        self.assertEqual(metrics["duplicate_workload_placements"], 0)
        self.assertEqual(metrics["drain_order_violations"], 0)
        self.assertEqual(metrics["waiting_pods_final"], 0)
        self.assertGreaterEqual(metrics["waiting_pods_peak"], 1)
        self.assertEqual(metrics["old_pod_phase"], "Terminated")
        self.assertEqual(metrics["new_pod_phase"], "Running")
        self.assertEqual(metrics["new_pod_node"], "node-b")

    def test_memory_pressure_respects_small_caps(self) -> None:
        self.assertTrue(self.pressure["ok"])
        self.assertTrue(self.pressure["caps_enforced"])
        self.assertEqual(self.pressure["rejections"]["leases"], 1)
        self.assertEqual(self.pressure["rejections"]["node_states"], 1)
        self.assertEqual(self.pressure["rejections"]["eviction_records"], 1)
        self.assertEqual(self.pressure["rejections"]["waiting_pods"], 1)
        usage = self.pressure["resource_usage"]
        for name in ("leases", "node_states", "eviction_records", "waiting_pods", "trace_events"):
            self.assertLessEqual(usage[name]["peak_entries"], usage[name]["max_entries"])
            self.assertLessEqual(usage[name]["peak_bytes"], usage[name]["max_bytes"])


if __name__ == "__main__":
    unittest.main()
