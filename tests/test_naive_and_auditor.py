import unittest

from node_lease_partition_validator.auditor import audit_events
from node_lease_partition_validator.config import ValidatorConfig
from node_lease_partition_validator.naive import run_naive_partition


class NaiveContrastTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.result = run_naive_partition()

    def test_naive_controller_reproduces_all_pathologies(self) -> None:
        metrics = self.result["metrics"]
        self.assertFalse(self.result["ok"])
        self.assertEqual(metrics["wrong_evictions"], 1)
        self.assertEqual(metrics["stale_identity_overwrites"], 1)
        self.assertGreaterEqual(metrics["duplicate_placement_events"], 1)
        self.assertGreaterEqual(metrics["drain_order_violations"], 1)
        self.assertEqual(metrics["max_concurrent_web"], 2)
        codes = {finding["code"] for finding in self.result["audit"]["findings"]}
        self.assertIn("WRONG_EVICTION_LIVE_NODE", codes)
        self.assertIn("STALE_IDENTITY_OVERWRITE", codes)
        self.assertIn("STALE_INSTANCE_HEALTH", codes)
        self.assertIn("DUPLICATE_WORKLOAD_PLACEMENT", codes)

    def test_auditor_detects_slow_not_ready(self) -> None:
        events = [
            {"time_ms": 0, "type": "lease_accepted", "node": "node-a", "data": {
                "identity": {"node": "node-a", "kubelet_instance_id": "k1", "certificate_fingerprint": "c1",
                             "lease_generation": 1, "renewal_sequence": 1},
                "renew_time_ms": 0,
            }},
            {"time_ms": 3000, "type": "node_state", "node": "node-a", "data": {"phase": "NotReady"}},
        ]
        result = audit_events(events, ValidatorConfig())
        self.assertFalse(result.ok)
        self.assertEqual(result.metrics["slow_not_ready"], 1)
        self.assertTrue(any(f.code == "SLOW_NOT_READY_DETECTION" for f in result.findings))

    def test_auditor_accepts_ordered_handoff(self) -> None:
        identity = {
            "node": "node-a",
            "kubelet_instance_id": "k1",
            "certificate_fingerprint": "c1",
            "lease_generation": 1,
            "renewal_sequence": 1,
        }
        events = [
            {"time_ms": 0, "type": "lease_accepted", "node": "node-a", "data": {"identity": identity, "renew_time_ms": 0}},
            {"time_ms": 1200, "type": "node_state", "node": "node-a", "data": {"phase": "NotReady"}},
            {"time_ms": 1300, "type": "eviction_issued", "node": "node-a", "data": {"eviction_id": "e1", "issued": True}},
            {"time_ms": 1800, "type": "pod_state", "data": {"uid": "old", "workload": "web", "node": "node-a", "phase": "Terminated"}},
            {"time_ms": 1850, "type": "pod_state", "data": {"uid": "new", "workload": "web", "node": "node-b", "phase": "Running"}},
        ]
        result = audit_events(events, ValidatorConfig())
        self.assertTrue(result.ok, result.findings)
        self.assertEqual(result.metrics["wrong_evictions"], 0)
        self.assertEqual(result.metrics["duplicate_placement_events"], 0)


if __name__ == "__main__":
    unittest.main()
