import unittest

from node_lease_partition_validator.config import ValidatorConfig
from node_lease_partition_validator.coordinator import FencedNodeCoordinator
from node_lease_partition_validator.models import LeaseUpdate, NodeIdentity


def identity(generation: int, sequence: int, instance: str = "kubelet-1", cert: str = "cert-1") -> NodeIdentity:
    return NodeIdentity("node-a", instance, cert, generation, sequence)


def lease(message_id: str, ident: NodeIdentity, renew_at: int = 100) -> LeaseUpdate:
    return LeaseUpdate(message_id, "node-a", ident, renew_at, renew_at)


class IdentityFencingTests(unittest.TestCase):
    def setUp(self) -> None:
        self.coordinator = FencedNodeCoordinator(ValidatorConfig())
        self.coordinator.register_node("node-a", identity(100, 1), last_renew_ms=0, now_ms=0)

    def test_monotonic_renewal_accepted(self) -> None:
        result = self.coordinator.receive_lease(lease("seq-2", identity(100, 2), 250), 250)
        self.assertTrue(result["accepted"])
        self.assertEqual(self.coordinator.leases["node-a"].identity.renewal_sequence, 2)

    def test_older_generation_cannot_overwrite_new_identity(self) -> None:
        self.coordinator.receive_lease(lease("new", identity(200, 1, "kubelet-2", "cert-new"), 1700), 1700)
        result = self.coordinator.receive_lease(
            lease("old-replay", identity(100, 9), 1500), 1800
        )
        self.assertFalse(result["accepted"])
        self.assertEqual(result["reason"], "STALE_IDENTITY")
        current = self.coordinator.nodes["node-a"].identity
        self.assertEqual((current.lease_generation, current.kubelet_instance_id, current.certificate_fingerprint),
                         (200, "kubelet-2", "cert-new"))
        self.assertEqual(self.coordinator.counters["stale_identity_rejected"], 1)

    def test_same_generation_cannot_change_certificate_or_instance(self) -> None:
        result = self.coordinator.receive_lease(
            lease("identity-swap", identity(100, 2, "kubelet-2", "cert-new"), 250),
            250,
        )
        self.assertFalse(result["accepted"])
        self.assertEqual(result["reason"], "IDENTITY_BINDING_MISMATCH")

    def test_duplicate_sequence_rejected(self) -> None:
        result = self.coordinator.receive_lease(lease("duplicate", identity(100, 1), 250), 250)
        self.assertFalse(result["accepted"])
        self.assertEqual(result["reason"], "STALE_SEQUENCE")


if __name__ == "__main__":
    unittest.main()
