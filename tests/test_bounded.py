import unittest

from node_lease_partition_validator.bounded import BoundedRing, BoundedStore, CapacityExceeded


class BoundedStoreTests(unittest.TestCase):
    def test_entry_capacity_is_hard_enforced(self) -> None:
        store = BoundedStore("test", max_entries=2, max_bytes=10_000)
        store.put("a", "a")
        store.put("b", "bb")
        with self.assertRaises(CapacityExceeded):
            store.put("c", "ccc")
        self.assertEqual(store.keys(), ["a", "b"])
        self.assertEqual(store.usage()["rejected_writes"], 1)

    def test_byte_capacity_accounts_replacement(self) -> None:
        store = BoundedStore("test", max_entries=10, max_bytes=20)
        store.put("key", "abc", size=6)
        self.assertEqual(store.current_bytes, 6)
        store.put("key", "abcdef", size=10)
        self.assertEqual(store.current_bytes, 10)
        with self.assertRaises(CapacityExceeded):
            store.put("other", "x", size=12)

    def test_oversized_replacement_is_rejected_without_mutating_old_value(self) -> None:
        store = BoundedStore("test", max_entries=2, max_bytes=10)
        store.put("a", "old", size=4)
        store.put("b", "value", size=4)
        with self.assertRaises(CapacityExceeded):
            store.put("a", "new-value", size=8)
        self.assertEqual(store.get("a"), "old")
        self.assertEqual(store.current_bytes, 8)

    def test_ring_evicts_oldest_and_remains_bounded(self) -> None:
        ring = BoundedRing("events", max_events=3, max_bytes=10_000)
        for index in range(10):
            ring.append({"id": index}, size=10)
        self.assertEqual(len(ring), 3)
        self.assertEqual(ring.keys(), ["event-00000007", "event-00000008", "event-00000009"])
        self.assertEqual(ring.usage()["evicted_entries"], 7)


if __name__ == "__main__":
    unittest.main()
