"""Fixed-capacity containers with conservative byte accounting."""

from __future__ import annotations

from collections import OrderedDict
from typing import Any, Callable, Iterator


class CapacityExceeded(RuntimeError):
    """Raised when a hard-capacity store cannot accept an entry."""


def estimate_size(value: Any) -> int:
    memory_size = getattr(value, "memory_size", None)
    if callable(memory_size):
        return int(memory_size())
    if isinstance(value, str):
        return len(value.encode("utf-8")) + 49
    if isinstance(value, bytes):
        return len(value) + 49
    if isinstance(value, (int, float, bool)):
        return 28
    if value is None:
        return 16
    return len(repr(value).encode("utf-8")) + 64


class BoundedStore:
    """Ordered key/value store with entry and estimated-byte limits.

    By default overflow is rejected so safety records cannot disappear silently.
    Set ``evict_oldest=True`` for caches where LRU/FIFO replacement is valid.
    """

    def __init__(
        self,
        name: str,
        max_entries: int,
        max_bytes: int,
        *,
        evict_oldest: bool = False,
        size_fn: Callable[[Any], int] | None = None,
    ) -> None:
        self.name = name
        self.max_entries = max_entries
        self.max_bytes = max_bytes
        self.evict_oldest = evict_oldest
        self._size_fn = size_fn or estimate_size
        self._data: OrderedDict[str, Any] = OrderedDict()
        self._sizes: dict[str, int] = {}
        self.current_bytes = 0
        self.peak_entries = 0
        self.peak_bytes = 0
        self.rejected_writes = 0
        self.evicted_entries = 0

    def _entry_size(self, value: Any, size: int | None) -> int:
        if size is not None:
            if size < 0:
                raise ValueError("size must be non-negative")
            return size
        return self._size_fn(value)

    def _account_peak(self) -> None:
        self.peak_entries = max(self.peak_entries, len(self._data))
        self.peak_bytes = max(self.peak_bytes, self.current_bytes)

    def _evict_one_oldest(self) -> None:
        if not self._data:
            return
        key, value = self._data.popitem(last=False)
        self.current_bytes -= self._sizes.pop(key, 0)
        self.evicted_entries += 1
        del value

    def put(self, key: str, value: Any, size: int | None = None) -> Any:
        entry_size = self._entry_size(value, size)
        if entry_size > self.max_bytes:
            self.rejected_writes += 1
            raise CapacityExceeded(
                f"{self.name}: single entry needs {entry_size} bytes > {self.max_bytes}"
            )

        if key in self._data:
            old_size = self._sizes[key]
            projected_bytes = self.current_bytes - old_size + entry_size
            if projected_bytes > self.max_bytes:
                self.rejected_writes += 1
                raise CapacityExceeded(
                    f"{self.name}: replacement would use {projected_bytes} bytes > {self.max_bytes}"
                )
            self.current_bytes -= old_size
            self._data[key] = value
            self._sizes[key] = entry_size
            self.current_bytes += entry_size
            self._data.move_to_end(key)
            self._account_peak()
            return value

        if not self.evict_oldest:
            if len(self._data) >= self.max_entries:
                self.rejected_writes += 1
                raise CapacityExceeded(
                    f"{self.name}: entry limit {self.max_entries} reached"
                )
            if self.current_bytes + entry_size > self.max_bytes:
                self.rejected_writes += 1
                raise CapacityExceeded(
                    f"{self.name}: byte limit {self.max_bytes} reached "
                    f"({self.current_bytes}+{entry_size})"
                )
        else:
            while len(self._data) >= self.max_entries:
                self._evict_one_oldest()
            while self.current_bytes + entry_size > self.max_bytes:
                self._evict_one_oldest()
                if not self._data:
                    break

        self._data[key] = value
        self._sizes[key] = entry_size
        self.current_bytes += entry_size
        self._account_peak()
        return value

    def get(self, key: str, default: Any = None) -> Any:
        return self._data.get(key, default)

    def pop(self, key: str, default: Any = None) -> Any:
        if key not in self._data:
            return default
        value = self._data.pop(key)
        self.current_bytes -= self._sizes.pop(key, 0)
        return value

    def __getitem__(self, key: str) -> Any:
        return self._data[key]

    def __contains__(self, key: object) -> bool:
        return key in self._data

    def __len__(self) -> int:
        return len(self._data)

    def __iter__(self) -> Iterator[str]:
        return iter(self._data)

    def keys(self) -> list[str]:
        return list(self._data.keys())

    def values(self) -> list[Any]:
        return list(self._data.values())

    def items(self) -> list[tuple[str, Any]]:
        return list(self._data.items())

    def usage(self) -> dict[str, int]:
        return {
            "entries": len(self._data),
            "peak_entries": self.peak_entries,
            "max_entries": self.max_entries,
            "bytes": self.current_bytes,
            "peak_bytes": self.peak_bytes,
            "max_bytes": self.max_bytes,
            "rejected_writes": self.rejected_writes,
            "evicted_entries": self.evicted_entries,
        }


class BoundedRing(BoundedStore):
    """Append-only event ring that drops the oldest events under pressure."""

    def __init__(self, name: str, max_events: int, max_bytes: int) -> None:
        super().__init__(
            name,
            max_events,
            max_bytes,
            evict_oldest=True,
        )
        self._next_sequence = 0

    def append(self, event: Any, size: int | None = None) -> Any:
        key = getattr(event, "event_id", None) or f"event-{self._next_sequence:08d}"
        if not isinstance(key, str):
            key = str(key)
        self._next_sequence += 1
        return self.put(key, event, size)
