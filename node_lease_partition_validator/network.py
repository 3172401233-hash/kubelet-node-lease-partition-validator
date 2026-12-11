"""Deterministic message bus with explicit network partition intervals."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable


@dataclass
class Message:
    message_id: str
    kind: str
    payload: Any
    sent_at_ms: int
    deliver_at_ms: int
    node: str | None = None
    sequence: int = 0
    delivered: bool = False


class NetworkBus:
    """A small logical network.

    Messages sent while a node link is partitioned are held until the partition
    end. Delivery is deterministic and ordered by requested delivery time and
    insertion sequence. Scenarios may still inject an explicitly delayed replay
    after recovery to model reordered stale writes.
    """

    def __init__(self) -> None:
        self.messages: list[Message] = []
        self.partitions: dict[str, list[tuple[int, int]]] = {}
        self.next_sequence = 0
        self.delivered_count = 0

    def add_partition(self, node: str, start_ms: int, end_ms: int) -> None:
        if end_ms <= start_ms:
            raise ValueError("partition end must be after start")
        self.partitions.setdefault(node, []).append((start_ms, end_ms))

    def partition_end(self, node: str, now_ms: int) -> int | None:
        ends = [
            end
            for start, end in self.partitions.get(node, [])
            if start <= now_ms < end
        ]
        return min(ends) if ends else None

    def is_partitioned(self, node: str | None, now_ms: int) -> bool:
        if not node:
            return False
        return self.partition_end(node, now_ms) is not None

    def send(
        self,
        message_id: str,
        kind: str,
        payload: Any,
        *,
        sent_at_ms: int,
        deliver_at_ms: int | None = None,
        node: str | None = None,
    ) -> Message:
        self.next_sequence += 1
        requested_delivery = sent_at_ms if deliver_at_ms is None else deliver_at_ms
        partition_end = self.partition_end(node, sent_at_ms)
        if partition_end is not None:
            requested_delivery = max(requested_delivery, partition_end)
        message = Message(
            message_id=message_id,
            kind=kind,
            payload=payload,
            sent_at_ms=sent_at_ms,
            deliver_at_ms=requested_delivery,
            node=node,
            sequence=self.next_sequence,
        )
        self.messages.append(message)
        return message

    def pump(self, now_ms: int, handler: Callable[[Message], Any]) -> list[Any]:
        due = [
            message
            for message in self.messages
            if not message.delivered and message.deliver_at_ms <= now_ms
        ]
        due.sort(key=lambda message: (message.deliver_at_ms, message.sequence))
        results = []
        for message in due:
            message.delivered = True
            self.delivered_count += 1
            results.append(handler(message))
        self.messages = [message for message in self.messages if not message.delivered]
        return results

    def pending_count(self) -> int:
        return len(self.messages)
