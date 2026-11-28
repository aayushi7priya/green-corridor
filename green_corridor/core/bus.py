"""
Minimal async pub/sub "topic bus" that mimics the Kafka interface the design
document specifies (keyed messages, one topic -> many subscribers).

This lets the whole pipeline run in a single local process with zero infra.
Swapping to real Kafka/Redpanda/Condense later only means writing a second
implementation of Bus underneath the same publish()/subscribe() interface --
the stage and simulator code never touches Kafka directly, per the design
doc's "keep the maths in plain functions, only a thin wrapper reads and
writes topics" rule.
"""
from __future__ import annotations

import asyncio
import time
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any, Callable, Coroutine


@dataclass
class Message:
    topic: str
    key: str
    value: dict
    ts: float = field(default_factory=time.time)


Handler = Callable[[Message], Coroutine[Any, Any, None]]


class Bus:
    """In-memory async topic bus. One asyncio.Queue fan-out per subscriber."""

    def __init__(self) -> None:
        self._subscribers: dict[str, list[asyncio.Queue]] = defaultdict(list)
        self._last_by_key: dict[tuple[str, str], dict] = {}

    def subscribe(self, topic: str) -> asyncio.Queue:
        q: asyncio.Queue = asyncio.Queue()
        self._subscribers[topic].append(q)
        return q

    def unsubscribe(self, topic: str, q: asyncio.Queue) -> None:
        if q in self._subscribers[topic]:
            self._subscribers[topic].remove(q)

    async def publish(self, topic: str, key: str, value: dict) -> None:
        msg = Message(topic=topic, key=key, value=value)
        self._last_by_key[(topic, key)] = value
        for q in list(self._subscribers.get(topic, [])):
            await q.put(msg)

    def latest(self, topic: str, key: str) -> dict | None:
        return self._last_by_key.get((topic, key))

    async def consume(self, topic: str):
        """Async generator over all future messages on a topic."""
        q = self.subscribe(topic)
        try:
            while True:
                yield await q.get()
        finally:
            self.unsubscribe(topic, q)
