"""Kafka/Redpanda/Condense-backed Bus -- groundwork only, UNTESTED.

This is not wired into main.py and nothing here has been run against a
real broker: there's no Docker/Kafka in this environment, and Condense
sandbox access hasn't opened yet (see README "What I need from you").

It exists so that, once either becomes available, porting is "point this
at a broker" rather than a rewrite -- every stage and the simulator only
ever call Bus.publish()/Bus.consume() (see core/bus.py), never anything
Kafka-specific, so swapping the implementation behind that same interface
is the entire port.

Expected usage once a broker is available:

    from .core.kafka_bus import KafkaBus
    bus = KafkaBus(bootstrap_servers="localhost:9092")
    await bus.start()
    ...
    await bus.stop()

Needs `aiokafka` (not installed here -- imported lazily so the rest of the
app runs fine without it).

Open questions for the real Condense port (doc section 11, all "to verify"):
- Can custom Python code run inside Condense at all, or only
  connectors/transforms? If only the latter, the per-key in-memory state
  each stage keeps (S1's last-seq, S2's EMA, S3's active commands, S4's
  per-(ambulance,vehicle) alert state) needs to become Condense state
  rather than a Python dict.
- Is there a stream-table join primitive for "join car stream with latest
  ambulance state" (S4's single biggest dependency)? If not, S4's
  "keep the latest amb.progress in memory" pattern needs a different shape.
- Partition count/keying: this file keys by the same vehicle_id/signal_id
  the design doc specifies, assuming Kafka's keyed-ordering guarantee is
  available the same way in Condense.
"""
from __future__ import annotations

import json
import time

from .bus import Message


class KafkaBus:
    """Same publish()/consume()/latest() shape as core.bus.Bus, backed by
    a real Kafka-compatible broker instead of an in-process asyncio.Queue.
    """

    def __init__(self, bootstrap_servers: str = "localhost:9092") -> None:
        self.bootstrap_servers = bootstrap_servers
        self._producer = None
        self._consumers: dict[str, object] = {}
        self._last_by_key: dict[tuple[str, str], dict] = {}

    async def start(self) -> None:
        try:
            from aiokafka import AIOKafkaProducer
        except ImportError as exc:  # pragma: no cover - exercised only with aiokafka installed
            raise RuntimeError(
                "KafkaBus needs `pip install aiokafka` and a reachable broker. "
                "Use core.bus.Bus for local development without Docker."
            ) from exc
        self._producer = AIOKafkaProducer(
            bootstrap_servers=self.bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8"),
        )
        await self._producer.start()

    async def stop(self) -> None:
        if self._producer:
            await self._producer.stop()
        for consumer in self._consumers.values():
            await consumer.stop()  # type: ignore[attr-defined]

    async def publish(self, topic: str, key: str, value: dict) -> None:
        if self._producer is None:
            raise RuntimeError("call KafkaBus.start() before publish()")
        self._last_by_key[(topic, key)] = value
        await self._producer.send_and_wait(topic, value=value, key=key)

    def latest(self, topic: str, key: str) -> dict | None:
        # Local cache only, same caveat as core.bus.Bus: a second process
        # subscribing to this topic would need its own last-value cache or
        # a compacted topic / external state store, not this dict.
        return self._last_by_key.get((topic, key))

    async def consume(self, topic: str):
        """Async generator over messages on a topic, matching core.bus.Bus."""
        from aiokafka import AIOKafkaConsumer

        consumer = AIOKafkaConsumer(
            topic,
            bootstrap_servers=self.bootstrap_servers,
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
            key_deserializer=lambda k: k.decode("utf-8") if k else "",
            enable_auto_commit=True,
        )
        await consumer.start()
        self._consumers[topic] = consumer
        try:
            async for record in consumer:
                yield Message(topic=topic, key=record.key, value=record.value, ts=time.time())
        finally:
            await consumer.stop()
