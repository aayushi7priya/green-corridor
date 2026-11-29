"""S5: latency and outcome counters (doc 10)."""
from __future__ import annotations

import asyncio
import time
from collections import deque

from core.bus import Bus
from core.route_data import AMBULANCE_ROUTE_SEGMENTS

LATENCY_WINDOW = 200


def is_false_alert(value: dict) -> bool:
    """Doc's "false alerts: cars alerted that were not on the path" metric.

    S4 already gates on route segment + direction + position before ever
    sending an ALERTED message, so this should stay at zero -- it's a
    self-check on S4's own correctness, not a second decision path.
    """
    if value.get("state") != "ALERTED":
        return False
    if value.get("segment_id") not in AMBULANCE_ROUTE_SEGMENTS:
        return True
    distance_m = value.get("distance_m")
    return distance_m is None or distance_m <= 0


class MetricsState:
    def __init__(self) -> None:
        self.latencies_ms: deque[float] = deque(maxlen=LATENCY_WINDOW)
        self.signals_cleared_on_time = 0
        self.cannot_clear_count = 0
        self.false_alerts = 0  # not computed automatically; placeholder counter
        self.messages_total = 0
        self.commands_total = 0
        self.alerts_total = 0
        self.rejects_total = 0
        self.rejects_by_reason: dict[str, int] = {}
        self._window_start = time.time()
        self._window_count = 0
        self.messages_per_second = 0.0

    def percentile(self, p: float) -> float:
        if not self.latencies_ms:
            return 0.0
        data = sorted(self.latencies_ms)
        idx = min(len(data) - 1, int(len(data) * p))
        return data[idx]

    def snapshot(self) -> dict:
        return {
            "latency_p50_ms": round(self.percentile(0.5), 1),
            "latency_p95_ms": round(self.percentile(0.95), 1),
            "signals_cleared_on_time": self.signals_cleared_on_time,
            "cannot_clear_count": self.cannot_clear_count,
            "commands_total": self.commands_total,
            "alerts_total": self.alerts_total,
            "messages_per_second": round(self.messages_per_second, 1),
            "rejects_total": self.rejects_total,
            "rejects_by_reason": dict(self.rejects_by_reason),
            "false_alerts": self.false_alerts,
            "src_ts": int(time.time() * 1000),
        }


async def run_s5(bus: Bus, metrics_topic: str, metrics: MetricsState) -> None:
    async def watch_commands():
        async for msg in bus.consume("signal.commands"):
            metrics.commands_total += 1
            metrics._window_count += 1
            action = msg.value.get("action")
            if action == "CANNOT_CLEAR":
                metrics.cannot_clear_count += 1
            elif action == "RELEASE" and msg.value.get("cleared"):
                # Counted once per signal, when it releases having actually
                # held/gotten a green -- not once per HOLD_GREEN/EXTEND_GREEN
                # keep-alive message sent on every tick the ambulance
                # approaches it (that inflated this metric well past the
                # number of signals that exist).
                metrics.signals_cleared_on_time += 1
            amb_src_ts = msg.value.get("amb_src_ts")
            if amb_src_ts:
                metrics.latencies_ms.append(msg.value["src_ts"] - amb_src_ts)

    async def watch_alerts():
        async for msg in bus.consume("vehicle.alerts"):
            metrics.alerts_total += 1
            metrics._window_count += 1
            if is_false_alert(msg.value):
                metrics.false_alerts += 1

    async def watch_veh_clean():
        async for _ in bus.consume("veh.clean"):
            metrics.messages_total += 1
            metrics._window_count += 1

    async def watch_rejects(topic: str):
        async for msg in bus.consume(topic):
            metrics.rejects_total += 1
            reason = msg.value.get("reject_reason", "unknown")
            metrics.rejects_by_reason[reason] = metrics.rejects_by_reason.get(reason, 0) + 1

    asyncio.create_task(watch_commands())
    asyncio.create_task(watch_alerts())
    asyncio.create_task(watch_veh_clean())
    asyncio.create_task(watch_rejects("veh.rejects"))
    asyncio.create_task(watch_rejects("amb.rejects"))

    while True:
        await asyncio.sleep(1.0)
        elapsed = time.time() - metrics._window_start
        if elapsed > 0:
            metrics.messages_per_second = metrics._window_count / elapsed
        metrics._window_count = 0
        metrics._window_start = time.time()
        await bus.publish(metrics_topic, "pipeline", metrics.snapshot())
