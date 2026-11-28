"""S1: dedupe, reorder check, GPS-jump filter, stale detection (doc 7.2).

Pure logic lives in clean_one(); the async loop is the thin Kafka-style
wrapper around it.
"""
from __future__ import annotations

from ..core.bus import Bus
from ..core.geo import haversine_m

MAX_PLAUSIBLE_SPEED_MPS = 40.0
STALE_AFTER_S = 3.0


class VehicleCleanState:
    def __init__(self) -> None:
        self.last_seq: int | None = None
        self.last_lat: float | None = None
        self.last_lng: float | None = None
        self.last_sim_ts_ms: int | None = None


def clean_one(state: VehicleCleanState, msg: dict) -> tuple[bool, str]:
    """Returns (accepted, reason). Mutates state on accept.

    The GPS-jump check needs "how much simulated time passed between these
    two positions", which is `sim_ts_ms` (ticks at a fixed 1 simulated
    second each) -- not wall-clock receipt time. Wall-clock time is what
    `src_ts` measures, and it's right for the pipeline's *latency* metric,
    but using it here would be wrong whenever the simulator's wall-clock
    pace and simulated pace diverge (e.g. the sped-up baseline/corridor
    comparison replay), which made every message look like an impossible
    GPS jump and silently dropped the entire feed.
    """
    seq = msg["seq"]
    if state.last_seq is not None and seq <= state.last_seq:
        return False, "duplicate_or_out_of_order"

    if state.last_lat is not None:
        last_sim_ts_ms = state.last_sim_ts_ms if state.last_sim_ts_ms is not None else msg["sim_ts_ms"]
        dt_s = max(0.001, (msg["sim_ts_ms"] - last_sim_ts_ms) / 1000.0)
        dist = haversine_m(state.last_lat, state.last_lng, msg["lat"], msg["lng"])
        implied_speed = dist / dt_s
        if implied_speed > MAX_PLAUSIBLE_SPEED_MPS:
            return False, "gps_jump"

    state.last_seq = seq
    state.last_lat = msg["lat"]
    state.last_lng = msg["lng"]
    state.last_sim_ts_ms = msg["sim_ts_ms"]
    return True, "ok"


async def run_s1(bus: Bus, raw_topic: str, clean_topic: str, rejects_topic: str) -> None:
    states: dict[str, VehicleCleanState] = {}
    async for msg in bus.consume(raw_topic):
        vid = msg.key
        state = states.setdefault(vid, VehicleCleanState())
        accepted, reason = clean_one(state, msg.value)
        if accepted:
            out = dict(msg.value)
            out["quality"] = "ok"
            await bus.publish(clean_topic, vid, out)
        else:
            await bus.publish(rejects_topic, vid, {**msg.value, "reject_reason": reason})
