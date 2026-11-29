"""S2: ambulance route progress and ETA (doc 7.3)."""
from __future__ import annotations

import time

from core.bus import Bus
from core.route_data import MAIN_ROUTE, SIGNALS_REGISTRY

EMA_ALPHA = 0.4
OFF_ROUTE_THRESHOLD_M = 40.0
OFF_ROUTE_CONSECUTIVE = 3
MIN_SPEED_FOR_ETA_MPS = 2.0


class AmbulanceProgressState:
    def __init__(self) -> None:
        self.smoothed_speed_mps = 0.0
        self.off_route_streak = 0
        self.on_route = True


def compute_progress(state: AmbulanceProgressState, msg: dict) -> dict:
    proj = MAIN_ROUTE.project(msg["lat"], msg["lng"])
    route_pos_m = proj.route_pos_m

    if state.smoothed_speed_mps == 0.0:
        state.smoothed_speed_mps = msg["speed_mps"]
    else:
        state.smoothed_speed_mps = (
            EMA_ALPHA * msg["speed_mps"] + (1 - EMA_ALPHA) * state.smoothed_speed_mps
        )

    if proj.distance_off_route_m > OFF_ROUTE_THRESHOLD_M:
        state.off_route_streak += 1
    else:
        state.off_route_streak = 0
    state.on_route = state.off_route_streak < OFF_ROUTE_CONSECUTIVE

    eta_known = state.smoothed_speed_mps >= MIN_SPEED_FOR_ETA_MPS
    upcoming = []
    for sid, cfg in SIGNALS_REGISTRY.items():
        dist = cfg["route_pos_m"] - route_pos_m
        if dist < -20:
            continue  # already well behind
        eta_s = (dist / state.smoothed_speed_mps) if (eta_known and dist > 0) else None
        upcoming.append(
            {
                "signal_id": sid,
                "distance_m": round(dist, 1),
                "eta_s": round(eta_s, 2) if eta_s is not None else None,
            }
        )
    upcoming.sort(key=lambda u: u["distance_m"])

    return {
        "ambulance_id": "amb-1",
        "route_pos_m": round(route_pos_m, 2),
        "smoothed_speed_mps": round(state.smoothed_speed_mps, 2),
        "on_route": state.on_route,
        "corridor_on": msg.get("corridor_on", True),
        "eta_known": eta_known,
        "upcoming_signals": upcoming,
        "amb_src_ts": msg["src_ts"],
        "src_ts": int(time.time() * 1000),
    }


async def run_s2(bus: Bus, clean_topic: str, progress_topic: str) -> None:
    state = AmbulanceProgressState()
    async for msg in bus.consume(clean_topic):
        progress = compute_progress(state, msg.value)
        await bus.publish(progress_topic, "amb-1", progress)
