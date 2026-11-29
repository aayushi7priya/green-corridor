"""S4: which cars get a warning (doc 7.4)."""
from __future__ import annotations

import time

from core.bus import Bus
from core.geo import haversine_m, heading_diff
from core.route_data import AMBULANCE_ROUTE_SEGMENTS, MAIN_ROUTE

PREFILTER_RADIUS_M = 600.0
HEADING_TOLERANCE_DEG = 45.0
ALERT_DISTANCE_M = 400.0
ALERT_ETA_S = 25.0
CLEAR_TRIGGER_M = -20.0

NONE, ALERTED, CLEARED = "NONE", "ALERTED", "CLEARED"


class AlertPairState:
    def __init__(self) -> None:
        self.state = NONE


def decide_alert(
    pair: AlertPairState,
    car_lat: float,
    car_lng: float,
    car_heading: float,
    car_segment_id: str,
    amb_progress: dict,
    now: float,
) -> dict | None:
    amb_route_pos = amb_progress["route_pos_m"]
    amb_speed = amb_progress["smoothed_speed_mps"]

    if pair.state == CLEARED:
        return None

    amb_proj_lat, amb_proj_lng = None, None  # not needed: we use route positions directly

    # Step 1: cheap prefilter needs an approximate ambulance lat/lng, which
    # we don't carry in amb.progress; use route_pos distance as the filter
    # instead (equivalent for a corridor-shaped route) plus a generous cap.
    car_proj = MAIN_ROUTE.project(car_lat, car_lng)
    # Normalized into (-length/2, length/2] so a wrap-around lap (the
    # ambulance loops back to the route's start while a car is still near
    # its end -- true of a continuously-looping Kafka-fed deployment, never
    # true of this local simulator, whose ambulance stops instead of
    # looping, making this a no-op there) doesn't look like "the car is
    # impossibly far ahead/behind" and get stuck instead of clearing.
    route_length_m = MAIN_ROUTE.length_m
    d = car_proj.route_pos_m - amb_route_pos
    d = (d + route_length_m / 2) % route_length_m - route_length_m / 2
    straight_ish = abs(d)
    if straight_ish > PREFILTER_RADIUS_M * 3:
        # Safety valve: a car can only reach CLEARED by first falling behind
        # the ambulance (step 4's d <= 0 branch). If the ambulance stops
        # advancing (reaches its destination and parks, or gets reset) while
        # a car is still ALERTED and ahead of it, that car would otherwise
        # stay stuck yellow forever, however far away it later drifts -- so
        # once the gap is unmistakably too large for the two to still be
        # interacting, force-clear it rather than leave it hanging.
        if pair.state == ALERTED:
            pair.state = CLEARED
            return {"state": CLEARED, "distance_m": None, "eta_s": None, "message_type": "out_of_range"}
        return None

    # Step 2: on the ambulance's remaining route?
    if car_segment_id not in AMBULANCE_ROUTE_SEGMENTS:
        return None

    # Step 3: same direction?
    route_heading = MAIN_ROUTE.route_heading_at(car_proj.route_pos_m)
    if heading_diff(car_heading, route_heading) > HEADING_TOLERANCE_DEG:
        return None

    # Step 4: ahead of the ambulance, within range? (d computed, wrap-
    # normalized, above)
    if d <= 0:
        if pair.state == ALERTED and d < CLEAR_TRIGGER_M:
            pair.state = CLEARED
            return {"state": CLEARED, "distance_m": round(d, 1), "eta_s": None, "message_type": "ambulance_passed"}
        return None

    if amb_speed <= 0:
        return None
    eta_to_car = d / amb_speed

    if not (0 < d <= ALERT_DISTANCE_M and eta_to_car <= ALERT_ETA_S):
        return None

    # Step 5: a car only ever gets told once per approach -- repeating the
    # same "move aside" warning every few seconds while it's already moved
    # aside is just noise for the driver, and it was also what inflated the
    # alerts_total metric (one message per resend, not one per car).
    if pair.state == ALERTED:
        return None

    pair.state = ALERTED
    return {
        "state": ALERTED,
        "distance_m": round(d, 1),
        "eta_s": round(eta_to_car, 2),
        "message_type": "ambulance_approaching_from_behind_move_left",
    }


async def run_s4(bus: Bus, veh_clean_topic: str, progress_topic: str, alerts_topic: str) -> None:
    pairs: dict[str, AlertPairState] = {}
    latest_progress: dict | None = None

    async def watch_progress():
        nonlocal latest_progress
        async for msg in bus.consume(progress_topic):
            latest_progress = msg.value

    import asyncio

    asyncio.create_task(watch_progress())

    async for msg in bus.consume(veh_clean_topic):
        if latest_progress is None or not latest_progress.get("on_route", True):
            continue
        # The baseline leg of a comparison run represents "no corridor
        # system at all" -- it shouldn't warn cars to move aside any more
        # than it should get green-light preemption (see the same gate in
        # Simulator._listen_commands). Without this, baseline cars still
        # showed the yellow "alerted" marker even though nothing in the
        # baseline world is actually telling them to move.
        if not latest_progress.get("corridor_on", True):
            continue
        vid = msg.key
        pair = pairs.setdefault(vid, AlertPairState())
        result = decide_alert(
            pair,
            msg.value["lat"],
            msg.value["lng"],
            msg.value["heading_deg"],
            msg.value["segment_id"],
            latest_progress,
            time.time(),
        )
        if result:
            await bus.publish(
                alerts_topic,
                vid,
                {
                    "alert_id": f"{vid}-{int(time.time() * 1000)}",
                    "ambulance_id": latest_progress["ambulance_id"],
                    "vehicle_id": vid,
                    "segment_id": msg.value["segment_id"],
                    "src_ts": int(time.time() * 1000),
                    **result,
                },
            )
