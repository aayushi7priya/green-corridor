"""Condense/Kafka bridge -- runs as a Custom Transform Application on Condense.

kafka_producer.py publishes cars/ambulance that actually sit on our real
Bengaluru route polyline (unlike Condense's generic Data Simulator, which
teleports to random points worldwide), so the vehicle-alert decision here
reuses stages/s4_vehicle.py's real decide_alert() directly rather than a
separate reimplementation -- this used to not be possible (see below), and
having two independently-maintained copies of the same decision logic was
exactly how a correctness fix landed in one and not the other for a while.

Runs via docker-entrypoint.sh with green_corridor/ as the process's own
working directory (cwd), the same convention main.py already uses (`cd
green_corridor && python -m main`) -- not `python -m green_corridor.condense_bridge`
from its parent, where green_corridor is a package and plain `core`/`stages`
aren't importable names. That mismatch is why this file used to reimplement
its own trimmed copies of stages/s3_signal.py and stages/s4_vehicle.py's
decision logic instead of importing them.

One real physics difference stages/s4_vehicle.py didn't originally account
for: kafka_producer.py loops the ambulance and every car around the route
forever (so the Condense demo keeps running unattended), while the local
simulator's ambulance stops at the end instead. decide_alert() now handles
that wrap-around case too (see its own comments), so reusing it here is
correct in both contexts.

Flow: consume AMBULANCE_TOPIC (latest position wins) and CARS_TOPIC (one
message per car per tick) from Kafka. Per ambulance update: (1) decide which
cars are close enough to warn (vehicle_alert), and (2) tick each of the 12
signals' simulated phase clocks and decide HOLD_GREEN/EXTEND_GREEN/
REQUEST_GREEN/CANNOT_CLEAR/RELEASE for each one ahead of the ambulance
(signal_command), applying the command to that signal's own SignalController
so its state actually changes. Also periodically produces a metrics message.
(The signal-preemption half still reimplements a trimmed version of
stages/s3_signal.py rather than importing it -- that one needs a bit more
restructuring to reuse cleanly, left for a follow-up.)

Run with: python -m condense_bridge (from inside green_corridor/)
Required env vars: KAFKA_BOOTSTRAP_SERVERS, KAFKA_USERNAME, KAFKA_PASSWORD,
AMBULANCE_TOPIC, CARS_TOPIC, OUTPUT_TOPIC.
Optional: METRICS_INTERVAL_S (default 10).
"""
from __future__ import annotations

import json
import os
import time
import uuid

from kafka import KafkaConsumer, KafkaProducer

from core.geo import haversine_m
from core.route_data import MAIN_ROUTE, MAIN_ZONING, SIGNALS_REGISTRY
from sim.signal_controller import SignalController
from stages.s4_vehicle import AlertPairState, decide_alert

# At the ambulance's ~50 km/h nominal speed, 200m was only ~14s of lead
# time -- barely enough for yellow+all-red clearance (5s) alone, with no
# margin if the signal had just started a long phase. 400m gives ~29s,
# comfortably inside LOOKAHEAD_WINDOW_S.
PREEMPTION_DISTANCE_M = 400.0
LOOKAHEAD_WINDOW_S = 25.0
GREEN_NEEDED_AFTER_S = 4.0
CLEARANCE_S = 5.0
GREEN_NEEDED_BEFORE_S = 2.0
NOMINAL_APPROACH_SPEED_MPS = 50 / 3.6


def _decide_signal_action(
    dist_m: float,
    eta_s: float | None,
    approach_state: str,
    green_remaining_s: float,
    time_to_main_green_s: float,
) -> str | None:
    """Trimmed port of stages/s3_signal.py's decide_one_signal core branch --
    see that module for the fuller version (with command envelopes/TTL) used
    by the local simulator's pipeline."""
    if dist_m < 0:
        return "RELEASE"

    preemption_due = 0 <= dist_m <= PREEMPTION_DISTANCE_M
    if eta_s is None:
        if not preemption_due:
            return None
        eta_s = dist_m / NOMINAL_APPROACH_SPEED_MPS
    elif eta_s > LOOKAHEAD_WINDOW_S and not preemption_due:
        return None

    need_green_until = eta_s + GREEN_NEEDED_AFTER_S
    if approach_state == "GREEN":
        if preemption_due or green_remaining_s >= need_green_until:
            return "HOLD_GREEN"
        return "EXTEND_GREEN"
    if approach_state == "UNKNOWN" or preemption_due:
        return "REQUEST_GREEN"
    switch_possible = (eta_s - GREEN_NEEDED_BEFORE_S) >= (time_to_main_green_s - CLEARANCE_S)
    return "REQUEST_GREEN" if switch_possible else "CANNOT_CLEAR"


def _env(name: str, default: str | None = None) -> str:
    value = os.environ.get(name, default)
    if value is None:
        raise RuntimeError(f"Missing required env var: {name}")
    return value


def _extract_latlng(payload: dict) -> tuple[float, float] | None:
    """Primary shape is our own kafka_producer.py's {"lat", "lng"} (real
    road-following positions). Condense's built-in Telematics Data Simulator
    nests coordinates under "location": {"lat", "lon"} instead, and its docs'
    own example used flat "latitude"/"longitude" -- all three are tried, but
    only our own producer's output is geographically meaningful; the generic
    simulator's coordinates teleport randomly worldwide and were dropped in
    favor of kafka_producer.py for exactly that reason."""
    location = payload.get("location")
    if isinstance(location, dict):
        lat = location.get("lat", location.get("latitude"))
        lng = location.get("lon", location.get("lng", location.get("longitude")))
    else:
        lat = payload.get("lat", payload.get("latitude"))
        lng = payload.get("lng", payload.get("lon", payload.get("longitude")))
    if lat is None or lng is None:
        return None
    return float(lat), float(lng)


def _extract_device_id(payload: dict) -> str:
    return str(
        payload.get("vehicle_id")
        or payload.get("vehicleId")
        or payload.get("deviceId")
        or payload.get("device_id")
        or payload.get("id")
        or "unknown"
    )


def main() -> None:
    bootstrap = _env("KAFKA_BOOTSTRAP_SERVERS")
    username = _env("KAFKA_USERNAME")
    password = _env("KAFKA_PASSWORD")
    ambulance_topic = _env("AMBULANCE_TOPIC")
    cars_topic = _env("CARS_TOPIC")
    output_topic = _env("OUTPUT_TOPIC")
    metrics_interval_s = float(os.environ.get("METRICS_INTERVAL_S", "10"))

    common_kwargs = dict(
        bootstrap_servers=bootstrap,
        security_protocol="SASL_PLAINTEXT",
        sasl_mechanism="SCRAM-SHA-512",
        sasl_plain_username=username,
        sasl_plain_password=password,
    )

    consumer = KafkaConsumer(
        ambulance_topic,
        cars_topic,
        # Unique per process start (not a fixed name) so two running copies
        # -- an old deployment still shutting down, a local debug run, a
        # redeploy -- never land in the same consumer group and silently
        # split partitions between them. We always want the latest data
        # anyway (auto_offset_reset="latest"), so there's no resume state
        # worth sharing across restarts that this would give up.
        group_id=f"{username}_condense_bridge_{uuid.uuid4().hex[:8]}",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="latest",
        **common_kwargs,
    )
    producer = KafkaProducer(
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        **common_kwargs,
    )

    ambulances: dict[str, tuple[float, float]] = {}
    ambulance_route_pos: dict[str, float] = {}  # ambulance_id -> route_pos_m
    ambulance_speed: dict[str, float] = {}  # ambulance_id -> speed_mps
    alert_pairs: dict[str, AlertPairState] = {}  # vehicle_id -> decide_alert's own state

    signal_controllers = {
        sid: SignalController(sid, cfg, seed=hash(sid) % (2**31))
        for sid, cfg in SIGNALS_REGISTRY.items()
    }
    signal_active_action: dict[str, str] = {}
    signal_passed: set[str] = set()
    commands_sent = 0
    last_tick_wall = time.monotonic()

    processed = 0
    alerts_sent = 0
    last_metrics_at = time.monotonic()
    SIGNAL_STATE_INTERVAL_S = 2.0
    last_signal_state_at = time.monotonic()

    print(
        f"[condense_bridge] starting -- ambulance_topic={ambulance_topic} "
        f"cars_topic={cars_topic} output_topic={output_topic} "
        f"signals={len(signal_controllers)}"
    )

    for message in consumer:
        now = time.monotonic()
        dt_s = now - last_tick_wall
        last_tick_wall = now
        for controller in signal_controllers.values():
            controller.tick(dt_s)

        payload = message.value if isinstance(message.value, dict) else {}
        latlng = _extract_latlng(payload)
        device_id = _extract_device_id(payload)
        processed += 1

        if message.topic == ambulance_topic:
            if latlng is not None:
                ambulances[device_id] = latlng
                amb_lat, amb_lng = latlng
                amb_route_pos_m = MAIN_ROUTE.project(amb_lat, amb_lng).route_pos_m
                ambulance_route_pos[device_id] = amb_route_pos_m
                amb_speed_mps = float(payload.get("speed_mps") or 0.0)
                ambulance_speed[device_id] = amb_speed_mps
                for sid, cfg in SIGNALS_REGISTRY.items():
                    dist_m = cfg["route_pos_m"] - amb_route_pos_m
                    eta_s = dist_m / amb_speed_mps if amb_speed_mps > 1.0 and dist_m >= 0 else None
                    controller = signal_controllers[sid]
                    action = _decide_signal_action(
                        dist_m,
                        eta_s,
                        controller.main_approach_state,
                        controller.green_remaining_s,
                        controller.time_to_main_green_s,
                    )
                    if action is None:
                        continue
                    cleared: bool | None = None
                    if action == "RELEASE":
                        if sid not in signal_active_action or sid in signal_passed:
                            continue
                        signal_passed.add(sid)
                        prior_action = signal_active_action.pop(sid)
                        # Counted once per signal release, not once per
                        # HOLD_GREEN/EXTEND_GREEN keep-alive message sent on
                        # every ambulance tick it's green ahead of it -- see
                        # condense_frontend.py's note_signal_action.
                        cleared = prior_action != "CANNOT_CLEAR"
                    else:
                        signal_active_action[sid] = action
                        controller.apply_command(action, eta_s)
                    commands_sent += 1
                    amb_ts = payload.get("timestamp")
                    producer.send(
                        output_topic,
                        {
                            "type": "signal_command",
                            "signal_id": sid,
                            "action": action,
                            "cleared": cleared,
                            "ambulance_id": device_id,
                            "distance_m": round(dist_m, 1),
                            "eta_s": round(eta_s, 2) if eta_s is not None else None,
                            "latency_ms": round((time.time() - amb_ts) * 1000, 1) if amb_ts else None,
                            "ts": time.time(),
                        },
                    )
        elif message.topic == cars_topic and latlng is not None:
            # Cars on the opposite carriageway aren't in the ambulance's
            # path and don't need to move aside -- kafka_producer.py always
            # drives the ambulance forward along MAIN_ROUTE, so only "main"
            # direction cars are candidates for a warning.
            if payload.get("direction") == "opposite":
                continue
            if not ambulances:
                continue
            car_lat, car_lng = latlng

            # Same nearest-ambulance pick as before (relevant if this bridge
            # is ever fed more than one ambulance_id); decide_alert itself
            # only reasons about one ambulance's progress at a time.
            nearest_amb_id: str | None = None
            nearest_distance_m: float | None = None
            for amb_id, (amb_lat, amb_lng) in ambulances.items():
                distance_m = haversine_m(amb_lat, amb_lng, car_lat, car_lng)
                if nearest_distance_m is None or distance_m < nearest_distance_m:
                    nearest_distance_m = distance_m
                    nearest_amb_id = amb_id

            car_route_pos_m = MAIN_ROUTE.project(car_lat, car_lng).route_pos_m
            car_heading = MAIN_ROUTE.route_heading_at(car_route_pos_m)
            car_segment_id = MAIN_ZONING.zone_id(car_route_pos_m)
            car_ts = payload.get("timestamp")
            amb_progress = {
                "route_pos_m": ambulance_route_pos.get(nearest_amb_id, 0.0),
                "smoothed_speed_mps": ambulance_speed.get(nearest_amb_id, 0.0),
            }
            pair = alert_pairs.setdefault(device_id, AlertPairState())
            result = decide_alert(pair, car_lat, car_lng, car_heading, car_segment_id, amb_progress, now)
            if result is not None:
                if result["state"] == "ALERTED":
                    alerts_sent += 1
                producer.send(
                    output_topic,
                    {
                        "type": "vehicle_alert",
                        "state": result["state"],
                        "vehicle_id": device_id,
                        "ambulance_id": nearest_amb_id,
                        "distance_m": result.get("distance_m"),
                        "latency_ms": (
                            round((time.time() - car_ts) * 1000, 1)
                            if car_ts and result["state"] == "ALERTED"
                            else None
                        ),
                        "ts": time.time(),
                    },
                )

        if now - last_signal_state_at >= SIGNAL_STATE_INTERVAL_S:
            for sid, controller in signal_controllers.items():
                producer.send(
                    output_topic,
                    {
                        "type": "signal_state",
                        "signal_id": sid,
                        "phase": controller.phase,
                        "main_approach_state": controller.main_approach_state,
                        "green_remaining_s": round(controller.green_remaining_s, 2),
                        "time_to_main_green_s": round(controller.time_to_main_green_s, 2),
                        "held": sid in signal_active_action and signal_active_action[sid] == "HOLD_GREEN",
                        "ts": time.time(),
                    },
                )
            last_signal_state_at = now

        if now - last_metrics_at >= metrics_interval_s:
            producer.send(
                output_topic,
                {
                    "type": "metrics",
                    "messages_processed": processed,
                    "alerts_sent": alerts_sent,
                    "signal_commands_sent": commands_sent,
                    "known_ambulances": len(ambulances),
                    "ts": time.time(),
                },
            )
            producer.flush()
            last_metrics_at = now


if __name__ == "__main__":
    main()
