"""Feeds the local full pipeline (main.py: S1-S5, signal preemption,
comparison, route-picking, dashboard) from a REAL Kafka topic instead of
the in-process Simulator's own physics -- so the richer local demo can show
"this is genuinely consuming Kafka" rather than being its own closed loop.

Source: the same Condense-hosted kafka_producer.py Application you already
have running, publishing to AMBULANCE_TOPIC/CARS_TOPIC. This module does
*not* produce anything -- it only consumes those two topics and republishes
each position onto the local in-memory Bus's "amb.raw"/"veh.raw" topics, in
exactly the shape stages/s1_clean.py already expects, so every downstream
stage runs completely unmodified.

What's intentionally NOT ported from kafka_producer.py's bare {vehicle_id,
lat, lng, direction, speed_mps, timestamp} shape:
  - seq: kafka_producer.py doesn't send one (Kafka's own offset already
    gives ordering), but S1's dedupe logic needs a strictly-increasing
    per-vehicle counter, so this bridge keeps its own.
  - heading_deg, segment_id: not in the Kafka payload at all, since
    kafka_producer.py has no reason to compute them for its own simple
    distance-based alerting. Re-derived here the same way the Simulator
    would: project the point onto MAIN_ROUTE (or OPPOSITE_ROUTE for a car
    tagged direction="opposite") to get a route position, then read
    heading/segment off that.

Known limitations (this is a demo-feature bridge, not a production path):
  - Comparison runs (baseline vs corridor) need to deterministically control
    and rewind the ambulance's position, which an external live feed can't
    do -- don't run a comparison while this bridge is active.
  - "corridor_on" is always reported True to the pipeline (there's no
    baseline concept for a live external feed).
  - The vehicle "move aside" lateral nudge is a rendering offset applied to
    a locally-simulated car's own position; since these cars' positions
    come from Kafka verbatim, that visual nudge doesn't apply here -- the
    alert still fires and still shows as a yellow marker, it just doesn't
    animate sideways.

Run via: INPUT_SOURCE=kafka python -m main (see main.py).
Required env vars (same names as kafka_producer.py/condense_bridge.py):
KAFKA_BOOTSTRAP_SERVERS, KAFKA_USERNAME, KAFKA_PASSWORD, AMBULANCE_TOPIC,
CARS_TOPIC.
"""
from __future__ import annotations

import asyncio
import json
import os
import threading
import time
import uuid

from kafka import KafkaConsumer

from core.bus import Bus
from core.route_data import MAIN_ROUTE, MAIN_ZONING, OPPOSITE_ROUTE, OPPOSITE_ZONING


def _env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"Missing required env var: {name}")
    return value


def _extract_latlng(payload: dict) -> tuple[float, float] | None:
    lat = payload.get("lat", payload.get("latitude"))
    lng = payload.get("lng", payload.get("lon", payload.get("longitude")))
    if lat is None or lng is None:
        return None
    return float(lat), float(lng)


class _SeqCounter:
    def __init__(self) -> None:
        self._counts: dict[str, int] = {}

    def next(self, vehicle_id: str) -> int:
        n = self._counts.get(vehicle_id, 0) + 1
        self._counts[vehicle_id] = n
        return n


def _to_bus_message(vehicle_id: str, payload: dict, seq: int, route, zoning) -> dict | None:
    latlng = _extract_latlng(payload)
    if latlng is None:
        return None
    lat, lng = latlng
    proj = route.project(lat, lng)
    heading = route.route_heading_at(proj.route_pos_m)
    segment_id = zoning.zone_id(proj.route_pos_m)
    return {
        "seq": seq,
        "lat": lat,
        "lng": lng,
        "render_lat": lat,
        "render_lng": lng,
        "speed_mps": float(payload.get("speed_mps") or 0.0),
        "heading_deg": round(heading, 1),
        "segment_id": segment_id,
        # Always True: there is no "baseline" concept for a live external
        # feed (see module docstring) -- don't run a comparison while this
        # bridge is driving the pipeline.
        "corridor_on": True,
        "src_ts": int(time.time() * 1000),
        # S1's GPS-jump check needs *some* monotonic clock to compute
        # implied speed between two fixes; wall-clock ms is correct here
        # (unlike the Simulator's own sim_ts_ms, this feed is never sped up).
        "sim_ts_ms": int(time.time() * 1000),
    }


async def run_kafka_input_bridge(bus: Bus, simulator) -> None:
    """Consumes real ambulance/car GPS from Kafka and republishes it onto
    the local Bus's amb.raw/veh.raw topics. Runs forever; intended to be
    started as a background asyncio task alongside the rest of the pipeline.

    Checks simulator.flags.simulation_running on every message: "stop
    simulation" is meant to freeze the whole dashboard, and without this
    check it would freeze everything *except* the ambulance/cars, since
    those come from this independent feed rather than Simulator._tick().

    Also checks simulator.external_feed: a comparison run temporarily
    flips that to False so it can drive the ambulance/cars itself with
    local, resettable physics (see Simulator.run_comparison) -- without
    pausing here too, this would keep publishing real Kafka positions onto
    the same amb.raw/veh.raw topics at the same time, interleaving with
    and corrupting the comparison's own simulated run."""
    bootstrap = _env("KAFKA_BOOTSTRAP_SERVERS")
    username = _env("KAFKA_USERNAME")
    password = _env("KAFKA_PASSWORD")
    ambulance_topic = _env("AMBULANCE_TOPIC")
    cars_topic = _env("CARS_TOPIC")

    loop = asyncio.get_running_loop()
    amb_seq = _SeqCounter()
    car_seq = _SeqCounter()

    def consume_forever() -> None:
        consumer = KafkaConsumer(
            ambulance_topic,
            cars_topic,
            # Unique per process start, same reasoning as condense_bridge.py/
            # condense_frontend.py: never share a group with another
            # instance and silently split partitions between them.
            group_id=f"{username}_local_kafka_input_{uuid.uuid4().hex[:8]}",
            bootstrap_servers=bootstrap,
            security_protocol="SASL_PLAINTEXT",
            sasl_mechanism="SCRAM-SHA-512",
            sasl_plain_username=username,
            sasl_plain_password=password,
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
            auto_offset_reset="latest",
        )
        print(
            f"[kafka_input_bridge] consuming ambulance_topic={ambulance_topic} "
            f"cars_topic={cars_topic} -- feeding local pipeline's amb.raw/veh.raw"
        )
        for message in consumer:
            if not simulator.flags.simulation_running or not simulator.external_feed:
                continue
            payload = message.value if isinstance(message.value, dict) else {}
            vehicle_id = str(payload.get("vehicle_id", "unknown"))

            if message.topic == ambulance_topic:
                seq = amb_seq.next(vehicle_id)
                msg = _to_bus_message(vehicle_id, payload, seq, MAIN_ROUTE, MAIN_ZONING)
                if msg is not None:
                    msg["route_id"] = "main"
                    msg["on_route_actual"] = True
                    asyncio.run_coroutine_threadsafe(bus.publish("amb.raw", "amb-1", msg), loop)
            elif message.topic == cars_topic:
                route = OPPOSITE_ROUTE if payload.get("direction") == "opposite" else MAIN_ROUTE
                zoning = OPPOSITE_ZONING if payload.get("direction") == "opposite" else MAIN_ZONING
                seq = car_seq.next(vehicle_id)
                msg = _to_bus_message(vehicle_id, payload, seq, route, zoning)
                if msg is not None:
                    asyncio.run_coroutine_threadsafe(bus.publish("veh.raw", vehicle_id, msg), loop)

    threading.Thread(target=consume_forever, daemon=True).start()
    while True:
        await asyncio.sleep(3600)
