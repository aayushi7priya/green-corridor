"""Publishes realistic ambulance + background-car GPS to Condense's Kafka,
replacing the generic Data Simulator connector (whose Telematics output
teleports to random points worldwide -- useless for distance-based alerting).

Reuses the same route geometry as the local simulator (core/route_data.py)
so positions are real road-following points along our Bengaluru corridor,
and both the ambulance and cars actually move along the same streets.

This is intentionally a separate, synchronous script rather than a reuse of
sim/simulator.py's asyncio Bus-based Simulator -- that class is wired to
publish into our in-process Bus for the local dashboard, not to an external
Kafka broker, and bolting both outputs onto one class was more coupling than
this needed.

Run with: python -m green_corridor.kafka_producer
Required env vars: KAFKA_BOOTSTRAP_SERVERS, KAFKA_USERNAME, KAFKA_PASSWORD,
AMBULANCE_TOPIC, CARS_TOPIC.
Optional: N_CARS (default 15), TICK_S (default 1.0).

Message schema (consumed by condense_bridge.py):
    {"vehicle_id": str, "lat": float, "lng": float, "speed_mps": float,
     "timestamp": float}
"""
from __future__ import annotations

import json
import os
import random
import time

from kafka import KafkaProducer

from .core.route_data import MAIN_ROUTE, OPPOSITE_ROUTE

AMBULANCE_SPEED_MPS = 50 / 3.6
CAR_SPEED_RANGE_MPS = (6.0, 12.0)


def _env(name: str, default: str | None = None) -> str:
    value = os.environ.get(name, default)
    if value is None:
        raise RuntimeError(f"Missing required env var: {name}")
    return value


def _make_cars(n: int) -> list[dict]:
    rng = random.Random(7)
    cars = []
    for i in range(n):
        direction = "main" if i % 2 == 0 else "opposite"
        route = MAIN_ROUTE if direction == "main" else OPPOSITE_ROUTE
        cars.append(
            {
                "vehicle_id": f"car-{i:03d}",
                "route": route,
                "direction": direction,
                "route_pos_m": rng.uniform(0, route.length_m),
                "speed_mps": rng.uniform(*CAR_SPEED_RANGE_MPS),
            }
        )
    return cars


def main() -> None:
    bootstrap = _env("KAFKA_BOOTSTRAP_SERVERS")
    username = _env("KAFKA_USERNAME")
    password = _env("KAFKA_PASSWORD")
    ambulance_topic = _env("AMBULANCE_TOPIC")
    cars_topic = _env("CARS_TOPIC")
    n_cars = int(os.environ.get("N_CARS", "15"))
    tick_s = float(os.environ.get("TICK_S", "1.0"))

    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        security_protocol="SASL_PLAINTEXT",
        sasl_mechanism="SCRAM-SHA-512",
        sasl_plain_username=username,
        sasl_plain_password=password,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    ambulance_route_pos_m = 0.0
    cars = _make_cars(n_cars)

    print(
        f"[kafka_producer] starting -- ambulance_topic={ambulance_topic} "
        f"cars_topic={cars_topic} n_cars={n_cars} tick_s={tick_s}"
    )

    while True:
        ambulance_route_pos_m = (ambulance_route_pos_m + AMBULANCE_SPEED_MPS * tick_s) % MAIN_ROUTE.length_m
        lat, lng = MAIN_ROUTE.point_at(ambulance_route_pos_m)
        producer.send(
            ambulance_topic,
            {
                "vehicle_id": "ambulance-1",
                "lat": lat,
                "lng": lng,
                "speed_mps": AMBULANCE_SPEED_MPS,
                "timestamp": time.time(),
            },
        )

        for car in cars:
            car["route_pos_m"] = (car["route_pos_m"] + car["speed_mps"] * tick_s) % car["route"].length_m
            car_lat, car_lng = car["route"].point_at(car["route_pos_m"])
            producer.send(
                cars_topic,
                {
                    "vehicle_id": car["vehicle_id"],
                    "lat": car_lat,
                    "lng": car_lng,
                    "direction": car["direction"],
                    "speed_mps": car["speed_mps"],
                    "timestamp": time.time(),
                },
            )

        producer.flush()
        time.sleep(tick_s)


if __name__ == "__main__":
    main()
