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

Live route changes: unlike the local simulator (which can only pick up a
new route via ROUTE_CONFIG_PATH + a full process restart, since everything
downstream of core.route_data computes its geometry once at import time),
this process stays up and can switch which real road route it's driving
along without restarting. If ROUTE_CONTROL_TOPIC is set, a background
thread consumes it: a {"source": {lat,lng}, "destination": {lat,lng}}
message fetches that route from OSRM (the same one-time-lookup
core.route_data.fetch_osrm_route uses) and atomically swaps the ambulance
and every car onto it, restarting the ambulance from position 0. This is
what makes the dashboard's "Set route" picker actually steer the real
Condense-hosted ambulance, not just the local demo's rendering -- see
gateway/app.py's /api/route handler, which publishes to this same topic
when the dashboard is running in Kafka-fed (INPUT_SOURCE=kafka) mode.

Run with: python -m green_corridor.kafka_producer
Required env vars: KAFKA_BOOTSTRAP_SERVERS, KAFKA_USERNAME, KAFKA_PASSWORD,
AMBULANCE_TOPIC, CARS_TOPIC.
Optional: N_CARS (default 15), TICK_S (default 1.0), ROUTE_CONTROL_TOPIC
(enables live route changes if set; omitted entirely if not, so existing
deployments without this env var keep working unchanged).

Message schema (consumed by condense_bridge.py):
    {"vehicle_id": str, "lat": float, "lng": float, "speed_mps": float,
     "timestamp": float}
"""
from __future__ import annotations

import json
import os
import random
import threading
import time
import uuid

from kafka import KafkaConsumer, KafkaProducer

from core.geo import Route
from core.route_data import MAIN_ROUTE, OPPOSITE_ROUTE, fetch_osrm_route

AMBULANCE_SPEED_MPS = 50 / 3.6
CAR_SPEED_RANGE_MPS = (6.0, 12.0)
# A set_car_count control message could in principle ask for any number --
# clamp it the same way sim/simulator.py's own stress mode is capped, so a
# stray or malicious request can't make this publish an unbounded fleet.
MAX_CARS = 100


def _env(name: str, default: str | None = None) -> str:
    value = os.environ.get(name, default)
    if value is None:
        raise RuntimeError(f"Missing required env var: {name}")
    return value


def _make_cars(n: int, main_route: Route, opposite_route: Route) -> list[dict]:
    rng = random.Random(7)
    cars = []
    for i in range(n):
        direction = "main" if i % 2 == 0 else "opposite"
        route = main_route if direction == "main" else opposite_route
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


class _RouteState:
    """Everything that changes when the route changes, behind one lock so
    the control-topic thread can swap it out while the main loop is mid-tick
    without either side seeing a half-updated mix of old/new route data."""

    def __init__(self, main_route: Route, opposite_route: Route, n_cars: int) -> None:
        self._lock = threading.Lock()
        self.main_route = main_route
        self.opposite_route = opposite_route
        self.ambulance_route_pos_m = 0.0
        self.cars = _make_cars(n_cars, main_route, opposite_route)
        self._n_cars = n_cars

    def set_route(self, main_route: Route, opposite_route: Route) -> None:
        with self._lock:
            self.main_route = main_route
            self.opposite_route = opposite_route
            self.ambulance_route_pos_m = 0.0
            self.cars = _make_cars(self._n_cars, main_route, opposite_route)

    def snapshot(self) -> tuple[Route, Route]:
        with self._lock:
            return self.main_route, self.opposite_route

    def tick_ambulance(self, step_m: float) -> tuple[Route, float]:
        with self._lock:
            self.ambulance_route_pos_m = (self.ambulance_route_pos_m + step_m) % self.main_route.length_m
            return self.main_route, self.ambulance_route_pos_m

    def tick_cars(self, step_fn) -> list[dict]:
        """step_fn(car) mutates car['route_pos_m'] in place; returns a
        shallow copy of the car list so the caller can safely iterate it
        after releasing the lock (a route change mid-iteration would
        otherwise swap self.cars out from under a for-loop elsewhere)."""
        with self._lock:
            for car in self.cars:
                step_fn(car)
            return list(self.cars)

    def set_car_count(self, n: int) -> None:
        n = max(0, min(n, MAX_CARS))
        with self._lock:
            self._n_cars = n
            self.cars = _make_cars(n, self.main_route, self.opposite_route)


def _run_route_control(state: _RouteState, control_topic: str, bootstrap: str, username: str, password: str) -> None:
    """Despite the name, this is a general remote-control channel, not just
    for routes -- see the "cmd" dispatch below. Kept as one topic/thread
    rather than one per control, mirroring how this is really just a stand-
    in for the local dashboard's control buttons, which also all go through
    one /api/control/{action} endpoint."""
    consumer = KafkaConsumer(
        control_topic,
        # Only ever care about the latest command, and never want to
        # replay old ones on a restart -- "latest" plus a throwaway unique
        # group_id (see condense_bridge.py's group_id comment for why).
        group_id=f"{username}_kafka_producer_route_control_{uuid.uuid4().hex[:8]}",
        bootstrap_servers=bootstrap,
        security_protocol="SASL_PLAINTEXT",
        sasl_mechanism="SCRAM-SHA-512",
        sasl_plain_username=username,
        sasl_plain_password=password,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="latest",
    )
    print(f"[kafka_producer] route control: listening on {control_topic}")
    for message in consumer:
        payload = message.value if isinstance(message.value, dict) else {}
        cmd = payload.get("cmd")
        if cmd is None and "source" in payload and "destination" in payload:
            cmd = "set_route"  # the original message shape, before "cmd" existed

        if cmd == "set_car_count":
            try:
                n = int(payload["n"])
            except (KeyError, TypeError, ValueError) as exc:
                print(f"[kafka_producer] route control: ignoring bad set_car_count message ({exc})")
                continue
            state.set_car_count(n)
            print(f"[kafka_producer] route control: car count set to {n}")
            continue

        if cmd != "set_route":
            print(f"[kafka_producer] route control: ignoring unknown cmd {cmd!r}")
            continue

        try:
            src, dst = payload["source"], payload["destination"]
            points = fetch_osrm_route(src["lat"], src["lng"], dst["lat"], dst["lng"])
        except (KeyError, ValueError, OSError) as exc:
            print(f"[kafka_producer] route control: ignoring bad set_route message ({exc})")
            continue
        new_main = Route(points)
        new_opposite = Route(list(reversed(points)))
        state.set_route(new_main, new_opposite)
        print(
            f"[kafka_producer] route control: switched to a new "
            f"{round(new_main.length_m)}m route, ambulance restarting from the start"
        )


def main() -> None:
    bootstrap = _env("KAFKA_BOOTSTRAP_SERVERS")
    username = _env("KAFKA_USERNAME")
    password = _env("KAFKA_PASSWORD")
    ambulance_topic = _env("AMBULANCE_TOPIC")
    cars_topic = _env("CARS_TOPIC")
    n_cars = max(0, min(int(os.environ.get("N_CARS", "15")), MAX_CARS))
    tick_s = float(os.environ.get("TICK_S", "1.0"))
    control_topic = os.environ.get("ROUTE_CONTROL_TOPIC")

    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        security_protocol="SASL_PLAINTEXT",
        sasl_mechanism="SCRAM-SHA-512",
        sasl_plain_username=username,
        sasl_plain_password=password,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    state = _RouteState(MAIN_ROUTE, OPPOSITE_ROUTE, n_cars)

    if control_topic:
        threading.Thread(
            target=_run_route_control,
            args=(state, control_topic, bootstrap, username, password),
            daemon=True,
        ).start()

    print(
        f"[kafka_producer] starting -- ambulance_topic={ambulance_topic} "
        f"cars_topic={cars_topic} n_cars={n_cars} tick_s={tick_s} "
        f"route_control={'on (' + control_topic + ')' if control_topic else 'off'}"
    )

    while True:
        main_route, ambulance_route_pos_m = state.tick_ambulance(AMBULANCE_SPEED_MPS * tick_s)
        lat, lng = main_route.point_at(ambulance_route_pos_m)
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

        def _advance(car: dict) -> None:
            car["route_pos_m"] = (car["route_pos_m"] + car["speed_mps"] * tick_s) % car["route"].length_m

        for car in state.tick_cars(_advance):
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
