"""Condense/Kafka bridge -- runs as a Custom Transform Application on Condense.

Unlike the local simulator (sim/simulator.py), this does not assume vehicles
sit on our fixed Bengaluru route polyline: Condense's Data Simulator emits
generic fake telematics coordinates, not points along a real road. So this
bridge uses straight-line distance (core.geo.haversine_m) between the
ambulance's latest known position and each car, instead of our route-based
segment logic. It's a deliberately simpler decision rule than S3/S4 in
stages/, chosen because the input data doesn't support the richer one here.

Flow: consume AMBULANCE_TOPIC (latest position wins) and CARS_TOPIC (one
message per car per tick) from Kafka, decide which cars are close enough to
the ambulance to warn, and produce an alert message per hit to OUTPUT_TOPIC.
Also periodically produces a small metrics message so judges can see live
throughput in the Condense Messaging tab.

Run with: python -m green_corridor.condense_bridge
Required env vars: KAFKA_BOOTSTRAP_SERVERS, KAFKA_USERNAME, KAFKA_PASSWORD,
AMBULANCE_TOPIC, CARS_TOPIC, OUTPUT_TOPIC.
Optional: ALERT_RADIUS_M (default 400), METRICS_INTERVAL_S (default 10).
"""
from __future__ import annotations

import json
import os
import time

from kafka import KafkaConsumer, KafkaProducer

from .core.geo import haversine_m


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
    alert_radius_m = float(os.environ.get("ALERT_RADIUS_M", "400"))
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
        group_id=f"{username}_condense_bridge",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="latest",
        **common_kwargs,
    )
    producer = KafkaProducer(
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        **common_kwargs,
    )

    ambulances: dict[str, tuple[float, float]] = {}
    alerted_recently: dict[str, float] = {}  # vehicle_id -> last alert ts, debounce
    ALERT_DEBOUNCE_S = 5.0

    processed = 0
    alerts_sent = 0
    last_metrics_at = time.monotonic()

    print(
        f"[condense_bridge] starting -- ambulance_topic={ambulance_topic} "
        f"cars_topic={cars_topic} output_topic={output_topic} "
        f"alert_radius_m={alert_radius_m}"
    )

    for message in consumer:
        now = time.monotonic()
        payload = message.value if isinstance(message.value, dict) else {}
        latlng = _extract_latlng(payload)
        device_id = _extract_device_id(payload)
        processed += 1

        if message.topic == ambulance_topic:
            if latlng is not None:
                ambulances[device_id] = latlng
        elif message.topic == cars_topic and latlng is not None:
            car_lat, car_lng = latlng
            for amb_id, (amb_lat, amb_lng) in ambulances.items():
                distance_m = haversine_m(amb_lat, amb_lng, car_lat, car_lng)
                if distance_m > alert_radius_m:
                    continue
                last_alert = alerted_recently.get(device_id, 0.0)
                if now - last_alert < ALERT_DEBOUNCE_S:
                    continue
                alerted_recently[device_id] = now
                alerts_sent += 1
                producer.send(
                    output_topic,
                    {
                        "type": "vehicle_alert",
                        "vehicle_id": device_id,
                        "ambulance_id": amb_id,
                        "distance_m": round(distance_m, 1),
                        "ts": time.time(),
                    },
                )

        if now - last_metrics_at >= metrics_interval_s:
            producer.send(
                output_topic,
                {
                    "type": "metrics",
                    "messages_processed": processed,
                    "alerts_sent": alerts_sent,
                    "known_ambulances": len(ambulances),
                    "ts": time.time(),
                },
            )
            producer.flush()
            last_metrics_at = now


if __name__ == "__main__":
    main()
