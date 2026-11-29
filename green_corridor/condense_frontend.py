"""Serves the same dashboard UI as gateway/app.py, but fed by REAL Kafka data
from the Condense-hosted pipeline instead of the local in-memory simulator.

gateway/app.py's dashboard shows our own process's Bus; this one shows
whatever condense_bridge.py and kafka_producer.py are actually publishing to
Condense's Kafka cluster right now -- the "does this really work on the real
platform" view, not a simulation of one.

The map/signals/route geometry served here is read directly from
core.route_data (the same static corridor kafka_producer.py drives its
ambulance/cars along), not from Kafka -- it's fixed geometry, not a stream.

Live data flows: a background thread runs a blocking KafkaConsumer (kept off
the asyncio event loop) subscribed to AMBULANCE_TOPIC, CARS_TOPIC and
OUTPUT_TOPIC, translates each message into the {topic, key, value} shape
frontend/index.html's WebSocket handler already expects (see FORWARD_TOPICS
in gateway/app.py for the local-simulator equivalents), and hands it to the
asyncio loop via run_coroutine_threadsafe for broadcast to connected clients.

Known limitation: the Run/Scenario-test/Baseline-replay/Custom-route buttons
in the shared frontend call control endpoints (/api/control/*, /api/route,
/api/flags) that this server doesn't implement, since there's nothing for
them to control here -- the ambulance and cars are driven by kafka_producer.py
running elsewhere, not by this process. Only the live map/signals/log/metrics
views are meaningful on this page; clicking those buttons is a no-op (stubbed
below) rather than a broken request, but won't do anything.

Run with: python -m green_corridor.condense_frontend
Required env vars: KAFKA_BOOTSTRAP_SERVERS, KAFKA_USERNAME, KAFKA_PASSWORD,
AMBULANCE_TOPIC, CARS_TOPIC, OUTPUT_TOPIC.
Optional: portNumber (Condense's own HTTPs-exposure port variable) or PORT
(fallback, e.g. for local runs), default 8000.
"""
from __future__ import annotations

import asyncio
import json
import os
import threading
import time
import uuid
from collections import deque
from pathlib import Path

import uvicorn
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse

from kafka import KafkaConsumer

from .condense_bridge import _extract_latlng
from .core.route_data import (
    MAIN_LANE_BOUNDARIES,
    MAIN_POINTS,
    OPPOSITE_LANE_BOUNDARIES,
    SIGNALS_REGISTRY,
)

FRONTEND_DIR = Path(__file__).resolve().parent / "frontend"


def _env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"Missing required env var: {name}")
    return value


class LiveMetrics:
    """Rolling aggregates computed from the real Kafka stream, shaped to
    match what frontend/index.html's updateMetrics() reads."""

    def __init__(self) -> None:
        self._recent_msg_ts: deque[float] = deque(maxlen=2000)
        self._latencies_ms: deque[float] = deque(maxlen=200)
        self.alerts_total = 0
        self.signals_cleared_on_time = 0
        self.cannot_clear_count = 0

    def note_message(self) -> None:
        self._recent_msg_ts.append(time.monotonic())

    def note_latency(self, latency_ms: float | None) -> None:
        if latency_ms is not None:
            self._latencies_ms.append(latency_ms)

    def note_signal_action(self, action: str, cleared: bool | None = None) -> None:
        if action == "CANNOT_CLEAR":
            self.cannot_clear_count += 1
        elif action == "RELEASE" and cleared:
            # Counted once per signal release, not once per HOLD_GREEN/
            # EXTEND_GREEN/REQUEST_GREEN keep-alive message condense_bridge.py
            # sends on every ambulance tick while it's green ahead of it --
            # that inflated this metric well past the number of signals.
            self.signals_cleared_on_time += 1

    def snapshot(self) -> dict:
        now = time.monotonic()
        while self._recent_msg_ts and now - self._recent_msg_ts[0] > 1.0:
            self._recent_msg_ts.popleft()
        lat = sorted(self._latencies_ms)
        p50 = lat[len(lat) // 2] if lat else "-"
        p95 = lat[int(len(lat) * 0.95)] if lat else "-"
        return {
            "latency_p50_ms": p50,
            "latency_p95_ms": p95,
            "signals_cleared_on_time": self.signals_cleared_on_time,
            "cannot_clear_count": self.cannot_clear_count,
            "messages_per_second": len(self._recent_msg_ts),
            "alerts_total": self.alerts_total,
            "false_alerts": 0,
            "rejects_total": 0,
            "rejects_by_reason": {},
        }


def _translate(topic_name: str, ambulance_topic: str, cars_topic: str, payload: dict, metrics: LiveMetrics) -> list[dict]:
    """One raw Kafka record in -> zero or more {topic,key,value} WS messages
    out, in the shape the shared frontend already understands."""
    metrics.note_message()
    out: list[dict] = []

    if topic_name == ambulance_topic:
        latlng = _extract_latlng(payload)
        if latlng is None:
            return out  # not our own kafka_producer.py's shape -- e.g. a
            # leftover generic Data Simulator connector still on this topic
        lat, lng = latlng
        vid = payload.get("vehicle_id", "ambulance-1")
        out.append({"topic": "amb.raw", "key": vid, "value": {**payload, "lat": lat, "lng": lng}})
    elif topic_name == cars_topic:
        latlng = _extract_latlng(payload)
        if latlng is None:
            return out
        lat, lng = latlng
        vid = payload.get("vehicle_id", "unknown")
        out.append({"topic": "veh.clean", "key": vid, "value": {**payload, "lat": lat, "lng": lng}})
    else:
        msg_type = payload.get("type")
        if msg_type == "vehicle_alert":
            state = payload.get("state", "ALERTED")
            if state == "ALERTED":
                metrics.alerts_total += 1
                metrics.note_latency(payload.get("latency_ms"))
            out.append(
                {
                    "topic": "vehicle.alerts",
                    "key": payload.get("vehicle_id", "unknown"),
                    "value": {
                        "state": state,
                        "distance_m": payload.get("distance_m"),
                        "eta_s": None,
                    },
                }
            )
        elif msg_type == "signal_command":
            metrics.note_latency(payload.get("latency_ms"))
            metrics.note_signal_action(payload.get("action", ""), payload.get("cleared"))
            out.append(
                {
                    "topic": "signal.commands",
                    "key": payload.get("signal_id", "?"),
                    "value": {"action": payload.get("action"), "eta_s": payload.get("eta_s")},
                }
            )
        elif msg_type == "signal_state":
            out.append(
                {
                    "topic": "signal.state",
                    "key": payload.get("signal_id", "?"),
                    "value": {
                        "main_approach_state": payload.get("main_approach_state"),
                        "held": payload.get("held", False),
                        "green_remaining_s": payload.get("green_remaining_s"),
                        "time_to_main_green_s": payload.get("time_to_main_green_s"),
                    },
                }
            )
        # "metrics" messages from condense_bridge are intentionally not
        # forwarded as-is: this server computes its own pipeline.metrics
        # snapshot (see LiveMetrics) from everything it observes directly,
        # since the two processes track different things.
    return out


def create_app() -> FastAPI:
    ambulance_topic = _env("AMBULANCE_TOPIC")
    cars_topic = _env("CARS_TOPIC")
    output_topic = _env("OUTPUT_TOPIC")
    bootstrap = _env("KAFKA_BOOTSTRAP_SERVERS")
    username = _env("KAFKA_USERNAME")
    password = _env("KAFKA_PASSWORD")

    app = FastAPI(title="Green Corridor Pipeline -- live Condense view")
    clients: set[WebSocket] = set()
    metrics = LiveMetrics()
    main_loop: asyncio.AbstractEventLoop | None = None
    # The only locally-meaningful "simulation" state this view has: whether
    # to keep relaying the real Kafka stream to connected browsers. There's
    # no local simulator to pause -- the real ambulance/cars/signals keep
    # moving on Kafka regardless -- but "stop simulation" can still freeze
    # what this dashboard shows, same as it freezes the local one.
    state = {"simulation_running": True}

    async def broadcast(msg: dict) -> None:
        dead = set()
        for ws in clients:
            try:
                await ws.send_text(json.dumps(msg))
            except Exception:
                dead.add(ws)
        clients.difference_update(dead)

    def consume_forever() -> None:
        consumer = KafkaConsumer(
            ambulance_topic,
            cars_topic,
            output_topic,
            # Unique per process (not just os.getpid(), which is often 1
            # inside a container and could collide across instances) so
            # multiple dashboard viewers never split partitions between them.
            group_id=f"{username}_condense_frontend_{uuid.uuid4().hex[:8]}",
            bootstrap_servers=bootstrap,
            security_protocol="SASL_PLAINTEXT",
            sasl_mechanism="SCRAM-SHA-512",
            sasl_plain_username=username,
            sasl_plain_password=password,
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
            auto_offset_reset="latest",
        )
        for message in consumer:
            if not state["simulation_running"]:
                continue
            payload = message.value if isinstance(message.value, dict) else {}
            for ws_msg in _translate(message.topic, ambulance_topic, cars_topic, payload, metrics):
                if main_loop is not None:
                    asyncio.run_coroutine_threadsafe(broadcast(ws_msg), main_loop)

    async def publish_metrics_forever() -> None:
        while True:
            await asyncio.sleep(2.0)
            await broadcast({"topic": "pipeline.metrics", "key": "all", "value": metrics.snapshot()})

    @app.on_event("startup")
    async def on_startup() -> None:
        nonlocal main_loop
        main_loop = asyncio.get_running_loop()
        threading.Thread(target=consume_forever, daemon=True).start()
        asyncio.create_task(publish_metrics_forever())

    @app.get("/")
    async def index():
        return FileResponse(FRONTEND_DIR / "index.html")

    @app.get("/api/static-layout")
    async def static_layout():
        return {
            "route_points": MAIN_POINTS,
            "lane_boundaries": [
                {"direction": "main", "points": points} for points in MAIN_LANE_BOUNDARIES
            ]
            + [{"direction": "opposite", "points": points} for points in OPPOSITE_LANE_BOUNDARIES],
            "signals": {sid: {"lat": c["lat"], "lng": c["lng"]} for sid, c in SIGNALS_REGISTRY.items()},
        }

    @app.get("/api/flags")
    async def get_flags():
        # Mostly stubbed: there is no local simulator here to report flags
        # for. simulation_running is the one real exception -- see `state`.
        return {
            "corridor_on": True,
            "ambulance_running": True,
            "feed_cut": False,
            "off_route": False,
            "noise_on": False,
            "stress_mode": False,
            "simulation_running": state["simulation_running"],
            "car_count": None,
        }

    @app.post("/api/control/{action}")
    async def control_stub(action: str):
        if action == "stop_simulation":
            state["simulation_running"] = False
            return {"ok": True, "flags": {"simulation_running": False}}
        if action == "start_simulation":
            state["simulation_running"] = True
            return {"ok": True, "flags": {"simulation_running": True}}
        # No-op: the ambulance/cars are driven by kafka_producer.py, not by
        # this process -- see module docstring's "Known limitation".
        return {"ok": False, "error": "this live-Kafka view has no local simulator to control"}

    @app.websocket("/ws")
    async def ws_endpoint(websocket: WebSocket):
        await websocket.accept()
        clients.add(websocket)
        try:
            while True:
                await websocket.receive_text()
        except WebSocketDisconnect:
            pass
        finally:
            clients.discard(websocket)

    return app


app = create_app()


if __name__ == "__main__":
    # Condense's "Expose HTTPs Server" expects the app to bind to whichever
    # port it assigns via "portNumber" -- our own PORT var is kept as a
    # fallback for local runs / other deployment modes.
    port = int(os.environ.get("portNumber") or os.environ.get("PORT", "8000"))
    uvicorn.run(app, host="0.0.0.0", port=port)
