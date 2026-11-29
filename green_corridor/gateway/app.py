"""FastAPI gateway: WebSocket fan-out of bus topics + REST controls (doc 8/9)."""
from __future__ import annotations

import asyncio
import json
import os
import sys
from pathlib import Path

from fastapi import BackgroundTasks, FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from core.bus import Bus
from core.route_data import (
    MAIN_POINTS,
    MAIN_LANE_BOUNDARIES,
    OPPOSITE_LANE_BOUNDARIES,
    ROUTE_CONFIG_PATH,
    SIGNALS_REGISTRY,
)
from sim.simulator import Simulator
from stages.s5_metrics import MetricsState

FRONTEND_DIR = Path(__file__).resolve().parent.parent / "frontend"

FORWARD_TOPICS = [
    "amb.clean",
    "amb.progress",
    "signal.state",
    "signal.commands",
    "vehicle.alerts",
    "pipeline.metrics",
    "pipeline.comparison",
    "veh.clean",
    "veh.rejects",
]


class LatLng(BaseModel):
    lat: float
    lng: float


class RouteChoice(BaseModel):
    source: LatLng
    destination: LatLng


def create_app(bus: Bus, simulator: Simulator, metrics: MetricsState, external_feed: bool = False) -> FastAPI:
    app = FastAPI(title="Green Corridor Pipeline")
    clients: set[WebSocket] = set()

    @app.on_event("startup")
    async def start_forwarders():
        for topic in FORWARD_TOPICS:
            asyncio.create_task(_forward(bus, topic, clients))

    @app.get("/")
    async def index():
        return FileResponse(FRONTEND_DIR / "index.html")

    @app.get("/api/static-layout")
    async def static_layout():
        return {
            "route_points": MAIN_POINTS,
            "lane_boundaries": [
                {"direction": "main", "points": points}
                for points in MAIN_LANE_BOUNDARIES
            ] + [
                {"direction": "opposite", "points": points}
                for points in OPPOSITE_LANE_BOUNDARIES
            ],
            "signals": {sid: {"lat": c["lat"], "lng": c["lng"]} for sid, c in SIGNALS_REGISTRY.items()},
            "external_feed": external_feed,
        }

    @app.get("/api/flags")
    async def get_flags():
        return {**simulator.flags.__dict__, "car_count": simulator._car_count}

    def _restart_process() -> None:
        # core/route_data.py and everything downstream (sim/simulator.py,
        # stages/, this file) computes the route as module-level constants
        # at import time, so picking a new one requires a fresh process --
        # re-exec in place rather than trying to hot-swap those globals.
        os.execv(sys.executable, [sys.executable] + sys.argv)

    def _publish_control_to_kafka(payload: dict) -> None:
        """When the dashboard is Kafka-fed, this process's own ambulance/car
        state is only ever a rendering concern -- the real ambulance is
        driven by the Condense-hosted kafka_producer.py, which has no way
        to see a local control-button click (different machine, different
        container). Publishing to ROUTE_CONTROL_TOPIC is what actually
        reaches it -- see kafka_producer.py's module docstring, which
        despite the env var's name now carries other commands too."""
        from kafka import KafkaProducer

        control_topic = os.environ.get("ROUTE_CONTROL_TOPIC")
        if not control_topic:
            print(f"[gateway] ROUTE_CONTROL_TOPIC not set -- {payload.get('cmd')} only affects local rendering, not the real Kafka-driven ambulance")
            return
        producer = KafkaProducer(
            bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
            security_protocol="SASL_PLAINTEXT",
            sasl_mechanism="SCRAM-SHA-512",
            sasl_plain_username=os.environ["KAFKA_USERNAME"],
            sasl_plain_password=os.environ["KAFKA_PASSWORD"],
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        )
        try:
            producer.send(control_topic, payload)
            producer.flush(timeout=5)
        finally:
            producer.close()

    def _publish_route_to_kafka(choice: RouteChoice) -> None:
        _publish_control_to_kafka(
            {
                "cmd": "set_route",
                "source": {"lat": choice.source.lat, "lng": choice.source.lng},
                "destination": {"lat": choice.destination.lat, "lng": choice.destination.lng},
            }
        )

    def _publish_car_count_to_kafka(n: int) -> None:
        _publish_control_to_kafka({"cmd": "set_car_count", "n": n})

    @app.post("/api/route")
    async def set_route(choice: RouteChoice, background_tasks: BackgroundTasks):
        ROUTE_CONFIG_PATH.write_text(
            json.dumps(
                {
                    "source": {"lat": choice.source.lat, "lng": choice.source.lng},
                    "destination": {"lat": choice.destination.lat, "lng": choice.destination.lng},
                }
            )
        )
        if external_feed:
            # Do this before the restart, not as a background task after --
            # the process is about to re-exec itself, so anything queued for
            # "later" on this process never gets a chance to run.
            await asyncio.to_thread(_publish_route_to_kafka, choice)
        background_tasks.add_task(_restart_process)
        return {"ok": True, "restarting": True}

    @app.post("/api/control/{action}")
    async def control(action: str):
        f = simulator.flags
        if action == "start_ambulance":
            f.ambulance_running = True
            simulator.ambulance.route_pos_m = 0.0
            simulator.ambulance.stopped_time_s = 0.0
            # seq is deliberately NOT reset: S1's dedupe state keeps a
            # per-vehicle last-seen seq for the process lifetime, and a
            # regression would make every future message look "out of
            # order" and get silently dropped (see Simulator._reset_run).
        elif action == "reset_ambulance":
            f.ambulance_running = False
            simulator.ambulance.route_pos_m = 0.0
            simulator.ambulance.off_route_lateral_m = 0.0
            simulator.ambulance.stopped_time_s = 0.0
            f.off_route = False
        elif action == "stop_simulation":
            f.simulation_running = False
        elif action == "start_simulation":
            f.simulation_running = True
        elif action == "corridor_on":
            f.corridor_on = True
        elif action == "corridor_off":
            f.corridor_on = False
        elif action == "cut_feed":
            f.feed_cut = True
        elif action == "restore_feed":
            f.feed_cut = False
        elif action == "go_off_route":
            f.off_route = True
        elif action == "return_to_route":
            f.off_route = False
        elif action == "noise_on":
            f.noise_on = True
        elif action == "noise_off":
            f.noise_on = False
        elif action == "stress_on":
            from sim.simulator import N_CARS_STRESS

            f.stress_mode = True
            simulator.set_car_count(N_CARS_STRESS)
            if external_feed:
                await asyncio.to_thread(_publish_car_count_to_kafka, N_CARS_STRESS)
        elif action == "stress_off":
            from sim.simulator import N_CARS_NORMAL

            f.stress_mode = False
            simulator.set_car_count(N_CARS_NORMAL)
            if external_feed:
                await asyncio.to_thread(_publish_car_count_to_kafka, N_CARS_NORMAL)
        elif action == "run_comparison":
            if simulator._comparison_running:
                return {"ok": False, "error": "a comparison run is already in progress"}
            asyncio.create_task(simulator.run_comparison())
            return {"ok": True, "started": True}
        else:
            return {"ok": False, "error": "unknown action"}
        return {"ok": True, "flags": {**f.__dict__, "car_count": simulator._car_count}}

    @app.websocket("/ws")
    async def ws_endpoint(websocket: WebSocket):
        await websocket.accept()
        clients.add(websocket)
        try:
            await websocket.send_text(json.dumps({"topic": "init", "value": {
                "route_points": MAIN_POINTS,
                "signals": {sid: {"lat": c["lat"], "lng": c["lng"]} for sid, c in SIGNALS_REGISTRY.items()},
            }}))
            while True:
                await websocket.receive_text()
        except WebSocketDisconnect:
            clients.discard(websocket)

    app.mount("/static", StaticFiles(directory=FRONTEND_DIR), name="static")
    return app


async def _forward(bus: Bus, topic: str, clients: set[WebSocket]) -> None:
    async for msg in bus.consume(topic):
        payload = json.dumps({"topic": topic, "key": msg.key, "value": msg.value})
        dead = []
        for ws in clients:
            try:
                await ws.send_text(payload)
            except Exception:
                dead.append(ws)
        for ws in dead:
            clients.discard(ws)
