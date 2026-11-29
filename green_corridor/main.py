"""Single-process local runner: simulator + stages S1-S5 + gateway.

Run with: python -m green_corridor.main
Then open http://localhost:8000

This matches doc section 9's architecture while skipping Docker/Kafka
infra (not installed in this environment) in favour of the in-memory Bus
(see core/bus.py). Stage logic is Kafka-agnostic, so porting later to
Redpanda/Condense means only swapping the Bus implementation.

Set INPUT_SOURCE=kafka to swap where amb.raw/veh.raw come from: instead of
the Simulator generating ambulance/car positions itself, kafka_input_bridge.py
consumes them from a real Kafka topic (the same one your deployed
kafka_producer.py Application publishes to) -- every downstream stage,
the dashboard, signal preemption etc. run completely unchanged either way.
See kafka_input_bridge.py's docstring for required env vars and limitations.

In that mode, picking a route via the dashboard also needs
ROUTE_CONTROL_TOPIC + KAFKA_BOOTSTRAP_SERVERS/KAFKA_USERNAME/KAFKA_PASSWORD
set here (same values as the deployed kafka_producer.py) so gateway/app.py
can publish the choice to Kafka -- otherwise the picker only changes this
process's own rendering, not the real ambulance (see kafka_producer.py's
docstring for the other end of this).
"""
from __future__ import annotations

import asyncio
import os

import uvicorn

from core.bus import Bus
from gateway.app import create_app
from kafka_input_bridge import run_kafka_input_bridge
from sim.simulator import Simulator
from stages.s1_clean import run_s1
from stages.s2_progress import run_s2
from stages.s3_signal import run_s3, run_s3_failsafe
from stages.s4_vehicle import run_s4
from stages.s5_metrics import MetricsState, run_s5


async def run_pipeline(bus: Bus, simulator: Simulator, metrics: MetricsState, external_feed: bool) -> None:
    tasks = [
        simulator.run(),
        run_s1(bus, "amb.raw", "amb.clean", "amb.rejects"),
        run_s1(bus, "veh.raw", "veh.clean", "veh.rejects"),
        run_s2(bus, "amb.clean", "amb.progress"),
        run_s3(bus, "amb.progress", "signal.commands"),
        run_s3_failsafe(bus, "signal.commands", "amb.progress"),
        run_s4(bus, "veh.clean", "amb.progress", "vehicle.alerts"),
        run_s5(bus, "pipeline.metrics", metrics),
    ]
    if external_feed:
        tasks.append(run_kafka_input_bridge(bus, simulator))
    await asyncio.gather(*tasks)


def main() -> None:
    external_feed = os.environ.get("INPUT_SOURCE", "simulator").lower() == "kafka"
    bus = Bus()
    simulator = Simulator(bus, external_feed=external_feed)
    metrics = MetricsState()
    app = create_app(bus, simulator, metrics, external_feed=external_feed)

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    loop.create_task(run_pipeline(bus, simulator, metrics, external_feed))

    config = uvicorn.Config(app, host="0.0.0.0", port=8000, loop="asyncio", log_level="info")
    server = uvicorn.Server(config)
    loop.run_until_complete(server.serve())


if __name__ == "__main__":
    main()
