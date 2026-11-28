"""Single-process local runner: simulator + stages S1-S5 + gateway.

Run with: python -m green_corridor.main
Then open http://localhost:8000

This matches doc section 9's architecture while skipping Docker/Kafka
infra (not installed in this environment) in favour of the in-memory Bus
(see core/bus.py). Stage logic is Kafka-agnostic, so porting later to
Redpanda/Condense means only swapping the Bus implementation.
"""
from __future__ import annotations

import asyncio

import uvicorn

from .core.bus import Bus
from .gateway.app import create_app
from .sim.simulator import Simulator
from .stages.s1_clean import run_s1
from .stages.s2_progress import run_s2
from .stages.s3_signal import run_s3, run_s3_failsafe
from .stages.s4_vehicle import run_s4
from .stages.s5_metrics import MetricsState, run_s5


async def run_pipeline(bus: Bus, simulator: Simulator, metrics: MetricsState) -> None:
    await asyncio.gather(
        simulator.run(),
        run_s1(bus, "amb.raw", "amb.clean", "amb.rejects"),
        run_s1(bus, "veh.raw", "veh.clean", "veh.rejects"),
        run_s2(bus, "amb.clean", "amb.progress"),
        run_s3(bus, "amb.progress", "signal.commands"),
        run_s3_failsafe(bus, "signal.commands", "amb.progress"),
        run_s4(bus, "veh.clean", "amb.progress", "vehicle.alerts"),
        run_s5(bus, "pipeline.metrics", metrics),
    )


def main() -> None:
    bus = Bus()
    simulator = Simulator(bus)
    metrics = MetricsState()
    app = create_app(bus, simulator, metrics)

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    loop.create_task(run_pipeline(bus, simulator, metrics))

    config = uvicorn.Config(app, host="0.0.0.0", port=8000, loop="asyncio", log_level="info")
    server = uvicorn.Server(config)
    loop.run_until_complete(server.serve())


if __name__ == "__main__":
    main()
