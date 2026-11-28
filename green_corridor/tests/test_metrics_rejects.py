import asyncio

from green_corridor.core.bus import Bus
from green_corridor.stages.s5_metrics import MetricsState, run_s5


def test_reject_counters_accumulate_by_reason():
    async def scenario():
        bus = Bus()
        metrics = MetricsState()
        task = asyncio.create_task(run_s5(bus, "pipeline.metrics", metrics))
        await asyncio.sleep(0.02)  # let the sub-tasks' subscriptions attach
        await bus.publish("veh.rejects", "car-01", {"reject_reason": "gps_jump"})
        await bus.publish("veh.rejects", "car-02", {"reject_reason": "duplicate_or_out_of_order"})
        await bus.publish("amb.rejects", "amb-1", {"reject_reason": "gps_jump"})
        await asyncio.sleep(0.05)
        task.cancel()
        return metrics

    metrics = asyncio.run(scenario())
    assert metrics.rejects_total == 3
    assert metrics.rejects_by_reason["gps_jump"] == 2
    assert metrics.rejects_by_reason["duplicate_or_out_of_order"] == 1
    snap = metrics.snapshot()
    assert snap["rejects_total"] == 3
