"""S3: signal decisions (doc 7.5) and fail-safe release (doc 7.6)."""
from __future__ import annotations

import time
import uuid

from ..core.bus import Bus
from ..core.route_data import SIGNALS_REGISTRY

LOOKAHEAD_WINDOW_S = 25.0
GREEN_NEEDED_BEFORE_S = 2.0
GREEN_NEEDED_AFTER_S = 4.0
CLEARANCE_S = 5.0
COMMAND_TTL_S = 10.0
STALE_FEED_S = 3.0


class SignalDecisionState:
    def __init__(self) -> None:
        self.active_action: dict[str, str] = {}  # signal_id -> last action sent
        self.passed: set[str] = set()
        self.last_progress_ts: float = 0.0


def decide_one_signal(
    signal_id: str,
    progress: dict,
    signal_state: dict | None,
    state: SignalDecisionState,
) -> dict | None:
    """Returns a command dict, or None if nothing should be sent."""
    cfg = SIGNALS_REGISTRY[signal_id]
    upcoming = {u["signal_id"]: u for u in progress["upcoming_signals"]}
    entry = upcoming.get(signal_id)

    def make(action: str, **extra) -> dict:
        now_ms = int(time.time() * 1000)
        return {
            "command_id": str(uuid.uuid4())[:8],
            "signal_id": signal_id,
            "approach": "main_through",
            "action": action,
            "ambulance_id": progress["ambulance_id"],
            "amb_src_ts": progress["amb_src_ts"],
            "src_ts": now_ms,
            "expires_at": now_ms + int(COMMAND_TTL_S * 1000),
            **extra,
        }

    if not progress.get("on_route", True):
        if signal_id in state.active_action:
            del state.active_action[signal_id]
            return make("RELEASE")
        return None

    if entry is None:
        if signal_id in state.active_action and signal_id not in state.passed:
            state.passed.add(signal_id)
            del state.active_action[signal_id]
            return make("RELEASE")
        return None

    dist = entry["distance_m"]
    eta_s = entry["eta_s"]

    if dist < 0:
        if signal_id not in state.passed:
            state.passed.add(signal_id)
            if signal_id in state.active_action:
                del state.active_action[signal_id]
                return make("RELEASE")
        return None

    if eta_s is None:
        # speed too low / ETA unknown: no new requests, existing holds just expire
        return None

    if eta_s > LOOKAHEAD_WINDOW_S:
        return None

    approach_state = (signal_state or {}).get("main_approach_state", "UNKNOWN")
    green_remaining = (signal_state or {}).get("green_remaining_s", 0.0)
    time_to_green = (signal_state or {}).get("time_to_main_green_s", 0.0)

    need_green_until = eta_s + GREEN_NEEDED_AFTER_S

    if approach_state == "GREEN":
        if green_remaining >= need_green_until:
            action = "HOLD_GREEN"
        else:
            action = "EXTEND_GREEN"
    elif approach_state == "UNKNOWN":
        action = "REQUEST_GREEN"
    else:
        # YELLOW or RED: can we switch in time?
        switch_possible = (eta_s - GREEN_NEEDED_BEFORE_S) >= (time_to_green - CLEARANCE_S)
        if eta_s - GREEN_NEEDED_BEFORE_S >= 0 and switch_possible:
            action = "REQUEST_GREEN"
        else:
            if state.active_action.get(signal_id) != "CANNOT_CLEAR":
                state.active_action[signal_id] = "CANNOT_CLEAR"
                return make("CANNOT_CLEAR", eta_s=round(eta_s, 2))
            return None

    state.active_action[signal_id] = action
    return make(action, eta_s=round(eta_s, 2), green_from_ts=int(time.time() * 1000) + int(max(0, time_to_green) * 1000))


async def run_s3(bus: Bus, progress_topic: str, commands_topic: str) -> None:
    state = SignalDecisionState()
    latest_signal_state: dict[str, dict] = {}
    latest_progress: dict | None = None

    async def watch_signal_state():
        async for msg in bus.consume("signal.state"):
            latest_signal_state[msg.key] = msg.value

    import asyncio

    asyncio.create_task(watch_signal_state())

    async for msg in bus.consume(progress_topic):
        latest_progress = msg.value
        state.last_progress_ts = time.time()
        for signal_id in SIGNALS_REGISTRY:
            cmd = decide_one_signal(signal_id, latest_progress, latest_signal_state.get(signal_id), state)
            if cmd:
                await bus.publish(commands_topic, signal_id, cmd)

    # (feed-cut release loop runs separately, see run_s3_failsafe)


async def run_s3_failsafe(bus: Bus, commands_topic: str, progress_topic: str) -> None:
    """Watches for a stale ambulance feed and releases all active signals."""
    last_seen = time.time()

    async def watch():
        nonlocal last_seen
        async for _ in bus.consume(progress_topic):
            last_seen = time.time()

    import asyncio

    asyncio.create_task(watch())

    while True:
        await asyncio.sleep(0.5)
        if time.time() - last_seen > STALE_FEED_S:
            now_ms = int(time.time() * 1000)
            for signal_id in SIGNALS_REGISTRY:
                await bus.publish(
                    commands_topic,
                    signal_id,
                    {
                        "command_id": str(uuid.uuid4())[:8],
                        "signal_id": signal_id,
                        "action": "RELEASE",
                        "reason": "stale_feed",
                        "src_ts": now_ms,
                        "expires_at": now_ms + int(COMMAND_TTL_S * 1000),
                    },
                )
            last_seen = time.time()  # avoid spamming every 0.5s
