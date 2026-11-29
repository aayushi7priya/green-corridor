"""The simulator: ambulance, ~40 background cars, 12 signals, noise.

Runs a fixed 1-second tick (doc section 9). Publishes amb.raw, veh.raw,
signal.state. Consumes signal.commands and vehicle.alerts to apply their
effects onto the simulated world, per doc section 3/7.6:
"The simulator is the source of truth for physics ... The pipeline only
sends requests and alerts. The simulated signal controller decides whether
a request is safe to apply."
"""
from __future__ import annotations

import asyncio
import random
import time
from dataclasses import dataclass, field

from core.bus import Bus
from core.route_data import (
    AMBULANCE_ROUTE_SEGMENTS,
    MAIN_ROUTE,
    MAIN_ZONING,
    OPPOSITE_ROUTE,
    OPPOSITE_ZONING,
    LANE_CENTERS_M,
    SIDE_ROUTES,
    SIGNALS_REGISTRY,
)
from .signal_controller import SignalController

AMBULANCE_SPEED_MPS = 50 / 3.6
N_CARS_NORMAL = 40
N_CARS_STRESS = 100  # capped at 100 -- kept well short of the doc stretch
# goal's "thousands of cars" since that many distinct vehicle_ids each
# getting a once-ever alert inflated alerts_total hard to read at a glance.


@dataclass
class ScenarioFlags:
    corridor_on: bool = True
    ambulance_running: bool = False
    feed_cut: bool = False
    off_route: bool = False
    noise_on: bool = True
    stress_mode: bool = False
    simulation_running: bool = True


@dataclass
class AmbulanceState:
    route_pos_m: float = 0.0
    speed_mps: float = 0.0
    seq: int = 0
    stopped_for_red: bool = False
    off_route_lateral_m: float = 0.0
    stopped_time_s: float = 0.0
    blocked_for_s: float = 0.0
    overtake_remaining_s: float = 0.0


@dataclass
class CarState:
    vehicle_id: str
    direction: str  # "main" or "opposite"
    route_pos_m: float
    speed_mps: float
    seq: int = 0
    slowed_for_alert: bool = False
    lateral_offset_m: float = 0.0  # ramps out when alerted, "moving aside"
    lane_index: int = 0


MOVE_ASIDE_MAX_M = 3.0
MOVE_ASIDE_RATE_MPS = 1.5
MIN_FOLLOW_GAP_M = 6.0
FOLLOW_LOOKAHEAD_M = 60.0

# A car only counts as "moved aside" (and so stops blocking the ambulance)
# once it's most of the way through its MOVE_ASIDE_MAX_M lateral ramp --
# requiring the full distance would mean a car that got the alert just a
# moment too late still counts as blocking right up to the last centimetre.
MOVE_ASIDE_CLEAR_FRACTION = 0.6
AMBULANCE_FOLLOW_GAP_M = 10.0
AMBULANCE_BLOCK_LOOKAHEAD_M = 30.0
# A real ambulance doesn't sit behind slow traffic forever -- it nudges into
# the opposite lane/shoulder to get past once it's clear a car genuinely
# isn't moving aside. Without this, matching a blocking car's exact speed
# locks the two together at a constant gap indefinitely (the gap never
# grows, so it's never "not blocking" again), which starved the baseline
# leg of a comparison run into timing out at max_sim_s rather than finishing.
AMBULANCE_OVERTAKE_AFTER_S = 3.0
AMBULANCE_OVERTAKE_DURATION_S = 3.0


@dataclass
class SideCarState:
    """A car on a short cross-street spur through a signal junction.

    Exists purely so S4 has genuine side-street traffic to correctly *not*
    alert (doc 7.4: "Cars on side streets are not alerted") -- not modeled
    as part of the main/opposite carriageways at all, so it can't
    accidentally qualify for an alert.
    """

    side_id: str
    route_pos_m: float
    speed_mps: float
    sign: int = 1  # direction of travel along the short spur; flips at each end
    seq: int = 0


class Simulator:
    def __init__(self, bus: Bus, external_feed: bool = False):
        self.bus = bus
        # When True, the ambulance/main-carriageway cars are not simulated
        # in-process at all -- a KafkaInputBridge (see kafka_input_bridge.py)
        # publishes amb.raw/veh.raw instead, sourced from a real Kafka topic,
        # and this just stops double-publishing a second, fake set of
        # positions on top of it. Signals and side-street cars still run
        # locally either way -- the pipeline's signal-preemption physics
        # isn't something Kafka is publishing, only vehicle GPS is.
        self.external_feed = external_feed
        self.flags = ScenarioFlags()
        self.signals: dict[str, SignalController] = self._make_signals()
        self.ambulance = AmbulanceState()
        self._car_count = N_CARS_NORMAL
        self.cars: list[CarState] = self._make_cars(count=self._car_count)
        self.side_cars: list[SideCarState] = self._make_side_cars()
        self._active_holds: dict[str, float] = {}  # signal_id -> ts last command seen
        self._rng = random.Random(42)
        self._tick_n = 0
        self._sim_clock_ms = 0  # advances by exactly 1000ms per tick, never resets
        self._comparison_running = False

    @staticmethod
    def _make_signals() -> dict[str, SignalController]:
        return {
            sid: SignalController(sid, cfg, seed=hash(sid) % 10_000)
            for sid, cfg in SIGNALS_REGISTRY.items()
        }

    @staticmethod
    def _make_side_cars() -> list[SideCarState]:
        rng = random.Random(7)
        return [
            SideCarState(side_id=sid, route_pos_m=route.length_m / 2, speed_mps=rng.uniform(4, 9))
            for sid, route in SIDE_ROUTES.items()
        ]

    def _make_cars(self, count: int = N_CARS_NORMAL, seed: int | None = None) -> list[CarState]:
        rng = random.Random(seed) if seed is not None else random
        cars = []
        for i in range(count):
            direction = "main" if i % 2 == 0 else "opposite"
            route_pos = rng.uniform(0, MAIN_ROUTE.length_m)
            cars.append(
                CarState(
                    vehicle_id=f"car-{i:04d}",
                    direction=direction,
                    route_pos_m=route_pos,
                    speed_mps=rng.uniform(20, 50) / 3.6,
                    lane_index=(i // 2) % len(LANE_CENTERS_M),
                )
            )
        return cars

    def set_car_count(self, count: int) -> None:
        """Scales the background-car fleet up or down (doc stretch goal:
        "stress mode with thousands of cars to show throughput").

        Preserves each still-existing vehicle_id's seq so S1's dedupe state
        doesn't see a regression (see _reset_run's docstring for why that
        matters) -- same fix as the comparison-run reset, needed here too
        since vehicle_ids are reused (car-0000, car-0001, ...) when scaling
        back down then up again.
        """
        prev_seqs = {c.vehicle_id: c.seq for c in self.cars}
        self._car_count = count
        self.cars = self._make_cars(count=count)
        for car in self.cars:
            car.seq = prev_seqs.get(car.vehicle_id, 0)

    # ---- command / alert intake (effects on the simulated world) ----

    async def _listen_commands(self) -> None:
        async for msg in self.bus.consume("signal.commands"):
            sid = msg.key
            ctrl = self.signals.get(sid)
            if not ctrl:
                continue
            action = msg.value.get("action")
            if action == "CANNOT_CLEAR":
                continue
            # The pipeline (run_s3) issues these for any approaching
            # ambulance regardless of corridor_on -- it has no notion of a
            # baseline mode. Applying them unconditionally meant the
            # "baseline" leg of a comparison run got the same green-light
            # preemption as the corridor leg, so they always finished in
            # the same time (the 0.0s / 0% difference this is fixing).
            # Baseline must run on fixed-time signals only; RELEASE is
            # allowed through either way since it's just clearing a hold.
            if not self.flags.corridor_on and action != "RELEASE":
                continue
            ctrl.apply_command(action, eta_s=msg.value.get("eta_s"))
            self._active_holds[sid] = time.time()

    async def _listen_alerts(self) -> None:
        async for msg in self.bus.consume("vehicle.alerts"):
            vid = msg.key
            state = msg.value.get("state")
            for car in self.cars:
                if car.vehicle_id == vid:
                    car.slowed_for_alert = state == "ALERTED"

    # ---- tick loop ----

    async def run(self) -> None:
        asyncio.create_task(self._listen_commands())
        asyncio.create_task(self._listen_alerts())
        while True:
            await self._tick(1.0)
            # Comparison runs tick at the same simulated dt but a fraction of
            # the wall-clock sleep, so a baseline-vs-corridor replay (which
            # nobody wants to sit through at real speed) finishes in seconds
            # without changing any physics (signals use simulated time, see
            # signal_controller.py).
            await asyncio.sleep(0.1 if self._comparison_running else 1.0)

    async def _tick(self, dt: float) -> None:
        if not self.flags.simulation_running:
            return
        self._tick_n += 1
        self._sim_clock_ms += int(dt * 1000)
        for ctrl in self.signals.values():
            ctrl.tick(dt)
            await self.bus.publish("signal.state", ctrl.signal_id, ctrl.state_message())

        if not self.external_feed:
            if self.flags.ambulance_running and not self.flags.feed_cut:
                self._tick_ambulance(dt)
                await self._publish_ambulance()

            self._tick_cars(dt)
            if not self.flags.feed_cut:
                await self._publish_cars()

        self._tick_side_cars(dt)
        if not self.flags.feed_cut:
            await self._publish_side_cars()

    @staticmethod
    def _nearest_signal_ahead(route_pos_m: float) -> tuple[str, float] | None:
        """The next signal at or ahead of route_pos_m, however far away."""
        best: tuple[str, float] | None = None
        for sid, cfg in SIGNALS_REGISTRY.items():
            spos = cfg["route_pos_m"]
            if spos >= route_pos_m - 2.0 and (best is None or spos < best[1]):
                best = (sid, spos)
        return best

    def _signal_blocking(self, route_pos_m: float, speed_mps: float, dt: float) -> tuple[SignalController | None, float | None]:
        """Is there a signal the vehicle would reach or cross *this tick*?

        A fixed narrow "am I within N metres of a signal right now" window
        is unsafe once a vehicle can cover more than N metres in a single
        1-second tick (the ambulance covers ~14m/s) -- it can stride clean
        over the check and never register the signal as blocking at all,
        regardless of its actual state. Instead this looks at the distance
        the vehicle is about to travel and asks whether a signal sits
        inside that stretch.
        """
        nearest = self._nearest_signal_ahead(route_pos_m)
        if nearest is None:
            return None, None
        sid, spos = nearest
        lookahead = max(speed_mps * dt, 3.0)  # always check a few metres even if stationary
        approach_dist = spos - route_pos_m
        if -2.0 < approach_dist <= lookahead:
            return self.signals[sid], spos
        return None, None

    def _nearest_blocking_car(self, route_pos_m: float) -> CarState | None:
        """The nearest "main" direction car ahead, within range, that hasn't
        moved aside (enough) yet -- i.e. still physically in the ambulance's
        way. Doc 7.4's whole point is that an alerted car gets out of the
        way *before* the ambulance arrives; this is what makes that alert
        actually matter physically, instead of only existing as a message."""
        best: CarState | None = None
        for car in self.cars:
            if car.direction != "main":
                continue
            gap = car.route_pos_m - route_pos_m
            if not (0 < gap <= AMBULANCE_BLOCK_LOOKAHEAD_M):
                continue
            if car.lateral_offset_m >= MOVE_ASIDE_MAX_M * MOVE_ASIDE_CLEAR_FRACTION:
                continue  # moved aside enough to no longer be in the way
            if best is None or car.route_pos_m < best.route_pos_m:
                best = car
        return best

    def _tick_ambulance(self, dt: float) -> None:
        amb = self.ambulance
        ctrl, spos = self._signal_blocking(amb.route_pos_m, max(amb.speed_mps, AMBULANCE_SPEED_MPS), dt)
        must_stop = False
        stop_line = None
        if ctrl is not None:
            if self.flags.corridor_on:
                must_stop = ctrl.main_approach_state == "RED" and not ctrl.state_message()["held"]
            else:
                must_stop = ctrl.main_approach_state != "GREEN"
            if must_stop:
                stop_line = max(amb.route_pos_m, spos - 1.0)
        amb.stopped_for_red = must_stop
        if must_stop:
            amb.stopped_time_s += dt

        # A car still in the way caps the ambulance's speed to that car's own
        # pace (a slow-down, not a hard stop like a red signal) and, as a
        # safety backstop, also clamps position so it can never be out-run
        # in a single tick regardless of the speed ramp's lag. But matching
        # a car's exact speed forever means the gap between them never
        # grows -- so once it's spent too long slowed down (whether by one
        # car the whole time or several in a row), it overtakes: a cooldown
        # window where no car counts as blocking, simulating nudging past
        # via the opposite lane/shoulder. Tracked by total time slowed, not
        # by matching the same car's id, with decay rather than a hard reset
        # on a momentary gap -- the gap to a car at a near-matched speed
        # flickers in and out of range tick to tick as the speed ramp
        # converges, and resetting on that flicker meant the count could
        # never reach the overtake threshold at all.
        if amb.overtake_remaining_s > 0:
            amb.overtake_remaining_s = max(0.0, amb.overtake_remaining_s - dt)
            blocking_car = None
        else:
            blocking_car = self._nearest_blocking_car(amb.route_pos_m)
            if blocking_car is not None:
                amb.blocked_for_s += dt
            else:
                amb.blocked_for_s = max(0.0, amb.blocked_for_s - dt)
            if amb.blocked_for_s >= AMBULANCE_OVERTAKE_AFTER_S:
                amb.overtake_remaining_s = AMBULANCE_OVERTAKE_DURATION_S
                amb.blocked_for_s = 0.0
                blocking_car = None

        car_speed_cap = blocking_car.speed_mps if blocking_car is not None else None
        if blocking_car is not None:
            car_stop_line = max(amb.route_pos_m, blocking_car.route_pos_m - AMBULANCE_FOLLOW_GAP_M)
            stop_line = car_stop_line if stop_line is None else min(stop_line, car_stop_line)

        target_speed = 0.0 if must_stop else AMBULANCE_SPEED_MPS
        if car_speed_cap is not None:
            target_speed = min(target_speed, car_speed_cap)
        amb.speed_mps += (target_speed - amb.speed_mps) * min(1.0, dt * 0.8)
        if not self.flags.off_route:
            new_pos = amb.route_pos_m + amb.speed_mps * dt
            if stop_line is not None:
                new_pos = min(new_pos, stop_line)
            amb.route_pos_m = min(MAIN_ROUTE.length_m, new_pos)
        else:
            amb.off_route_lateral_m += 5 * dt
            amb.route_pos_m = min(MAIN_ROUTE.length_m, amb.route_pos_m + amb.speed_mps * dt * 0.5)
        amb.seq += 1

    def _tick_cars(self, dt: float) -> None:
        """Ticks each direction's cars front-to-back so a following car can
        see the car ahead of it's *already updated* position this tick --
        without this, cars converging on a red light all clamp to the same
        stop-line point and visually stack on top of each other instead of
        queuing back along the road like real traffic.
        """
        for direction in ("main", "opposite"):
            for lane_index in range(len(LANE_CENTERS_M)):
                group = [
                    c for c in self.cars
                    if c.direction == direction and c.lane_index == lane_index
                ]
                group.sort(key=lambda c: c.route_pos_m, reverse=True)  # front-most first
                ahead_pos: float | None = None
                for car in group:
                    self._tick_car(car, dt, ahead_pos)
                    ahead_pos = car.route_pos_m

    def _tick_car(self, car: CarState, dt: float, ahead_pos: float | None = None) -> None:
        route = MAIN_ROUTE if car.direction == "main" else OPPOSITE_ROUTE
        must_stop = False
        stop_line = None
        if car.direction == "main":
            ctrl, spos = self._signal_blocking(car.route_pos_m, car.speed_mps, dt)
            if ctrl is not None:
                must_stop = ctrl.main_approach_state == "RED"
                if must_stop:
                    stop_line = max(car.route_pos_m, spos - 1.0)

        if ahead_pos is not None:
            gap_now = ahead_pos - car.route_pos_m
            if 0 < gap_now <= FOLLOW_LOOKAHEAD_M:
                follow_limit = max(car.route_pos_m, ahead_pos - MIN_FOLLOW_GAP_M)
                stop_line = follow_limit if stop_line is None else min(stop_line, follow_limit)

        effective = 0.0 if must_stop else car.speed_mps
        if car.slowed_for_alert:
            effective *= 0.6
        new_pos = car.route_pos_m + effective * dt
        if stop_line is not None:
            new_pos = min(new_pos, stop_line)
        # Clamp at the route's end instead of wrapping (used to teleport the
        # car instantly back to the start) or bouncing (made it drive
        # backward against traffic) -- it just comes to a stop on the road.
        car.route_pos_m = min(new_pos, route.length_m)

        if car.lane_index == 0:
            target_offset = MOVE_ASIDE_MAX_M if car.slowed_for_alert else 0.0
        else:
            target_offset = min(1.0, MOVE_ASIDE_MAX_M) if car.slowed_for_alert else 0.0
        step = MOVE_ASIDE_RATE_MPS * dt
        if car.lateral_offset_m < target_offset:
            car.lateral_offset_m = min(target_offset, car.lateral_offset_m + step)
        elif car.lateral_offset_m > target_offset:
            car.lateral_offset_m = max(target_offset, car.lateral_offset_m - step)

        car.seq += 1

    def _tick_side_cars(self, dt: float) -> None:
        for car in self.side_cars:
            route = SIDE_ROUTES[car.side_id]
            new_pos = car.route_pos_m + car.sign * car.speed_mps * dt
            if new_pos <= 0:
                new_pos, car.sign = 0.0, 1
            elif new_pos >= route.length_m:
                new_pos, car.sign = route.length_m, -1
            car.route_pos_m = new_pos
            car.seq += 1

    def _apply_noise(self, lat: float, lng: float) -> tuple[float, float]:
        if not self.flags.noise_on:
            return lat, lng
        jitter_m = self._rng.gauss(0, 5)
        bearing = self._rng.uniform(0, 360)
        import math

        dlat = (jitter_m * math.cos(math.radians(bearing))) / 111_320
        dlng = (jitter_m * math.sin(math.radians(bearing))) / (111_320 * math.cos(math.radians(lat)) or 1)
        return lat + dlat, lng + dlng

    def _should_drop_or_duplicate(self) -> str:
        if not self.flags.noise_on:
            return "ok"
        r = self._rng.random()
        if r < 0.02:
            return "drop"
        if r < 0.03:
            return "duplicate"
        return "ok"

    async def _publish_ambulance(self) -> None:
        amb = self.ambulance
        lat, lng = self._point_at(
            MAIN_ROUTE,
            amb.route_pos_m,
            LANE_CENTERS_M[0] + amb.off_route_lateral_m,
        )
        render_lat, render_lng = lat, lng
        lat, lng = self._apply_noise(lat, lng)
        outcome = self._should_drop_or_duplicate()
        if outcome == "drop":
            return
        heading = MAIN_ROUTE.route_heading_at(amb.route_pos_m)
        msg = {
            "seq": amb.seq,
            "lat": lat,
            "lng": lng,
            "render_lat": render_lat,
            "render_lng": render_lng,
            "speed_mps": round(amb.speed_mps, 2),
            "heading_deg": round(heading, 1),
            "route_id": "main",
            "planned_route_segments": AMBULANCE_ROUTE_SEGMENTS,
            "on_route_actual": not self.flags.off_route,
            "corridor_on": self.flags.corridor_on,
            "src_ts": int(time.time() * 1000),
            "sim_ts_ms": self._sim_clock_ms,
        }
        await self.bus.publish("amb.raw", "amb-1", msg)
        if outcome == "duplicate":
            await self.bus.publish("amb.raw", "amb-1", msg)

    async def _publish_cars(self) -> None:
        for car in self.cars:
            route = MAIN_ROUTE if car.direction == "main" else OPPOSITE_ROUTE
            lane_offset = LANE_CENTERS_M[car.lane_index] + car.lateral_offset_m
            lat, lng = route.offset_point_at(car.route_pos_m, lane_offset)
            render_lat, render_lng = lat, lng
            lat, lng = self._apply_noise(lat, lng)
            outcome = self._should_drop_or_duplicate()
            if outcome == "drop":
                continue
            heading = route.route_heading_at(car.route_pos_m)
            zoning = MAIN_ZONING if car.direction == "main" else OPPOSITE_ZONING
            segment_id = zoning.zone_id(car.route_pos_m)
            msg = {
                "seq": car.seq,
                "lat": lat,
                "lng": lng,
                "render_lat": render_lat,
                "render_lng": render_lng,
                "speed_mps": round(car.speed_mps if not car.slowed_for_alert else car.speed_mps * 0.5, 2),
                "heading_deg": round(heading, 1),
                "segment_id": segment_id,
                "src_ts": int(time.time() * 1000),
                "sim_ts_ms": self._sim_clock_ms,
            }
            await self.bus.publish("veh.raw", car.vehicle_id, msg)
            if outcome == "duplicate":
                await self.bus.publish("veh.raw", car.vehicle_id, msg)

    async def _publish_side_cars(self) -> None:
        for car in self.side_cars:
            route = SIDE_ROUTES[car.side_id]
            lat, lng = route.point_at(car.route_pos_m)
            render_lat, render_lng = lat, lng
            lat, lng = self._apply_noise(lat, lng)
            outcome = self._should_drop_or_duplicate()
            if outcome == "drop":
                continue
            heading = route.route_heading_at(car.route_pos_m)
            if car.sign < 0:
                heading = (heading + 180) % 360
            msg = {
                "seq": car.seq,
                "lat": lat,
                "lng": lng,
                "render_lat": render_lat,
                "render_lng": render_lng,
                "speed_mps": round(car.speed_mps, 2),
                "heading_deg": round(heading, 1),
                # Always this spur's single segment id, never one of the
                # ambulance's route segments -- S4 correctly never alerts
                # these cars no matter where on the spur they are.
                "segment_id": car.side_id,
                "src_ts": int(time.time() * 1000),
                "sim_ts_ms": self._sim_clock_ms,
            }
            vid = f"side-car-{car.side_id}"
            await self.bus.publish("veh.raw", vid, msg)
            if outcome == "duplicate":
                await self.bus.publish("veh.raw", vid, msg)

    @staticmethod
    def _point_at(route, route_pos_m: float, lateral_offset_m: float) -> tuple[float, float]:
        return route.offset_point_at(route_pos_m, lateral_offset_m)

    # ---- baseline vs corridor comparison (doc "Baseline versus corridor
    # comparison on the same route") ----

    def _reset_run(self, corridor_on: bool, seed: int | None) -> None:
        # S1 (clean/dedupe) keeps a last-accepted-seq high-water-mark per
        # vehicle_id for the whole process lifetime. If a reset restarted
        # seq at 0, every message after the reset would look "out of order"
        # and get silently dropped forever -- so sequence numbers must stay
        # monotonic per vehicle_id across resets, carried over here.
        prev_amb_seq = self.ambulance.seq
        prev_car_seqs = {c.vehicle_id: c.seq for c in self.cars}

        self.flags.ambulance_running = False
        self.flags.corridor_on = corridor_on
        self.flags.off_route = False
        self.flags.feed_cut = False
        self.ambulance = AmbulanceState()
        self.ambulance.seq = prev_amb_seq
        self.signals = self._make_signals()
        self.cars = self._make_cars(count=self._car_count, seed=seed)
        for car in self.cars:
            car.seq = prev_car_seqs.get(car.vehicle_id, 0)
        self._active_holds = {}

    async def _run_one_leg(self, corridor_on: bool, seed: int, max_sim_s: float = 240.0) -> dict:
        self._reset_run(corridor_on=corridor_on, seed=seed)
        phase = "corridor_running" if corridor_on else "baseline_running"
        await self.bus.publish("pipeline.comparison", "result", {"phase": phase})
        start_tick = self._tick_n
        self.flags.ambulance_running = True
        while True:
            await asyncio.sleep(0.15)
            if self.ambulance.route_pos_m >= MAIN_ROUTE.length_m - 2.0:
                break
            if (self._tick_n - start_tick) * 1.0 > max_sim_s:
                break  # safety cap, avoids hanging forever on a bad config
        self.flags.ambulance_running = False
        travel_s = (self._tick_n - start_tick) * 1.0
        return {
            "corridor_on": corridor_on,
            "travel_time_s": round(travel_s, 1),
            "stopped_time_s": round(self.ambulance.stopped_time_s, 1),
        }

    async def run_comparison(self) -> None:
        """Runs the same route twice (same seeded cars and signal offsets,
        doc: "same route, same traffic, same signal offsets"): once with the
        corridor off, once on, and publishes both results for the dashboard.
        Ticks are sped up (see run()) since nobody wants to watch two real
        ~3-4 minute ambulance runs back to back.
        """
        if self._comparison_running:
            return
        self._comparison_running = True
        prev_sim_running = self.flags.simulation_running
        self.flags.simulation_running = True
        # A comparison needs deterministic, instantly-resettable control over
        # the ambulance's position to run two timed legs back-to-back in
        # seconds -- fundamentally incompatible with "a real ambulance is
        # actually driving somewhere right now" when Kafka-fed. Fall back to
        # local physics just for this run's duration, then restore whatever
        # feed mode was active.
        prev_external_feed = self.external_feed
        self.external_feed = False
        try:
            seed = int(time.time())
            baseline = await self._run_one_leg(corridor_on=False, seed=seed)
            await self.bus.publish("pipeline.comparison", "result", {"phase": "baseline_done", "result": baseline})
            corridor = await self._run_one_leg(corridor_on=True, seed=seed)
            await self.bus.publish(
                "pipeline.comparison",
                "result",
                {"phase": "complete", "baseline": baseline, "corridor": corridor},
            )
        finally:
            self._comparison_running = False
            self.flags.simulation_running = prev_sim_running
            self.external_feed = prev_external_feed
            self._reset_run(corridor_on=True, seed=None)
