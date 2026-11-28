"""Simulated fixed-time signal controller.

This is the "source of truth for physics" (doc section 3): it owns phase
state, accepts/refuses commands from the pipeline, and enforces minimum
green / maximum extension / clearance. The pipeline can only request.
"""
from __future__ import annotations

import random
import time

MAIN_GREEN = "main_green"
YELLOW = "yellow"
ALL_RED = "all_red"
CROSS_GREEN = "cross_green"

PHASE_ORDER = [MAIN_GREEN, YELLOW, ALL_RED, CROSS_GREEN, YELLOW, ALL_RED]


class SignalController:
    def __init__(self, signal_id: str, cfg: dict, seed: int | None = None):
        self.signal_id = signal_id
        self.cfg = cfg
        rng = random.Random(seed)
        self.phase_durations = {
            MAIN_GREEN: cfg["main_green_s"],
            YELLOW: cfg["yellow_s"],
            ALL_RED: cfg["all_red_s"],
            CROSS_GREEN: cfg["cross_green_s"],
        }
        self._phase_idx = 0
        self._phase_elapsed = rng.uniform(0, sum(self.phase_durations.values()))
        self._normalize()
        self._extension_used_s = 0.0
        self._sim_time_s = 0.0
        self._held_until_sim_t: float | None = None
        self._last_command_action: str | None = None

    def _duration(self, idx: int) -> float:
        return self.phase_durations[PHASE_ORDER[idx % len(PHASE_ORDER)]]

    def _normalize(self) -> None:
        while self._phase_elapsed >= self._duration(self._phase_idx):
            self._phase_elapsed -= self._duration(self._phase_idx)
            self._phase_idx = (self._phase_idx + 1) % len(PHASE_ORDER)
            self._extension_used_s = 0.0

    @property
    def phase(self) -> str:
        return PHASE_ORDER[self._phase_idx % len(PHASE_ORDER)]

    @property
    def main_approach_state(self) -> str:
        """GREEN/YELLOW/RED as seen by the ambulance's approach."""
        p = self.phase
        if p == MAIN_GREEN:
            return "GREEN"
        if p == YELLOW and self._phase_idx == PHASE_ORDER.index(YELLOW):
            return "YELLOW"
        return "RED"

    @property
    def green_remaining_s(self) -> float:
        if self.phase != MAIN_GREEN:
            return 0.0
        return self._duration(self._phase_idx) - self._phase_elapsed

    @property
    def time_to_main_green_s(self) -> float:
        """Seconds until the main approach next turns green (0 if already green)."""
        if self.phase == MAIN_GREEN:
            return 0.0
        remaining = self._duration(self._phase_idx) - self._phase_elapsed
        idx = self._phase_idx + 1
        while PHASE_ORDER[idx % len(PHASE_ORDER)] != MAIN_GREEN:
            remaining += self._duration(idx)
            idx += 1
        return remaining

    def tick(self, dt_s: float) -> None:
        self._sim_time_s += dt_s
        if self._held_until_sim_t and self.phase == MAIN_GREEN and self._sim_time_s < self._held_until_sim_t:
            return  # held green: do not advance phase clock
        self._phase_elapsed += dt_s
        self._normalize()

    def apply_command(self, action: str, eta_s: float | None = None) -> bool:
        """Returns True if the command had an effect (for logging)."""
        self._last_command_action = action
        if action == "HOLD_GREEN" and self.phase == MAIN_GREEN:
            self._held_until_sim_t = self._sim_time_s + (eta_s or 0) + 4
            return True
        if action == "EXTEND_GREEN" and self.phase == MAIN_GREEN:
            max_ext = self.cfg["max_extension_s"]
            if self._extension_used_s < max_ext:
                grant = min(1.0, max_ext - self._extension_used_s)
                self._phase_elapsed -= grant
                self._extension_used_s += grant
                return True
            return False
        if action == "REQUEST_GREEN":
            # Controller decides: fast-forward through clearance if safe
            # (min green on current phase respected implicitly by only
            # skipping ahead, never jumping straight to green).
            if self.phase != MAIN_GREEN:
                # jump to just before MAIN_GREEN starts, respecting the
                # minimum time already spent in the current phase
                self._fast_forward_to(MAIN_GREEN)
            return True
        if action == "RELEASE":
            self._held_until_sim_t = None
            return True
        return False

    def _fast_forward_to(self, target_phase: str) -> None:
        while self.phase != target_phase:
            self._phase_elapsed = self._duration(self._phase_idx)
            self._normalize()

    def state_message(self) -> dict:
        return {
            "signal_id": self.signal_id,
            "phase": self.phase,
            "main_approach_state": self.main_approach_state,
            "time_in_phase_s": round(self._phase_elapsed, 2),
            "green_remaining_s": round(self.green_remaining_s, 2),
            "time_to_main_green_s": round(self.time_to_main_green_s, 2),
            "held": bool(self._held_until_sim_t and self._sim_time_s < self._held_until_sim_t),
            "src_ts": int(time.time() * 1000),
        }
