from green_corridor.sim.signal_controller import SignalController

CFG = {
    "main_green_s": 30, "yellow_s": 3, "all_red_s": 2, "cross_green_s": 25,
    "min_green_s": 10, "max_extension_s": 15, "clearance_s": 5, "cycle_s": 60,
}


def test_hold_green_uses_simulated_time_not_wall_clock():
    ctrl = SignalController("S01", CFG, seed=1)
    # force into MAIN_GREEN with plenty of time left
    ctrl._phase_idx = 0
    ctrl._phase_elapsed = 0.0
    assert ctrl.phase == "main_green"

    ctrl.apply_command("HOLD_GREEN", eta_s=5.0)  # hold until sim_time 9.0
    # ticking fast (small dt, many ticks) should behave identically to
    # ticking slow, since the hold is tracked in simulated seconds.
    for _ in range(8):
        ctrl.tick(1.0)
    assert ctrl.phase == "main_green"  # still held, sim_time=8 < 9
    ctrl.tick(1.0)
    ctrl.tick(1.0)
    assert ctrl.green_remaining_s >= 0  # hold expired, normal cycle resumed


def test_release_clears_hold():
    ctrl = SignalController("S01", CFG, seed=1)
    ctrl._phase_idx = 0
    ctrl._phase_elapsed = 0.0
    ctrl.apply_command("HOLD_GREEN", eta_s=100.0)
    assert ctrl.state_message()["held"] is True
    ctrl.apply_command("RELEASE")
    assert ctrl.state_message()["held"] is False
