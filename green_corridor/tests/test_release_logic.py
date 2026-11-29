from green_corridor.stages.s3_signal import SignalDecisionState, decide_one_signal
from green_corridor.core.route_data import SIGNALS_REGISTRY

SID = next(iter(SIGNALS_REGISTRY))


def _progress(on_route=True, upcoming=None):
    return {
        "ambulance_id": "amb-1",
        "amb_src_ts": 1_000_000,
        "on_route": on_route,
        "upcoming_signals": upcoming or [],
    }


def test_no_command_when_signal_not_on_route():
    state = SignalDecisionState()
    cmd = decide_one_signal(SID, _progress(upcoming=[]), None, state)
    assert cmd is None


def test_no_command_when_eta_beyond_lookahead():
    state = SignalDecisionState()
    progress = _progress(upcoming=[{"signal_id": SID, "distance_m": 2000, "eta_s": 100}])
    cmd = decide_one_signal(SID, progress, None, state)
    assert cmd is None


def test_request_green_when_signal_unknown_state():
    state = SignalDecisionState()
    progress = _progress(upcoming=[{"signal_id": SID, "distance_m": 100, "eta_s": 10}])
    cmd = decide_one_signal(SID, progress, None, state)
    assert cmd is not None
    assert cmd["action"] == "REQUEST_GREEN"


def test_hold_green_when_already_green_long_enough():
    state = SignalDecisionState()
    progress = _progress(upcoming=[{"signal_id": SID, "distance_m": 100, "eta_s": 10}])
    signal_state = {"main_approach_state": "GREEN", "green_remaining_s": 20, "time_to_main_green_s": 0}
    cmd = decide_one_signal(SID, progress, signal_state, state)
    assert cmd["action"] == "HOLD_GREEN"


def test_extend_green_when_green_ends_too_soon():
    state = SignalDecisionState()
    # Past PREEMPTION_DISTANCE_M (400m), so preemption_due is False and the
    # GREEN branch actually compares green_remaining against need_green_until
    # instead of short-circuiting straight to HOLD_GREEN.
    progress = _progress(upcoming=[{"signal_id": SID, "distance_m": 450, "eta_s": 10}])
    signal_state = {"main_approach_state": "GREEN", "green_remaining_s": 5, "time_to_main_green_s": 0}
    cmd = decide_one_signal(SID, progress, signal_state, state)
    assert cmd["action"] == "EXTEND_GREEN"


def test_cannot_clear_when_red_and_no_time_to_switch():
    state = SignalDecisionState()
    # Outside the preemption zone (> PREEMPTION_DISTANCE_M = 400m), so this
    # exercises the YELLOW/RED switch-possible check instead of the
    # preemption_due REQUEST_GREEN shortcut.
    progress = _progress(upcoming=[{"signal_id": SID, "distance_m": 450, "eta_s": 3}])
    signal_state = {"main_approach_state": "RED", "green_remaining_s": 0, "time_to_main_green_s": 50}
    cmd = decide_one_signal(SID, progress, signal_state, state)
    assert cmd["action"] == "CANNOT_CLEAR"


def test_red_signal_is_preempted_before_ambulance_reaches_100m():
    state = SignalDecisionState()
    progress = _progress(upcoming=[{"signal_id": SID, "distance_m": 150, "eta_s": 10.8}])
    signal_state = {
        "main_approach_state": "RED",
        "green_remaining_s": 0,
        "time_to_main_green_s": 50,
    }

    cmd = decide_one_signal(SID, progress, signal_state, state)

    assert cmd is not None
    assert cmd["action"] == "REQUEST_GREEN"


def test_nearby_red_signal_is_requested_when_ambulance_eta_is_unknown():
    state = SignalDecisionState()
    progress = _progress(upcoming=[{"signal_id": SID, "distance_m": 100, "eta_s": None}])
    signal_state = {
        "main_approach_state": "RED",
        "green_remaining_s": 0,
        "time_to_main_green_s": 50,
    }

    cmd = decide_one_signal(SID, progress, signal_state, state)

    assert cmd is not None
    assert cmd["action"] == "REQUEST_GREEN"
    assert cmd["eta_s"] == round(100 / (50 / 3.6), 2)


def test_nearby_green_signal_is_held_even_if_eta_is_unknown():
    state = SignalDecisionState()
    progress = _progress(upcoming=[{"signal_id": SID, "distance_m": 100, "eta_s": None}])
    signal_state = {
        "main_approach_state": "GREEN",
        "green_remaining_s": 1,
        "time_to_main_green_s": 0,
    }

    cmd = decide_one_signal(SID, progress, signal_state, state)

    assert cmd is not None
    assert cmd["action"] == "HOLD_GREEN"


def test_release_sent_once_ambulance_goes_off_route():
    state = SignalDecisionState()
    progress_on = _progress(upcoming=[{"signal_id": SID, "distance_m": 100, "eta_s": 10}])
    decide_one_signal(SID, progress_on, None, state)  # establishes active_action
    progress_off = _progress(on_route=False)
    cmd = decide_one_signal(SID, progress_off, None, state)
    assert cmd["action"] == "RELEASE"
    # second call: nothing left to release
    cmd2 = decide_one_signal(SID, progress_off, None, state)
    assert cmd2 is None


def test_release_sent_once_ambulance_passes_signal():
    state = SignalDecisionState()
    progress_near = _progress(upcoming=[{"signal_id": SID, "distance_m": 10, "eta_s": 1}])
    decide_one_signal(SID, progress_near, {"main_approach_state": "GREEN", "green_remaining_s": 10, "time_to_main_green_s": 0}, state)
    progress_passed = _progress(upcoming=[{"signal_id": SID, "distance_m": -5, "eta_s": None}])
    cmd = decide_one_signal(SID, progress_passed, None, state)
    assert cmd["action"] == "RELEASE"
