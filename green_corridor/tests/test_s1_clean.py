from green_corridor.stages.s1_clean import VehicleCleanState, clean_one


def _msg(seq, lat, lng, sim_ts_ms):
    return {"seq": seq, "lat": lat, "lng": lng, "sim_ts_ms": sim_ts_ms}


def test_accepts_plausible_motion_at_one_sim_second_per_tick():
    state = VehicleCleanState()
    accepted, _ = clean_one(state, _msg(1, 12.97, 77.60, 0))
    assert accepted
    # ~14m in 1 simulated second -> ~14 m/s, well under the 40 m/s cap
    accepted, reason = clean_one(state, _msg(2, 12.97013, 77.60, 1000))
    assert accepted, reason


def test_rejects_duplicate_or_out_of_order_seq():
    state = VehicleCleanState()
    clean_one(state, _msg(5, 12.97, 77.60, 0))
    accepted, reason = clean_one(state, _msg(5, 12.97, 77.60, 1000))
    assert not accepted
    assert reason == "duplicate_or_out_of_order"


def test_rejects_implausible_jump_within_same_sim_time_window():
    state = VehicleCleanState()
    clean_one(state, _msg(1, 12.97, 77.60, 0))
    # ~1km in 1 simulated second is not a real car/ambulance
    accepted, reason = clean_one(state, _msg(2, 12.979, 77.60, 1000))
    assert not accepted
    assert reason == "gps_jump"


def test_fast_wall_clock_replay_does_not_cause_false_jumps():
    """Regression test: a sped-up comparison replay publishes messages much
    faster in wall-clock time than real GPS would, but each message still
    represents exactly one simulated second of travel. The jump filter must
    key off sim_ts_ms, not receipt time, or every message after the first
    looks like an impossible GPS jump and the whole feed gets dropped.
    """
    state = VehicleCleanState()
    sim_ts = 0
    lat, lng = 12.97, 77.60
    for i in range(1, 30):
        sim_ts += 1000  # always 1 simulated second apart, regardless of wall clock
        lat += 0.00013  # ~14m north, a plausible ambulance-speed step
        accepted, reason = clean_one(state, _msg(i, lat, lng, sim_ts))
        assert accepted, f"tick {i} rejected: {reason}"
