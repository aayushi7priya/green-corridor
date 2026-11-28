import time

from green_corridor.core.route_data import MAIN_ROUTE, SIGNALS_REGISTRY
from green_corridor.stages.s2_progress import AmbulanceProgressState, compute_progress


def _amb_msg(lat, lng, speed_mps, src_ts=None):
    return {"lat": lat, "lng": lng, "speed_mps": speed_mps, "src_ts": src_ts or int(time.time() * 1000)}


def test_eta_increases_with_distance_to_signal():
    state = AmbulanceProgressState()
    lat, lng = MAIN_ROUTE.points[0]
    progress = compute_progress(state, _amb_msg(lat, lng, 10.0))
    # need several ticks for EMA to settle near 10
    for _ in range(10):
        progress = compute_progress(state, _amb_msg(lat, lng, 10.0))
    etas = [u["eta_s"] for u in progress["upcoming_signals"] if u["eta_s"] is not None]
    dists = [u["distance_m"] for u in progress["upcoming_signals"] if u["eta_s"] is not None]
    # farther signals should have larger ETA
    pairs = sorted(zip(dists, etas))
    assert all(pairs[i][1] <= pairs[i + 1][1] for i in range(len(pairs) - 1))


def test_eta_unknown_when_speed_below_threshold():
    state = AmbulanceProgressState()
    lat, lng = MAIN_ROUTE.points[0]
    progress = compute_progress(state, _amb_msg(lat, lng, 0.5))
    assert progress["eta_known"] is False
    assert all(u["eta_s"] is None for u in progress["upcoming_signals"])


def test_off_route_flag_after_consecutive_deviation():
    state = AmbulanceProgressState()
    # 1000m off the line (route runs near lng offset ~0.0023 per 250m)
    far_lat, far_lng = MAIN_ROUTE.points[0][0] + 0.02, MAIN_ROUTE.points[0][1]
    for _ in range(3):
        progress = compute_progress(state, _amb_msg(far_lat, far_lng, 10.0))
    assert progress["on_route"] is False


def test_signal_route_positions_increase_along_route():
    positions = [cfg["route_pos_m"] for cfg in SIGNALS_REGISTRY.values()]
    assert positions == sorted(positions)
