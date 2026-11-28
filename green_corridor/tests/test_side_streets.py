from green_corridor.core.route_data import AMBULANCE_ROUTE_SEGMENTS, SIDE_ROUTES, SIGNALS_REGISTRY
from green_corridor.stages.s4_vehicle import AlertPairState, decide_alert


def test_side_street_segments_never_overlap_ambulance_route():
    for side_sid in SIDE_ROUTES:
        assert side_sid not in AMBULANCE_ROUTE_SEGMENTS


def test_side_street_car_is_never_alerted_even_right_next_to_the_ambulance():
    side_sid = next(iter(SIDE_ROUTES))
    route = SIDE_ROUTES[side_sid]
    lat, lng = route.point_at(route.length_m / 2)

    amb_progress = {
        "ambulance_id": "amb-1",
        "route_pos_m": 50.0,
        "smoothed_speed_mps": 13.9,
    }
    pair = AlertPairState()
    result = decide_alert(
        pair,
        car_lat=lat,
        car_lng=lng,
        car_heading=0.0,
        car_segment_id=side_sid,
        amb_progress=amb_progress,
        now=0.0,
    )
    assert result is None


def test_every_signal_has_a_side_route():
    assert len(SIDE_ROUTES) == len(SIGNALS_REGISTRY)
