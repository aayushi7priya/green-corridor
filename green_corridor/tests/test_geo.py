from green_corridor.core.geo import Route, haversine_m, heading_diff


def test_haversine_known_distance():
    # roughly 1 degree latitude ~ 111.19 km
    d = haversine_m(0.0, 0.0, 1.0, 0.0)
    assert 110_500 < d < 111_500


def test_heading_diff_wraps():
    assert heading_diff(350, 10) == 20
    assert heading_diff(10, 350) == 20
    assert heading_diff(0, 180) == 180


def test_route_projection_on_straight_line():
    route = Route([(0.0, 0.0), (0.0, 0.01)], ["seg-00"])
    mid = route.project(0.0001, 0.005)  # slightly off the line
    assert mid.distance_off_route_m < 15
    assert 400 < mid.route_pos_m < 650


def test_route_length_matches_segment_sum():
    route = Route([(0.0, 0.0), (0.0, 0.01), (0.0, 0.02)], ["seg-00", "seg-01"])
    assert route.segment_route_pos("seg-01") == route._cum[1]
    assert route.length_m == route._cum[-1]
