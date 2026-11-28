from green_corridor.core.geo import haversine_m, offset_perpendicular


def test_offset_perpendicular_moves_roughly_the_right_distance():
    lat, lng = 12.97, 77.6
    new_lat, new_lng = offset_perpendicular(lat, lng, heading_deg=90, meters=5.0)
    d = haversine_m(lat, lng, new_lat, new_lng)
    assert 4.5 < d < 5.5


def test_offset_perpendicular_is_roughly_perpendicular_to_heading():
    # heading 0 (north): perpendicular offset should move mostly in longitude,
    # not latitude.
    lat, lng = 12.97, 77.6
    new_lat, new_lng = offset_perpendicular(lat, lng, heading_deg=0, meters=5.0)
    assert abs(new_lat - lat) < 1e-6
    assert abs(new_lng - lng) > 1e-6
