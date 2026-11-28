from green_corridor.core.geo import haversine_m
from green_corridor.core.route_data import (
    LANE_CENTERS_M,
    MAIN_ROUTE,
    OPPOSITE_ROUTE,
)
from green_corridor.sim.simulator import Simulator
from green_corridor.core.bus import Bus


def test_two_lane_centers_are_separated_by_lane_width():
    route_pos = MAIN_ROUTE.length_m / 2
    lane_0 = MAIN_ROUTE.offset_point_at(route_pos, LANE_CENTERS_M[0])
    lane_1 = MAIN_ROUTE.offset_point_at(route_pos, LANE_CENTERS_M[1])

    assert 3.3 < haversine_m(*lane_0, *lane_1) < 3.7


def test_opposing_direction_uses_the_other_side_of_the_route():
    route_pos = MAIN_ROUTE.length_m / 2
    opposite_pos = OPPOSITE_ROUTE.length_m / 2
    main_lane = MAIN_ROUTE.offset_point_at(route_pos, LANE_CENTERS_M[0])
    opposite_lane = OPPOSITE_ROUTE.offset_point_at(opposite_pos, LANE_CENTERS_M[0])

    assert 3.3 < haversine_m(*main_lane, *opposite_lane) < 3.7


def test_lane_assignment_is_stable_per_vehicle():
    sim = Simulator(Bus())
    cars = sim._make_cars(count=8, seed=7)

    assert [(car.direction, car.lane_index) for car in cars] == [
        ("main", 0), ("opposite", 0),
        ("main", 1), ("opposite", 1),
        ("main", 0), ("opposite", 0),
        ("main", 1), ("opposite", 1),
    ]
