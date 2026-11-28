from green_corridor.core.bus import Bus
from green_corridor.sim.simulator import MIN_FOLLOW_GAP_M, CarState, Simulator


def test_following_car_does_not_overtake_or_overlap_the_car_ahead():
    sim = Simulator(Bus())
    lead = CarState(vehicle_id="lead", direction="main", route_pos_m=100.0, speed_mps=0.0)
    follower = CarState(vehicle_id="follower", direction="main", route_pos_m=80.0, speed_mps=13.0)
    sim.cars = [lead, follower]

    for _ in range(5):
        sim._tick_cars(dt=1.0)

    gap = lead.route_pos_m - follower.route_pos_m
    assert gap >= MIN_FOLLOW_GAP_M - 1e-6


def test_lead_car_unaffected_by_follower():
    sim = Simulator(Bus())
    lead = CarState(vehicle_id="lead", direction="main", route_pos_m=1000.0, speed_mps=13.0)
    follower = CarState(vehicle_id="follower", direction="main", route_pos_m=995.0, speed_mps=13.0)
    sim.cars = [lead, follower]

    pos_before = lead.route_pos_m
    sim._tick_cars(dt=1.0)
    assert lead.route_pos_m > pos_before  # moved freely, not clamped by the follower behind it


def test_cars_in_separate_lanes_do_not_follow_or_block_each_other():
    sim = Simulator(Bus())
    lead = CarState(
        vehicle_id="lead", direction="main", route_pos_m=100.0,
        speed_mps=0.0, lane_index=0,
    )
    follower = CarState(
        vehicle_id="follower", direction="main", route_pos_m=80.0,
        speed_mps=13.0, lane_index=1,
    )
    sim.cars = [lead, follower]

    sim._tick_cars(dt=1.0)

    assert follower.route_pos_m > 80.0
