from green_corridor.core.bus import Bus
from green_corridor.sim.simulator import N_CARS_NORMAL, N_CARS_STRESS, Simulator


def test_set_car_count_scales_fleet_up_and_down():
    sim = Simulator(Bus())
    assert len(sim.cars) == N_CARS_NORMAL

    sim.set_car_count(N_CARS_STRESS)
    assert len(sim.cars) == N_CARS_STRESS

    sim.set_car_count(N_CARS_NORMAL)
    assert len(sim.cars) == N_CARS_NORMAL


def test_set_car_count_preserves_seq_for_surviving_vehicle_ids():
    """Regression test: scaling down then back up reuses vehicle_ids
    (car-0000, car-0001, ...). If their seq reset to 0, S1's dedupe state
    (which never forgets a vehicle_id's high-water-mark) would silently
    drop every message for that car forever -- same class of bug fixed
    for ambulance/comparison resets.
    """
    sim = Simulator(Bus())
    sim.cars[0].seq = 500
    sim.set_car_count(N_CARS_NORMAL // 2)  # shrink; car-0000 should survive
    assert sim.cars[0].seq == 500

    sim.set_car_count(N_CARS_NORMAL)  # grow back
    assert sim.cars[0].seq == 500
    # a brand-new car beyond the old count starts fresh
    assert sim.cars[-1].seq == 0
