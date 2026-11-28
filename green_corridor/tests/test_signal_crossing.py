from green_corridor.core.bus import Bus
from green_corridor.core.route_data import SIGNALS_REGISTRY
from green_corridor.sim.simulator import Simulator


def test_fast_moving_vehicle_does_not_skip_a_close_signal_check():
    """Regression test: a vehicle covering more ground per tick than a fixed
    narrow "am I within N metres of the signal" window could stride clean
    over that window and never see the signal as blocking, independent of
    whether it's red. _signal_blocking must catch a signal that falls
    inside the distance about to be travelled, not just a fixed band.
    """
    sim = Simulator(Bus())
    target_pos = next(iter(SIGNALS_REGISTRY.values()))["route_pos_m"]
    approach_pos = target_pos - 13.0  # within a ~14m/s tick stride
    ctrl, spos = sim._signal_blocking(approach_pos, speed_mps=13.9, dt=1.0)
    assert ctrl is not None
    assert spos == target_pos


def test_vehicle_far_from_any_signal_is_not_blocked():
    sim = Simulator(Bus())
    first_signal_pos = min(cfg["route_pos_m"] for cfg in SIGNALS_REGISTRY.values())
    far_pos = max(0.0, first_signal_pos - 100.0)
    ctrl, _ = sim._signal_blocking(far_pos, speed_mps=13.9, dt=1.0)
    assert ctrl is None
