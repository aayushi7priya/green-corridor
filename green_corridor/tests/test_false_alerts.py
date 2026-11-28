from green_corridor.core.route_data import AMBULANCE_ROUTE_SEGMENTS
from green_corridor.stages.s5_metrics import is_false_alert

ON_PATH_SEGMENT = AMBULANCE_ROUTE_SEGMENTS[0]


def test_legitimate_alert_is_not_flagged():
    value = {"state": "ALERTED", "segment_id": ON_PATH_SEGMENT, "distance_m": 150.0}
    assert is_false_alert(value) is False


def test_alert_on_unrelated_segment_is_flagged():
    value = {"state": "ALERTED", "segment_id": "seg-opp-05", "distance_m": 150.0}
    assert is_false_alert(value) is True


def test_alert_behind_the_ambulance_is_flagged():
    value = {"state": "ALERTED", "segment_id": ON_PATH_SEGMENT, "distance_m": -20.0}
    assert is_false_alert(value) is True


def test_cleared_state_is_never_flagged():
    value = {"state": "CLEARED", "segment_id": "seg-opp-05", "distance_m": -20.0}
    assert is_false_alert(value) is False
