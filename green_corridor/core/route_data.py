"""The demo corridor: a real ~3km road-following polyline in Bengaluru
(CMH Road -> 100 Feet Road, Indiranagar), fetched once from OSRM's public
routing API and baked in here as static reference data, plus 12 signal
junctions placed along it.

Per the design doc (out of scope: "a real routing engine or live traffic
prediction"), the pipeline itself does no routing at runtime for distance/ETA
maths -- all of that in stages/ is still plain arithmetic over a fixed
polyline. What IS supported is picking which real route that polyline is:
if a route_config.json (see ROUTE_CONFIG_PATH below) names a source and
destination, that pair is sent to OSRM once at process startup to fetch its
real road-following points, which replace the Bengaluru default below. This
is the same one-time-lookup pattern the Bengaluru route itself was built
with, just driven by user input instead of hardcoded -- picking a known
route via an existing routing service, not building or running one.
Changing the route requires restarting the process (main.py re-execs itself
after writing a new route_config.json), since this module's globals are
computed once at import time throughout the codebase.
"""
from __future__ import annotations

import json
import ssl
import urllib.error
import urllib.request
from pathlib import Path

import certifi

from .geo import CorridorZoning, Route, offset_perpendicular

_SSL_CONTEXT = ssl.create_default_context(cafile=certifi.where())

ROUTE_CONFIG_PATH = Path(__file__).resolve().parent.parent / "route_config.json"
OSRM_URL = "https://router.project-osrm.org/route/v1/driving/{src_lng},{src_lat};{dst_lng},{dst_lat}?overview=full&geometries=geojson"


def fetch_osrm_route(src_lat: float, src_lng: float, dst_lat: float, dst_lng: float) -> list[tuple[float, float]]:
    """Fetch a real road-following polyline between two points from OSRM's
    public routing API. Raises on any failure -- callers decide the fallback."""
    url = OSRM_URL.format(src_lng=src_lng, src_lat=src_lat, dst_lng=dst_lng, dst_lat=dst_lat)
    with urllib.request.urlopen(url, timeout=10, context=_SSL_CONTEXT) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    if not data.get("routes"):
        raise ValueError(f"OSRM returned no route for ({src_lat},{src_lng}) -> ({dst_lat},{dst_lng})")
    coords = data["routes"][0]["geometry"]["coordinates"]  # [[lng, lat], ...]
    return [(lat, lng) for lng, lat in coords]


def _load_configured_points() -> list[tuple[float, float]] | None:
    if not ROUTE_CONFIG_PATH.exists():
        return None
    try:
        cfg = json.loads(ROUTE_CONFIG_PATH.read_text())
        src, dst = cfg["source"], cfg["destination"]
        return fetch_osrm_route(src["lat"], src["lng"], dst["lat"], dst["lng"])
    except (OSError, KeyError, ValueError, urllib.error.URLError) as exc:
        print(f"[route_data] route_config.json present but failed to load ({exc}); using default Bengaluru route")
        return None


# Real road-following points (lat, lng). Default is OSRM-routed along actual
# Bengaluru streets (CMH Road -> 100 Feet Road) so the ambulance and
# background cars stay on real roads instead of cutting through buildings on
# a synthetic straight line; overridden by route_config.json if present.
_DEFAULT_MAIN_POINTS: list[tuple[float, float]] = [
    (12.978999, 77.603454),
    (12.978712, 77.604315),
    (12.978345, 77.605438),
    (12.978203, 77.605905),
    (12.977955, 77.606628),
    (12.977919, 77.606737),
    (12.977658, 77.607509),
    (12.977605, 77.60768),
    (12.977529, 77.607925),
    (12.977275, 77.608716),
    (12.977196, 77.608925),
    (12.976879, 77.609918),
    (12.97623, 77.611874),
    (12.975727, 77.613386),
    (12.975417, 77.614321),
    (12.97537, 77.614466),
    (12.975203, 77.614415),
    (12.974543, 77.614196),
    (12.974161, 77.61408),
    (12.973839, 77.613978),
    (12.973757, 77.613989),
    (12.973487, 77.615193),
    (12.973379, 77.615654),
    (12.973347, 77.615796),
    (12.973226, 77.616343),
    (12.973163, 77.616608),
    (12.973101, 77.616868),
    (12.97308, 77.616955),
    (12.973033, 77.617149),
    (12.972951, 77.61749),
    (12.972899, 77.617717),
    (12.972763, 77.6183),
    (12.972683, 77.618684),
    (12.972631, 77.619186),
    (12.972641, 77.619343),
    (12.972651, 77.619448),
    (12.972668, 77.619605),
    (12.97277, 77.619993),
    (12.972753, 77.620182),
    (12.972714, 77.620374),
    (12.972735, 77.620587),
    (12.97281, 77.621009),
    (12.972888, 77.621339),
    (12.972963, 77.621555),
    (12.9731, 77.621916),
    (12.973154, 77.622053),
    (12.973411, 77.622601),
    (12.973886, 77.623404),
    (12.974122, 77.623776),
    (12.974241, 77.623983),
    (12.974663, 77.624656),
    (12.974987, 77.625197),
]

MAIN_POINTS: list[tuple[float, float]] = _load_configured_points() or _DEFAULT_MAIN_POINTS

# Signal count scales with route length rather than staying fixed: the
# default ~3km Bengaluru route gets exactly 12 (same as before), and a
# custom source/destination gets proportionally more or fewer signals,
# spaced the same ~every 1/12th of the default route's length, so a longer
# custom route doesn't end up with 12 signals stretched absurdly far apart
# (or a short one with them bunched on top of each other).
_DEFAULT_ROUTE_LENGTH_M = Route(_DEFAULT_MAIN_POINTS).length_m
_DEFAULT_N_SIGNALS = 12
_SIGNAL_SPACING_M = _DEFAULT_ROUTE_LENGTH_M / _DEFAULT_N_SIGNALS

MAIN_ROUTE = Route(MAIN_POINTS)
N_SIGNALS = max(1, round(MAIN_ROUTE.length_m / _SIGNAL_SPACING_M))
OPPOSITE_ROUTE = Route(list(reversed(MAIN_POINTS)))

LANE_WIDTH_M = 3.5
LANE_CENTERS_M = (LANE_WIDTH_M / 2, LANE_WIDTH_M * 1.5)
LANE_BOUNDARIES_M = (0.0, LANE_WIDTH_M, LANE_WIDTH_M * 2)

# Lateral offsets are measured to the right of each direction's travel
# heading. Reversing the route naturally places opposite traffic on the
# other side of the road.
MAIN_LANE_BOUNDARIES = [
    MAIN_ROUTE.offset_points(offset) for offset in LANE_BOUNDARIES_M
]
OPPOSITE_LANE_BOUNDARIES = [
    OPPOSITE_ROUTE.offset_points(offset) for offset in LANE_BOUNDARIES_M[1:]
]


def _signal_id(i: int) -> str:
    return f"S{i + 1:02d}"


# Evenly space 12 signal junctions along the real route, leaving a little
# room at each end so the ambulance starts and ends between signals.
_margin = MAIN_ROUTE.length_m * 0.03
_usable = MAIN_ROUTE.length_m - 2 * _margin
_main_boundaries = [
    _margin + _usable * (i + 1) / N_SIGNALS for i in range(N_SIGNALS)
]

MAIN_ZONING = CorridorZoning(_main_boundaries, prefix="seg")
MAIN_SEGMENT_IDS = MAIN_ZONING.ids
AMBULANCE_ROUTE_SEGMENTS = list(MAIN_SEGMENT_IDS)

# The opposite carriageway shares the same physical signals; project each
# signal's real location onto the reversed polyline to get zone boundaries
# for traffic travelling the other way.
_signal_latlng = [MAIN_ROUTE.point_at(pos) for pos in _main_boundaries]
_opposite_boundaries = [OPPOSITE_ROUTE.project(lat, lng).route_pos_m for lat, lng in _signal_latlng]
OPPOSITE_ZONING = CorridorZoning(_opposite_boundaries, prefix="seg-opp")

SIGNALS_REGISTRY: dict[str, dict] = {}
SIDE_ROUTES: dict[str, Route] = {}
SIDE_SEGMENT_IDS: list[str] = []
SIDE_STREET_HALF_LEN_M = 45.0

for i in range(N_SIGNALS):
    lat, lng = _signal_latlng[i]
    sid = _signal_id(i)
    SIGNALS_REGISTRY[sid] = {
        "signal_id": sid,
        "lat": lat,
        "lng": lng,
        "route_pos_m": _main_boundaries[i],
        "approaches": {
            "main_through": {"segment_id": MAIN_SEGMENT_IDS[i], "direction": "main"},
        },
        "min_green_s": 10,
        "max_extension_s": 15,
        "clearance_s": 5,
        "cycle_s": 60,
        "main_green_s": 30,
        "yellow_s": 3,
        "all_red_s": 2,
        "cross_green_s": 25,
    }

    # A short cross-street spur through each junction, perpendicular to the
    # main corridor, purely so S4 has genuine "cars on side streets" to
    # correctly ignore (doc 7.4: "Cars on side streets are not alerted").
    heading = MAIN_ROUTE.route_heading_at(_main_boundaries[i])
    side_a = offset_perpendicular(lat, lng, heading, -SIDE_STREET_HALF_LEN_M)
    side_b = offset_perpendicular(lat, lng, heading, SIDE_STREET_HALF_LEN_M)
    side_sid = f"side-{i:02d}"
    SIDE_ROUTES[side_sid] = Route([side_a, (lat, lng), side_b])
    SIDE_SEGMENT_IDS.append(side_sid)
