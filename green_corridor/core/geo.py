"""Plain geo functions: haversine distance and polyline projection.

No Kafka/async code in here by design (doc section 5) so it is trivially
unit-testable and portable.
"""
from __future__ import annotations

import math
from dataclasses import dataclass

EARTH_RADIUS_M = 6_371_000.0


def haversine_m(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lng2 - lng1)
    a = math.sin(dphi / 2) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2) ** 2
    return 2 * EARTH_RADIUS_M * math.asin(min(1.0, math.sqrt(a)))


def bearing_deg(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dlambda = math.radians(lng2 - lng1)
    y = math.sin(dlambda) * math.cos(phi2)
    x = math.cos(phi1) * math.sin(phi2) - math.sin(phi1) * math.cos(phi2) * math.cos(dlambda)
    return (math.degrees(math.atan2(y, x)) + 360) % 360


def heading_diff(a: float, b: float) -> float:
    """Smallest absolute difference between two headings in degrees, 0-180."""
    d = abs(a - b) % 360
    return min(d, 360 - d)


def offset_perpendicular(lat: float, lng: float, heading_deg: float, meters: float) -> tuple[float, float]:
    """Shift a point sideways (perpendicular to heading) by `meters`.

    Used to visibly move an alerted car's rendered position toward the
    shoulder, per doc 7.4's "move left" alert -- the simulated car reacts
    by slowing and moving aside.
    """
    perp_rad = math.radians(heading_deg + 90)
    dlat = (meters * math.cos(perp_rad)) / 111_320.0
    dlng = (meters * math.sin(perp_rad)) / (111_320.0 * math.cos(math.radians(lat)) or 1)
    return lat + dlat, lng + dlng


@dataclass
class ProjectedPoint:
    route_pos_m: float
    distance_off_route_m: float
    segment_index: int


class Route:
    """A polyline of (lat, lng) points with cumulative distance along it.

    Each point also carries a segment_id (the road segment between it and
    the next point), matching the design doc's segment-ID based matching
    (a stand-in for real map matching).
    """

    def __init__(self, points: list[tuple[float, float]], segment_ids: list[str] | None = None):
        if segment_ids is None:
            # fine-grained per-polyline-edge ids, used only for heading/
            # projection bookkeeping. Corridor-level matching (which cars
            # count as "on the ambulance's route") uses CorridorZoning
            # instead, since a real street polyline has far more vertices
            # than there are signals.
            segment_ids = [f"link-{i:04d}" for i in range(len(points) - 1)]
        if len(segment_ids) != len(points) - 1:
            raise ValueError("segment_ids must have len(points) - 1 entries")
        self.points = points
        self.segment_ids = segment_ids
        self._cum = [0.0]
        for i in range(1, len(points)):
            d = haversine_m(*points[i - 1], *points[i])
            self._cum.append(self._cum[-1] + d)

    @property
    def length_m(self) -> float:
        return self._cum[-1]

    def segment_route_pos(self, segment_id: str) -> float | None:
        """Route position (metres) at the start of a given segment."""
        try:
            idx = self.segment_ids.index(segment_id)
        except ValueError:
            return None
        return self._cum[idx]

    def remaining_segments(self, route_pos_m: float) -> list[str]:
        idx = self._segment_at(route_pos_m)
        return self.segment_ids[idx:]

    def _segment_at(self, route_pos_m: float) -> int:
        for i in range(len(self._cum) - 1):
            if self._cum[i] <= route_pos_m <= self._cum[i + 1]:
                return i
        return max(0, len(self.segment_ids) - 1)

    def project(self, lat: float, lng: float) -> ProjectedPoint:
        """Project a point onto the polyline; nearest-segment approximation."""
        best = None
        for i in range(len(self.points) - 1):
            lat1, lng1 = self.points[i]
            lat2, lng2 = self.points[i + 1]
            seg_len = self._cum[i + 1] - self._cum[i]
            if seg_len <= 0:
                t = 0.0
            else:
                # project in a local equirectangular approx (fine at city scale)
                vx, vy = (lng2 - lng1), (lat2 - lat1)
                wx, wy = (lng - lng1), (lat - lat1)
                denom = vx * vx + vy * vy
                t = 0.0 if denom == 0 else max(0.0, min(1.0, (wx * vx + wy * vy) / denom))
            proj_lat = lat1 + t * (lat2 - lat1)
            proj_lng = lng1 + t * (lng2 - lng1)
            off = haversine_m(lat, lng, proj_lat, proj_lng)
            route_pos = self._cum[i] + t * seg_len
            if best is None or off < best.distance_off_route_m:
                best = ProjectedPoint(route_pos_m=route_pos, distance_off_route_m=off, segment_index=i)
        assert best is not None
        return best

    def segment_id_at(self, route_pos_m: float) -> str:
        return self.segment_ids[self._segment_at(route_pos_m)]

    def route_heading_at(self, route_pos_m: float) -> float:
        i = self._segment_at(route_pos_m)
        lat1, lng1 = self.points[i]
        lat2, lng2 = self.points[min(i + 1, len(self.points) - 1)]
        return bearing_deg(lat1, lng1, lat2, lng2)

    def point_at(self, route_pos_m: float) -> tuple[float, float]:
        """Lat/lng of the point `route_pos_m` metres along this polyline."""
        route_pos_m = max(0.0, min(self.length_m, route_pos_m))
        i = self._segment_at(route_pos_m)
        lat1, lng1 = self.points[i]
        lat2, lng2 = self.points[min(i + 1, len(self.points) - 1)]
        seg_len = self._cum[i + 1] - self._cum[i] or 1.0
        t = (route_pos_m - self._cum[i]) / seg_len
        return (lat1 + t * (lat2 - lat1), lng1 + t * (lng2 - lng1))

    def offset_point_at(self, route_pos_m: float, meters: float) -> tuple[float, float]:
        """Return a point shifted sideways from the route by `meters`.

        The heading is estimated across a short window so lateral offsets
        remain smooth at the polyline's closely spaced vertices.
        """
        lat, lng = self.point_at(route_pos_m)
        window_m = 8.0
        before = self.point_at(route_pos_m - window_m)
        after = self.point_at(route_pos_m + window_m)
        if before == after:
            heading = self.route_heading_at(route_pos_m)
        else:
            heading = bearing_deg(*before, *after)
        return offset_perpendicular(lat, lng, heading, meters)

    def offset_points(self, meters: float, spacing_m: float = 10.0) -> list[tuple[float, float]]:
        """Sample a laterally offset version of the route for map rendering."""
        count = max(1, math.ceil(self.length_m / spacing_m))
        return [
            self.offset_point_at(self.length_m * i / count, meters)
            for i in range(count + 1)
        ]


class CorridorZoning:
    """Maps a route position to one of N coarse "zones" bounded by signal
    junctions, independent of how many fine polyline vertices the real
    street geometry has. Zone i covers (boundaries[i-1], boundaries[i]],
    with the signal for zone i sitting at boundaries[i] -- i.e. a vehicle
    is "in" the segment approaching the signal that ends it.
    """

    def __init__(self, boundaries_m: list[float], prefix: str):
        self.boundaries = sorted(boundaries_m)
        self.prefix = prefix

    @property
    def ids(self) -> list[str]:
        return [f"{self.prefix}-{i:02d}" for i in range(len(self.boundaries))]

    def zone_id(self, route_pos_m: float) -> str:
        for i, b in enumerate(self.boundaries):
            if route_pos_m <= b:
                return f"{self.prefix}-{i:02d}"
        return f"{self.prefix}-{len(self.boundaries) - 1:02d}"
