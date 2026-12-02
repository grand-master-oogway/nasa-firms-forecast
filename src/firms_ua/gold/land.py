"""
The land part of the Ukraine border polygon: gold forecasts only cells whose centroid is on land.

The silver border (geoBoundaries ADM0) includes the 12 nmi territorial sea. Clipping it with Natural Earth 10 m land gives
the target area; sea cells stay in the grid as neighbours (see `boundary/README.md`).
"""

import json
from functools import cache
from pathlib import Path
from typing import Any, Final

import shapely

from firms_ua.silver.border import Border, read_border

LAND_PATH: Final = Path(__file__).parent / "boundary" / "ukraine_land.geojson"
LAND_NAME: Final = "geoBoundaries gbOpen UKR ADM0 (simplified) clipped to Natural Earth 10m land (commit ace5fed)"
# Drop slivers left by the two coastlines not matching (km2).
MIN_PART_KM2: Final = 1.0
_DEG2_PER_KM2_AT_48N: Final = 1 / (111.32 * 74.5)  # rough, only to size the sliver filter in lon/lat degrees


def clip_to_land(admin: shapely.Geometry, land: shapely.Geometry) -> shapely.Geometry:
    """
    Intersect the border polygon with land (both lon/lat) and drop parts smaller than `MIN_PART_KM2`.
    """
    clipped = shapely.intersection(admin, land)
    parts = [p for p in shapely.get_parts(clipped) if isinstance(p, shapely.Polygon)]
    kept = [p for p in parts if p.area >= MIN_PART_KM2 * _DEG2_PER_KM2_AT_48N]
    return shapely.union_all(kept)


def read_geometry(path: Path) -> shapely.Geometry:
    """
    Read every feature of a GeoJSON file (lon/lat) as one geometry.
    """
    features = json.loads(path.read_text(encoding="utf-8"))["features"]
    return shapely.union_all([shapely.geometry.shape(f["geometry"]) for f in features])


def land_geojson(geometry: shapely.Geometry, source_note: str) -> str:
    """
    Return a one-feature GeoJSON document (CRS84) with 6-decimal coordinates (about 0.1 m).
    """
    rounded = shapely.set_precision(geometry, 1e-6)
    doc: dict[str, Any] = {
        "type": "FeatureCollection",
        "name": "ukraine_land",
        "crs": {"type": "name", "properties": {"name": "urn:ogc:def:crs:OGC:1.3:CRS84"}},
        "features": [{"type": "Feature", "properties": {"source": source_note}, "geometry": shapely.geometry.mapping(rounded)}],
    }
    return json.dumps(doc, separators=(",", ":")) + "\n"


@cache
def default_land() -> Border:
    """
    Return the land polygon (loaded once per process), projected like the silver border.
    """
    return read_border(LAND_PATH, LAND_NAME)
