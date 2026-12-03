"""
The gold grid: every H3 r6 cell of Ukraine plus a buffer strip, its target flag and its neighbour lists.
"""

import hashlib
from collections.abc import Iterable
from typing import Final

import h3.api.basic_int as h3
import numpy as np
import polars as pl
import shapely
from pyproj import Transformer

from firms_ua.silver.border import METRIC_CRS, Border, locate

RESOLUTION: Final = 6
# Added to silver's buffer so that the cell of every silver point (up to half a cell, about 3.7 km, beyond its centroid)
# is in the grid.
GRID_MARGIN_KM: Final = 5.0
_M_PER_KM: Final = 1000.0


def _to_lonlat(geometry: shapely.Geometry) -> shapely.Geometry:
    transformer = Transformer.from_crs(METRIC_CRS, "EPSG:4326", always_xy=True)
    return shapely.transform(geometry, lambda xy: np.column_stack(transformer.transform(xy[:, 0], xy[:, 1])))


def boundary_version(admin: Border, land: Border, buffer_km: float) -> str:
    """
    Return a short id of the polygons and buffer the grid is built from (changes whenever the grid would).
    """
    text = f"{admin.sha256}|{land.sha256}|{buffer_km + GRID_MARGIN_KM:g}|r{RESOLUTION}"
    return hashlib.sha256(text.encode()).hexdigest()[:12]


def _sorted_cells(cells: Iterable[int]) -> list[int]:
    return sorted(int(c) for c in cells)


def build_grid(admin: Border, land: Border, buffer_km: float) -> pl.DataFrame:
    """
    Build the grid table: cells whose centroid lies within `buffer_km` (+ margin) of the border polygon.

    Args:
        admin: Border polygon (silver's, territorial sea included).
        land: The same border clipped to land; a cell is a target when its centroid is on it.
        buffer_km: Silver's border buffer.

    Returns:
        Frame with the `GridCells` columns, sorted by cell.
    """
    area = _to_lonlat(shapely.buffer(admin.polygon, (buffer_km + GRID_MARGIN_KM) * _M_PER_KM))
    cells = _sorted_cells(h3.geo_to_cells(area, RESOLUTION))
    centers = [h3.cell_to_latlng(c) for c in cells]
    frame = pl.DataFrame(
        {
            "h3_r6": cells,
            "latitude": [lat for lat, _ in centers],
            "longitude": [lon for _, lon in centers],
        },
        schema={"h3_r6": pl.UInt64, "latitude": pl.Float64, "longitude": pl.Float64},
    )
    in_land = locate(frame, land)["in_ukraine"]
    distance = locate(frame, admin)["border_distance_km"]
    lists = pl.List(pl.UInt64)
    return frame.with_columns(
        in_land.alias("is_target"),
        distance.alias("border_distance_km"),
        pl.Series("ring_1", [_sorted_cells(h3.grid_ring(c, 1)) for c in cells], dtype=lists),
        pl.Series("ring_2", [_sorted_cells(h3.grid_ring(c, 2)) for c in cells], dtype=lists),
        pl.Series("disk_4", [_sorted_cells(h3.grid_disk(c, 4)) for c in cells], dtype=lists),
        pl.lit(boundary_version(admin, land, buffer_km)).alias("boundary_version"),
    )


def to_r6(cells: pl.Series) -> pl.Series:
    """
    Map H3 cells of a finer resolution (UInt64) to their r6 parents; each distinct cell is converted once.
    """
    unique = cells.unique().drop_nulls()
    parents = pl.DataFrame(
        {"cell": unique, "h3_r6": pl.Series([h3.cell_to_parent(int(c), RESOLUTION) for c in unique.to_list()], dtype=pl.UInt64)}
    )
    joined = pl.DataFrame({"cell": cells}).join(parents, on="cell", how="left", maintain_order="left")
    return joined["h3_r6"]
