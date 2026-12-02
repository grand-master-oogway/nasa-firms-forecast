"""
The gold grid (target flag, buffer, neighbour lists) and the land boundary file.
"""

import hashlib
import json
from pathlib import Path

import h3.api.basic_int as h3
import polars as pl
import shapely

from firms_ua.datacatalog.gold import GridCells
from firms_ua.gold.grid import RESOLUTION, boundary_version, build_grid, to_r6
from firms_ua.gold.land import LAND_PATH, clip_to_land, default_land
from firms_ua.silver.border import Border, default_border, read_border

LAND_SHA256 = "07e75b7cf5b25379b86b2f55e0c598beac6669b6c42f50bb3238329e7b2656c1"


def border_file(tmp_path: Path, name: str, geometry: shapely.Geometry) -> Border:
    """
    Write a one-feature GeoJSON and read it as a `Border`.
    """
    path = tmp_path / f"{name}.geojson"
    doc = {"type": "FeatureCollection", "features": [{"type": "Feature", "properties": {}, "geometry": shapely.geometry.mapping(geometry)}]}
    path.write_text(json.dumps(doc), encoding="utf-8")
    return read_border(path, name)


def test_land_file_is_the_documented_one() -> None:
    """
    The committed land polygon matches the hash in its README.
    """
    assert hashlib.sha256(LAND_PATH.read_bytes()).hexdigest() == LAND_SHA256


def test_clip_to_land_drops_sea_and_slivers() -> None:
    """
    Sea is cut away and parts under 1 km2 are dropped.
    """
    admin = shapely.box(30.0, 45.0, 31.0, 46.0)
    sliver = shapely.box(30.0, 45.0, 30.001, 45.001)
    land = shapely.union_all([shapely.box(30.0, 45.5, 31.0, 46.5), sliver])
    clipped = clip_to_land(admin, land)
    assert clipped.equals(shapely.box(30.0, 45.5, 31.0, 46.0))


def test_grid_targets_buffer_and_neighbours(tmp_path: Path) -> None:
    """
    Targets are cells on land; the buffer extends the grid outside the border; neighbour lists have H3 sizes.
    """
    admin = border_file(tmp_path, "admin", shapely.box(30.0, 50.0, 30.6, 50.4))
    land = border_file(tmp_path, "land", shapely.box(30.0, 50.0, 30.3, 50.4))
    grid = build_grid(admin, land, buffer_km=5.0)
    GridCells.check(grid)
    assert grid["h3_r6"].is_unique().all()
    targets = grid.filter(pl.col("is_target"))
    assert targets.height > 0
    assert (targets["longitude"] <= 30.3).all()
    assert (grid["longitude"] > 30.6).any()  # buffer cells east of the border
    assert grid.filter(pl.col("border_distance_km") > 0).height > 0
    assert set(grid["ring_1"].list.len().to_list()) == {6}
    assert set(grid["ring_2"].list.len().to_list()) == {12}
    assert set(grid["disk_4"].list.len().to_list()) == {61}
    assert grid["boundary_version"].unique().to_list() == [boundary_version(admin, land, 5.0)]


def test_real_grid_targets_are_on_land() -> None:
    """
    Kyiv is a target; a cell in the open Black Sea inside the territorial sea is not.
    """
    grid = build_grid(default_border(), default_land(), 30.0)
    by_cell = dict(zip(grid["h3_r6"].to_list(), grid["is_target"].to_list(), strict=True))
    assert by_cell[h3.latlng_to_cell(50.45, 30.52, RESOLUTION)] is True
    sea = h3.latlng_to_cell(45.95, 30.55, RESOLUTION)  # about 10 km off the Odesa oblast coast
    assert by_cell.get(sea) is False
    assert 16_500 < sum(by_cell.values()) < 18_000


def test_boundary_version_changes_with_buffer() -> None:
    """
    A different buffer gives a different grid version.
    """
    assert boundary_version(default_border(), default_land(), 30.0) != boundary_version(default_border(), default_land(), 20.0)


def test_to_r6_matches_h3_parent() -> None:
    """
    `to_r6` gives the H3 parent of each cell, in order, repeats included.
    """
    fine = [h3.latlng_to_cell(50.0 + i / 10, 30.0, 7) for i in range(3)]
    cells = pl.Series([fine[0], fine[1], fine[0], fine[2]], dtype=pl.UInt64)
    assert to_r6(cells).to_list() == [h3.cell_to_parent(c, 6) for c in cells.to_list()]
