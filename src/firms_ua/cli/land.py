"""
The `make-land-boundary` command: rebuild `gold/boundary/ukraine_land.geojson` from the silver border and Natural Earth land.
"""

import argparse
import hashlib
from pathlib import Path

import shapely

from firms_ua.common.settings import Settings
from firms_ua.gold.land import LAND_PATH, clip_to_land, land_geojson, read_geometry
from firms_ua.silver.border import BOUNDARY_NAME, BOUNDARY_PATH

_BBOX_MARGIN_DEG = 0.5


def run(args: argparse.Namespace, settings: Settings) -> int:  # noqa: ARG001  (same signature as every command)
    """
    Clip the border polygon to land, write the GeoJSON and print its sha256 (put it in the README and the test).
    """
    admin = read_geometry(BOUNDARY_PATH)
    land = shapely.clip_by_rect(read_geometry(args.land), *shapely.buffer(admin, _BBOX_MARGIN_DEG).bounds)
    note = f"{BOUNDARY_NAME} intersected with Natural Earth ne_10m_land ({args.land_version})"
    data = land_geojson(clip_to_land(admin, land), note).encode()
    args.out.write_bytes(data)
    print(f"wrote {args.out} sha256 {hashlib.sha256(data).hexdigest()}")  # noqa: T201
    return 0


def register(sub: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """
    Add the command to the parser.
    """
    parser = sub.add_parser("make-land-boundary", help="clip the Ukraine border to land for gold target cells")
    parser.add_argument("--land", type=Path, required=True, help="Natural Earth ne_10m_land.geojson (downloaded by hand)")
    parser.add_argument("--land-version", default="commit ace5fed", help="Natural Earth version or commit, for the record")
    parser.add_argument("--out", type=Path, default=LAND_PATH, help=f"output file (default {LAND_PATH})")
    parser.set_defaults(run=run)
