"""
The `norm-check` command: leave-one-year-out check of the pre-war norm variants, read-only (see `gold/norm_check.py`).
"""

import argparse
import logging
from pathlib import Path
from typing import Final

import polars as pl

from firms_ua.common.settings import Settings
from firms_ua.datacatalog.gold import CellDay, GridCells, SatelliteDayCoverage
from firms_ua.gold import norm, norm_check
from firms_ua.gold.grid import boundary_version
from firms_ua.gold.land import default_land
from firms_ua.silver.border import default_border
from firms_ua.storage.factory import open_storage

logger = logging.getLogger(__name__)
DEFAULT_OUT: Final = Path("docs/norm_check.csv")
DEFAULT_SHRINK: Final = (10.0, 30.0, 90.0)


def run(args: argparse.Namespace, settings: Settings) -> int:
    """
    Read the norm period from gold, run every variant x shrinkage, write the full results and print the summaries.
    """
    gold = open_storage(settings.storage_root, "gold", settings.gcp_project)
    version = boundary_version(default_border(), default_land(), settings.border_buffer_km)
    grid = GridCells.scan_dataset(gold).filter(pl.col("boundary_version") == version).collect()
    period = pl.col("acq_date_kyiv").is_between(norm.NORM_FIRST, norm.NORM_LAST)
    coverage = SatelliteDayCoverage.scan_dataset(gold).filter(period).select("satellite", "status", "acq_date_kyiv").collect()
    columns = ("h3_r6", "acq_date_kyiv", "n_static", "n_snpp", "n_noaa20", "n_noaa21")
    cell_day = CellDay.scan_dataset(gold).filter(period).select(columns).collect()
    logger.info("norm-check: %d grid cells, %d coverage rows, %d cell-days", grid.height, coverage.height, cell_day.height)
    methods = [norm.NormMethod(variant=v, shrink_days=k) for v in norm.Variant for k in args.shrink]
    results = norm_check.leave_one_year_out(coverage, cell_day, grid, methods)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    results.write_csv(args.out)
    with pl.Config(tbl_rows=200, tbl_cols=20, fmt_str_lengths=60):
        for by in (("method_version",), ("method_version", "year"), ("method_version", "cell_class"), ("method_version", "month")):
            print(norm_check.summarize(results, by))  # noqa: T201
    print(f"wrote {args.out}")  # noqa: T201
    return 0


def register(sub: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """
    Add the command to the parser.
    """
    parser = sub.add_parser("norm-check", help="leave-one-year-out check of the pre-war norm variants (read-only)")
    parser.add_argument("--shrink", type=float, nargs="+", default=list(DEFAULT_SHRINK), help="shrinkage constants k (days)")
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT, help=f"CSV of all results (default {DEFAULT_OUT})")
    parser.set_defaults(run=run)
