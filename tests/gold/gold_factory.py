"""
Small gold inputs for tests: a few real H3 r6 cells around Kyiv, coverage and cell-day rows built inline.
"""

from collections.abc import Iterable, Mapping
from datetime import date, timedelta

import h3.api.basic_int as h3
import polars as pl

from firms_ua.common.sources import default_catalog
from firms_ua.datacatalog.gold import CellDay, GridCells
from firms_ua.gold.panel import PanelInputs

CENTER = h3.latlng_to_cell(50.45, 30.52, 6)


def grid_frame(targets: Iterable[int], buffer: Iterable[int] = (), version: str = "test") -> pl.DataFrame:
    """
    Build `GridCells` rows for the given target and buffer cells, with real neighbour lists.
    """
    rows = [(c, True) for c in targets] + [(c, False) for c in buffer]
    cells = [c for c, _ in rows]
    lists = pl.List(pl.UInt64)
    return pl.DataFrame(
        {
            "h3_r6": cells,
            "latitude": [h3.cell_to_latlng(c)[0] for c in cells],
            "longitude": [h3.cell_to_latlng(c)[1] for c in cells],
            "is_target": [t for _, t in rows],
            "border_distance_km": [0.0] * len(rows),
            "ring_1": pl.Series([sorted(h3.grid_ring(c, 1)) for c in cells], dtype=lists),
            "ring_2": pl.Series([sorted(h3.grid_ring(c, 2)) for c in cells], dtype=lists),
            "disk_4": pl.Series([sorted(h3.grid_disk(c, 4)) for c in cells], dtype=lists),
            "boundary_version": [version] * len(rows),
        },
        schema=GridCells.polars_schema(),
    )


def cell_days(counts: Mapping[tuple[int, date], int | tuple[int, int]]) -> pl.DataFrame:
    """
    Build `CellDay` rows from `{(cell, day): n}` or `{(cell, day): (n, n_static)}`; one satellite (noaa20).
    """
    rows = []
    for (cell, day), value in counts.items():
        n, static = value if isinstance(value, tuple) else (value, 0)
        rows.append(
            {
                "h3_r6": cell,
                "n_detections": n,
                "n_static": static,
                "n_other": n - static,
                "n_snpp": 0,
                "n_noaa20": n,
                "n_noaa21": 0,
                "n_night": 0,
                "frp_sum": 1.0 * n,
                "frp_max": 1.0,
                "run_id": "test",
                "acq_date_kyiv": day,
            }
        )
    return pl.DataFrame(rows, schema=CellDay.polars_schema())


def availability(first: date, last: date, missing: Iterable[date] = (), n_available: int = 3) -> pl.DataFrame:
    """
    Daily availability for `[first, last]`, with `missing` days having no satellite available.
    """
    gone = set(missing)
    days = [first + timedelta(days=i) for i in range((last - first).days + 1)]
    return pl.DataFrame(
        {
            "acq_date_kyiv": days,
            "n_sat_scheduled": [3] * len(days),
            "n_sat_available": [0 if d in gone else n_available for d in days],
            "is_missing": [d in gone for d in days],
        },
        schema={"acq_date_kyiv": pl.Date, "n_sat_scheduled": pl.Int32, "n_sat_available": pl.Int32, "is_missing": pl.Boolean},
    )


def inputs(grid: pl.DataFrame, cells: pl.DataFrame, avail: pl.DataFrame) -> PanelInputs:
    """
    Panel inputs with the default satellite catalog.
    """
    return PanelInputs(grid=grid, cell_day=cells, availability=avail, catalog=default_catalog())
