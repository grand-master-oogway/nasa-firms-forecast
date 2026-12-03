"""
Small gold inputs for tests: a few real H3 r6 cells around Kyiv, coverage and cell-day rows built inline.
"""

from collections.abc import Iterable, Mapping
from datetime import date, timedelta

import h3.api.basic_int as h3
import polars as pl

from firms_ua.common.sources import default_catalog
from firms_ua.datacatalog.gold import CellDay, GridCells, Norm, SatelliteDayCoverage
from firms_ua.gold.coverage import scheduled
from firms_ua.gold.norm import WEEKS
from firms_ua.gold.panel import PanelInputs
from firms_ua.silver.labels import SATELLITES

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


def cell_days(counts: Mapping[tuple[int, date], int | tuple[int, int]], satellite: str = "noaa20") -> pl.DataFrame:
    """
    Build `CellDay` rows from `{(cell, day): n}` or `{(cell, day): (n, n_static)}`; all detections by one satellite.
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
                **{f"n_{s}": n if s == satellite else 0 for s in SATELLITES},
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


def coverage_rows(avail: pl.DataFrame, gaps: Mapping[date, Iterable[str]] | None = None) -> pl.DataFrame:
    """
    Build `SatelliteDayCoverage` rows matching `avail`.

    Scheduled satellites are ok, all are in gap on missing days, and the satellites in `gaps[day]` in gap on other days.
    """
    catalog = default_catalog()
    extra = {d: set(names) for d, names in (gaps or {}).items()}
    rows = []
    for day, is_missing in avail.select("acq_date_kyiv", "is_missing").iter_rows():
        on = set(scheduled(catalog, day))
        for name in sorted(catalog):
            status = None if name not in on else "gap" if is_missing or name in extra.get(day, set()) else "ok"
            rows.append(
                {
                    "satellite": name,
                    "scheduled": name in on,
                    "status": status,
                    "gap_reason": None,
                    "n_detections": 0,
                    "run_id": "test",
                    "acq_date_kyiv": day,
                }
            )
    return pl.DataFrame(rows, schema=SatelliteDayCoverage.polars_schema())


def norm_frame(cells: Iterable[int], lam: float | Mapping[str, float] = 0.01, version: str = "test") -> pl.DataFrame:
    """
    Build `Norm` rows with a constant norm per satellite (`lam` for all, or `{satellite: lam}`), every week.
    """
    rates = lam if isinstance(lam, Mapping) else dict.fromkeys(SATELLITES, lam)
    rows = [
        {
            "satellite": s,
            "h3_r6": c,
            "week_of_year": w,
            "lambda_raw": rates.get(s, 0.01),
            "lambda_shrunk": rates.get(s, 0.01),
            "n_obs_days": 100,
            "n_years": 4,
            "static_cell": False,
            "dispersion": 0.0,
            "run_id": "test",
            "method_version": version,
        }
        for s in SATELLITES
        for c in cells
        for w in range(1, WEEKS + 1)
    ]
    return pl.DataFrame(rows, schema=Norm.polars_schema())


def inputs(
    grid: pl.DataFrame,
    cells: pl.DataFrame,
    avail: pl.DataFrame,
    *,
    lam: float | Mapping[str, float] = 0.01,
    gaps: Mapping[date, Iterable[str]] | None = None,
) -> PanelInputs:
    """
    Panel inputs with the default satellite catalog, coverage matching `avail` and a constant norm (`lam`).
    """
    return PanelInputs(
        grid=grid,
        cell_day=cells,
        availability=avail,
        coverage=coverage_rows(avail, gaps),
        norm=norm_frame(grid["h3_r6"].to_list(), lam),
        catalog=default_catalog(),
    )
