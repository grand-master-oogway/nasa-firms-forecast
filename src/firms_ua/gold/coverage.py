"""
Satellite coverage per Kyiv day: which satellites were scheduled and which delivered data.

A Kyiv day D spans UTC days D-1 (from 21:00/22:00 UTC, the night pass) and D. A scheduled satellite is:

- `gap` (reason `log`) when bronze has no successful log entry for one of those UTC days (a failed or absent response);
- `ok` when it has preferred detections that Kyiv day;
- `gap` (reason `threshold`) when it has none while another satellite has `threshold` or more;
- `quiet` otherwise (nothing burned that it could see).

A day is missing for every cell when no scheduled satellite is available (all in gap): its targets and lags are null.
"""

from collections.abc import Collection, Mapping
from datetime import date, timedelta
from typing import Final

import polars as pl

from firms_ua.common.sources import Satellite, covers, source_for
from firms_ua.datacatalog.gold import SatelliteDayCoverage
from firms_ua.ingestion.log import DayKey

# From the EDA: only 10 days fell between "nothing anywhere" and "another satellite has >= 50 detections".
GAP_THRESHOLD: Final = 50


def scheduled(catalog: Mapping[str, Satellite], day: date) -> list[str]:
    """
    Return the satellites in operation on `day`, sorted (known in advance, so usable for target days).
    """
    return sorted(name for name, sat in catalog.items() if covers(sat, day))


def required_days(satellite: Satellite, day: date) -> list[DayKey]:
    """
    Return the `(source, UTC day)` pairs bronze must hold for Kyiv day `day` (UTC days the satellite does not cover are skipped).
    """
    pairs = ((source_for(satellite, d), d) for d in (day - timedelta(days=1), day))
    return [(source, d) for source, d in pairs if source is not None]


def classify_day(
    day: date,
    counts: Mapping[str, int],
    logged: Collection[DayKey],
    catalog: Mapping[str, Satellite],
    run_id: str,
    threshold: int = GAP_THRESHOLD,
) -> pl.DataFrame:
    """
    Build the coverage rows of one Kyiv day (one per satellite in the catalog).

    Args:
        day: Kyiv day.
        counts: Preferred detections per satellite that Kyiv day (absent: zero).
        logged: `(source, UTC day)` pairs logged ok for the bronze stage.
        catalog: Satellites by name.
        run_id: Lineage.
        threshold: Detections of another satellite above which an empty satellite counts as a gap.

    Returns:
        Frame with the `SatelliteDayCoverage` columns.
    """
    on = set(scheduled(catalog, day))
    rows = []
    for name in sorted(catalog):
        n = counts.get(name, 0)
        others = max((counts.get(o, 0) for o in on if o != name), default=0)
        status: str | None
        reason: str | None = None
        if name not in on:
            status = None
        elif any(pair not in logged for pair in required_days(catalog[name], day)):
            status, reason = "gap", "log"
        elif n > 0:
            status = "ok"
        elif others >= threshold:
            status, reason = "gap", "threshold"
        else:
            status = "quiet"
        rows.append({"satellite": name, "scheduled": name in on, "status": status, "gap_reason": reason, "n_detections": n})
    schema = SatelliteDayCoverage.polars_schema()
    return pl.DataFrame(
        rows, schema={c: schema[c] for c in ("satellite", "scheduled", "status", "gap_reason", "n_detections")}
    ).with_columns(pl.lit(run_id).alias("run_id"), pl.lit(day).alias("acq_date_kyiv"))


def daily_availability(coverage: pl.DataFrame) -> pl.DataFrame:
    """
    Reduce coverage to one row per Kyiv day: `n_sat_scheduled`, `n_sat_available` (scheduled minus gaps), `is_missing`.
    """
    return (
        coverage.group_by("acq_date_kyiv")
        .agg(
            pl.col("scheduled").sum().cast(pl.Int32).alias("n_sat_scheduled"),
            (pl.col("scheduled") & (pl.col("status") != "gap")).sum().cast(pl.Int32).alias("n_sat_available"),
        )
        .with_columns((pl.col("n_sat_available") == 0).alias("is_missing"))
        .sort("acq_date_kyiv")
    )
