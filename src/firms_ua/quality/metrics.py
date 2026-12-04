"""
Daily pipeline-quality metrics as rows of `serving.pipeline_quality` (pure functions; I/O is in the Dagster asset).

| metric | scope | unit | meaning |
|---|---|---|---|
| `satellite_scheduled` | satellite | flag | the satellite was expected to deliver that day |
| `satellite_delivered` | satellite | flag | scheduled and delivered (coverage ok or quiet); null when not scheduled |
| `detections` | satellite | count | detections in Ukraine that day (gold coverage) |
| `sp_share` | all | share | share of the day's preferred detections from Standard Processing (the rest is NRT) |
| `nrt_latency_median_h`, `nrt_latency_p95_h` | satellite | hours | from acquisition to our first fetch of the NRT detection |
| `gold_ready_h` | all | hours | from the end of the Kyiv day to the first gold cell-day of it |
| `forecast_ready_h` | all | hours | from 00:00 UTC on the next day to the forecast issued that day |
| `forecast_by_deadline` | all | flag | that forecast was issued by 09:00 UTC (0 if missing); null before the forecast started |
| `runs_total`, `runs_failed` | all | count | Dagster runs created that UTC day, and how many failed |
"""

from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from typing import Final
from zoneinfo import ZoneInfo

import polars as pl

KYIV: Final = ZoneInfo("Europe/Kyiv")
FORECAST_DEADLINE: Final = time(9, 0)
DELIVERED: Final = ("ok", "quiet")
SCHEMA: Final = {"metric": pl.String, "scope": pl.String, "value": pl.Float64, "unit": pl.String}


@dataclass(frozen=True, slots=True, kw_only=True)
class DagsterTimes:
    """
    What Dagster recorded for a day: first materializations and the day's runs.
    """

    gold_first: datetime | None
    forecast_first: datetime | None
    forecast_expected: bool  # the daily forecast was running for the next day: a missing one counts as late
    runs_total: int
    runs_failed: int


def _rows(rows: list[tuple[str, str, float | None, str]]) -> pl.DataFrame:
    return pl.DataFrame(rows, schema=SCHEMA, orient="row")


def completeness(coverage: pl.DataFrame) -> pl.DataFrame:
    """
    Scheduled, delivered and detections per satellite from one day of `gold.satellite_day_coverage`.
    """
    rows: list[tuple[str, str, float | None, str]] = []
    for row in coverage.sort("satellite").iter_rows(named=True):
        satellite = str(row["satellite"])
        scheduled = bool(row["scheduled"])
        rows.append(("satellite_scheduled", satellite, float(scheduled), "flag"))
        rows.append(("satellite_delivered", satellite, float(row["status"] in DELIVERED) if scheduled else None, "flag"))
        rows.append(("detections", satellite, float(row["n_detections"]), "count"))
    return _rows(rows)


def freshness(silver: pl.DataFrame) -> pl.DataFrame:
    """
    SP share and NRT fetch latency from one day of silver (columns satellite, product, is_preferred, in_ukraine, acq_time, fetched_at).
    """
    rows: list[tuple[str, str, float | None, str]] = []
    preferred = silver.filter(pl.col("is_preferred") & pl.col("in_ukraine"))
    share = None if preferred.is_empty() else float((preferred["product"].cast(pl.String) == "sp").mean())  # ty: ignore[invalid-argument-type]
    rows.append(("sp_share", "all", share, "share"))
    nrt = silver.filter(pl.col("product").cast(pl.String) == "nrt").with_columns(
        ((pl.col("fetched_at") - pl.col("acq_time")).dt.total_seconds() / 3600).alias("latency_h")
    )
    stats = nrt.group_by(pl.col("satellite").cast(pl.String)).agg(
        pl.col("latency_h").median().alias("median"), pl.col("latency_h").quantile(0.95, "nearest").alias("p95")
    )
    for row in stats.sort("satellite").iter_rows(named=True):
        rows.append(("nrt_latency_median_h", row["satellite"], row["median"], "hours"))
        rows.append(("nrt_latency_p95_h", row["satellite"], row["p95"], "hours"))
    return _rows(rows)


def _hours(later: datetime | None, start: datetime) -> float | None:
    return None if later is None else (later - start).total_seconds() / 3600


def timeliness(day: date, times: DagsterTimes) -> pl.DataFrame:
    """
    Gold and forecast readiness of `day`, and the day's runs.
    """
    end_of_kyiv_day = datetime.combine(day + timedelta(days=1), time(0), tzinfo=KYIV).astimezone(UTC)
    next_midnight = datetime.combine(day + timedelta(days=1), time(0), tzinfo=UTC)
    deadline = datetime.combine(day + timedelta(days=1), FORECAST_DEADLINE, tzinfo=UTC)
    on_time = float(times.forecast_first is not None and times.forecast_first <= deadline) if times.forecast_expected else None
    return _rows(
        [
            ("gold_ready_h", "all", _hours(times.gold_first, end_of_kyiv_day), "hours"),
            ("forecast_ready_h", "all", _hours(times.forecast_first, next_midnight), "hours"),
            ("forecast_by_deadline", "all", on_time, "flag"),
            ("runs_total", "all", float(times.runs_total), "count"),
            ("runs_failed", "all", float(times.runs_failed), "count"),
        ]
    )
