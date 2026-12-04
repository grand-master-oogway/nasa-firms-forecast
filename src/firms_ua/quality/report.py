"""
Service-level objectives over `serving.pipeline_quality`, and the Markdown report.
"""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import date
from types import MappingProxyType
from typing import Final

import polars as pl


@dataclass(frozen=True, slots=True, kw_only=True)
class Objective:
    """
    One SLO: a measured share (computed from the quality rows) that must reach `target`.
    """

    name: str
    target: float
    measure: Callable[[pl.DataFrame], tuple[float | None, int]]  # (achieved share, number of observations)
    explain: str


# Timeliness is measured for every day, but a day only says something about daily operation once that stage ran live:
# earlier days were built by one-off backfills (gold for 2017 was built in 2026), so their delays measure the backfill.
OPERATIONAL_SINCE: Final = MappingProxyType(
    {
        "nrt_latency_median_h": date(2026, 11, 12),  # first scheduled daily ingestion
        "nrt_latency_p95_h": date(2026, 11, 12),
        "gold_ready_h": date(2026, 12, 2),  # gold_automation started
        "forecast_ready_h": date(2026, 12, 2),  # forecast of the next day, from 2026-12-03
        "forecast_by_deadline": date(2026, 12, 2),
    }
)
NRT_LATENCY_LIMIT_H: Final = 32.0  # one fetch a day at 06:00 UTC: a 00:30 UTC overpass waits about 29.5 h


def operational(rows: pl.DataFrame) -> pl.DataFrame:
    """
    Drop timeliness values of days before their stage ran live (see `OPERATIONAL_SINCE`).
    """
    since = pl.col("metric").replace_strict(dict(OPERATIONAL_SINCE), default=None, return_dtype=pl.Date)
    return rows.filter(since.is_null() | (pl.col("day") >= since))


def _values(rows: pl.DataFrame, metric: str) -> pl.Series:
    return rows.filter(pl.col("metric") == metric)["value"].drop_nulls()


def _mean_flag(metric: str) -> Callable[[pl.DataFrame], tuple[float | None, int]]:
    def measure(rows: pl.DataFrame) -> tuple[float | None, int]:
        values = _values(rows, metric)
        return (float(values.mean()) if values.len() else None, values.len())  # ty: ignore[invalid-argument-type]

    return measure


def _share_at_most(metric: str, limit: float) -> Callable[[pl.DataFrame], tuple[float | None, int]]:
    def measure(rows: pl.DataFrame) -> tuple[float | None, int]:
        values = _values(rows, metric)
        return (float((values <= limit).mean()) if values.len() else None, values.len())  # ty: ignore[invalid-argument-type]

    return measure


def _run_success(rows: pl.DataFrame) -> tuple[float | None, int]:
    total = float(_values(rows, "runs_total").sum())
    failed = float(_values(rows, "runs_failed").sum())
    return (1 - failed / total if total else None, int(total))


OBJECTIVES: Final = (
    Objective(
        name="Satellite-days delivered",
        target=0.98,
        measure=_mean_flag("satellite_delivered"),
        explain="scheduled satellite-days with data (coverage ok or quiet)",
    ),
    Objective(
        name=f"NRT fetched within {NRT_LATENCY_LIMIT_H:.0f} h",
        target=0.95,
        measure=_share_at_most("nrt_latency_p95_h", NRT_LATENCY_LIMIT_H),
        explain=f"satellite-days whose 95th-percentile acquisition-to-fetch time is at most {NRT_LATENCY_LIMIT_H:.0f} h (daily fetch)",
    ),
    Objective(
        name="Gold ready within 12 h",
        target=0.95,
        measure=_share_at_most("gold_ready_h", 12.0),
        explain="days whose gold cell-day exists at most 12 h after the end of the Kyiv day",
    ),
    Objective(
        name="Forecast by 09:00 UTC",
        target=0.95,
        measure=_mean_flag("forecast_by_deadline"),
        explain="days (since the forecast started) whose forecast was issued by 09:00 UTC",
    ),
    Objective(name="Run success", target=0.99, measure=_run_success, explain="Dagster runs that did not fail"),
)


def objectives_table(rows: pl.DataFrame) -> pl.DataFrame:
    """
    Return one row per objective: achieved share, target, observations and whether it is met.
    """
    out = []
    live = operational(rows)
    for objective in OBJECTIVES:
        achieved, n = objective.measure(live)
        out.append(
            {
                "objective": objective.name,
                "achieved": achieved,
                "target": objective.target,
                "observations": n,
                "met": None if achieved is None else achieved >= objective.target,
                "meaning": objective.explain,
            }
        )
    return pl.DataFrame(out, schema_overrides={"achieved": pl.Float64, "met": pl.Boolean})


def yearly_completeness(rows: pl.DataFrame) -> pl.DataFrame:
    """
    Return delivered / scheduled satellite-days and detections per year and satellite.
    """
    flags = rows.filter(pl.col("metric").is_in(["satellite_scheduled", "satellite_delivered", "detections"]))
    wide = flags.pivot(on="metric", index=["day", "scope"], values="value")
    return (
        wide.with_columns(pl.col("day").dt.year().alias("year"))
        .group_by("year", "scope")
        .agg(
            pl.col("satellite_scheduled").sum().cast(pl.Int64).alias("scheduled_days"),
            pl.col("satellite_delivered").sum().cast(pl.Int64).alias("delivered_days"),
            pl.col("detections").sum().cast(pl.Int64).alias("detections"),
        )
        .filter(pl.col("scheduled_days") > 0)
        .with_columns((pl.col("delivered_days") / pl.col("scheduled_days")).round(4).alias("delivered_share"))
        .sort("year", "scope")
    )


def monthly_timeliness(rows: pl.DataFrame) -> pl.DataFrame:
    """
    Return monthly medians and 95th percentiles of the readiness and latency metrics (all satellites pooled).
    """
    metrics = ["nrt_latency_p95_h", "gold_ready_h", "forecast_ready_h"]
    timed = operational(rows).filter(pl.col("metric").is_in(metrics), pl.col("value").is_not_null())
    return (
        timed.with_columns(pl.col("day").dt.truncate("1mo").alias("month"))
        .group_by("month", "metric")
        .agg(
            pl.col("value").median().round(2).alias("median"),
            pl.col("value").quantile(0.95, "nearest").round(2).alias("p95"),
            pl.len().alias("n"),
        )
        .sort("month", "metric")
    )


def _markdown(frame: pl.DataFrame) -> str:
    header = "| " + " | ".join(frame.columns) + " |"
    rule = "|" + "---|" * len(frame.columns)
    body = [
        "| " + " | ".join("" if v is None else (f"{v:.4g}" if isinstance(v, float) else str(v)) for v in row) + " |"
        for row in frame.iter_rows()
    ]
    return "\n".join([header, rule, *body])


def render(rows: pl.DataFrame, first: date, last: date) -> str:
    """
    Return the Markdown report of `[first, last]`.
    """
    recent = rows.filter(pl.col("day").is_between(first, last))
    return (
        "\n\n".join(
            [
                f"# Pipeline quality, {first} to {last}",
                "Measured daily by `ops_pipeline_quality` into `serving.pipeline_quality` (definitions in "
                "`src/firms_ua/quality/metrics.py`), independent of model quality. Generated by `firms-ua quality-report`.",
                "## Service-level objectives",
                _markdown(objectives_table(recent)),
                "## Completeness by year and satellite",
                _markdown(yearly_completeness(recent)),
                "## Timeliness by month (hours, live operation only)",
                "`nrt_latency_p95_h`: per satellite-day, acquisition to our first fetch; `gold_ready_h`: end of the Kyiv day to "
                "gold; `forecast_ready_h`: 00:00 UTC to the issued forecast.",
                _markdown(monthly_timeliness(recent)),
            ]
        )
        + "\n"
    )
