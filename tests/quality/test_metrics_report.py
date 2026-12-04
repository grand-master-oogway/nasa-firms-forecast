"""
Daily quality metrics and the objectives built from them.
"""

from datetime import UTC, date, datetime

import polars as pl
import pytest

from firms_ua.quality import metrics, report

DAY = date(2026, 12, 3)


def coverage() -> pl.DataFrame:
    """
    noaa20 in a gap, noaa21 ok, snpp not scheduled.
    """
    return pl.DataFrame(
        {
            "satellite": ["noaa20", "noaa21", "snpp"],
            "scheduled": [True, True, False],
            "status": ["gap", "ok", None],
            "n_detections": [1, 5, 0],
        }
    )


def silver() -> pl.DataFrame:
    """
    Two NRT detections fetched 6 h and 18 h after acquisition, and one preferred SP detection.
    """
    t0 = datetime(2026, 12, 3, 0, tzinfo=UTC)
    return pl.DataFrame(
        {
            "satellite": ["noaa21", "noaa21", "noaa20"],
            "product": ["nrt", "nrt", "sp"],
            "is_preferred": [True, True, True],
            "in_ukraine": [True, True, True],
            "acq_time": [t0, t0, t0],
            "fetched_at": [datetime(2026, 12, 3, 6, tzinfo=UTC), datetime(2026, 12, 3, 18, tzinfo=UTC), datetime(2026, 12, 4, tzinfo=UTC)],
        }
    )


def value(rows: pl.DataFrame, metric: str, scope: str = "all") -> float | None:
    """
    Pick one value.
    """
    return rows.filter(pl.col("metric") == metric, pl.col("scope") == scope)["value"].item()


def test_completeness_counts_only_scheduled_satellites() -> None:
    """
    A gap is 0, ok is 1, and an unscheduled satellite has no delivered flag.
    """
    rows = metrics.completeness(coverage())
    assert value(rows, "satellite_delivered", "noaa20") == 0.0
    assert value(rows, "satellite_delivered", "noaa21") == 1.0
    assert value(rows, "satellite_delivered", "snpp") is None
    assert value(rows, "detections", "noaa21") == 5.0


def test_freshness_latency_and_sp_share() -> None:
    """
    NRT latency median 12 h and p95 18 h; one of three preferred detections is SP.
    """
    rows = metrics.freshness(silver())
    assert value(rows, "nrt_latency_median_h", "noaa21") == pytest.approx(12.0)
    assert value(rows, "nrt_latency_p95_h", "noaa21") == pytest.approx(18.0)
    assert value(rows, "sp_share") == pytest.approx(1 / 3)


def test_timeliness_deadline_and_missing_forecast() -> None:
    """
    Gold 7 h after the end of the Kyiv day (22:00 UTC); a forecast at 07:00 UTC is on time; a missing one is late.
    """
    times = metrics.DagsterTimes(
        gold_first=datetime(2026, 12, 4, 5, tzinfo=UTC),
        forecast_first=datetime(2026, 12, 4, 7, tzinfo=UTC),
        forecast_expected=True,
        runs_total=10,
        runs_failed=1,
    )
    rows = metrics.timeliness(DAY, times)
    assert value(rows, "gold_ready_h") == pytest.approx(7.0)
    assert value(rows, "forecast_ready_h") == pytest.approx(7.0)
    assert value(rows, "forecast_by_deadline") == 1.0
    missing = metrics.timeliness(
        DAY, metrics.DagsterTimes(gold_first=None, forecast_first=None, forecast_expected=True, runs_total=0, runs_failed=0)
    )
    assert value(missing, "forecast_by_deadline") == 0.0
    assert value(missing, "gold_ready_h") is None
    before = metrics.timeliness(
        DAY, metrics.DagsterTimes(gold_first=None, forecast_first=None, forecast_expected=False, runs_total=0, runs_failed=0)
    )
    assert value(before, "forecast_by_deadline") is None


def test_objectives_and_report() -> None:
    """
    One day: half the scheduled satellite-days delivered (objective missed), run success 90%, the report renders.
    """
    times = metrics.DagsterTimes(
        gold_first=datetime(2026, 12, 4, 5, tzinfo=UTC),
        forecast_first=datetime(2026, 12, 4, 7, tzinfo=UTC),
        forecast_expected=True,
        runs_total=10,
        runs_failed=1,
    )
    rows = pl.concat([metrics.completeness(coverage()), metrics.freshness(silver()), metrics.timeliness(DAY, times)]).with_columns(
        pl.lit(DAY).alias("day")
    )
    table = report.objectives_table(rows)
    delivered = table.filter(pl.col("objective") == "Satellite-days delivered").row(0, named=True)
    assert delivered["achieved"] == pytest.approx(0.5)
    assert delivered["met"] is False
    assert table.filter(pl.col("objective") == "Run success")["achieved"].item() == pytest.approx(0.9)
    text = report.render(rows, DAY, DAY)
    assert "## Service-level objectives" in text
    assert "| 2026 | noaa20 |" in text


def test_timeliness_before_live_operation_is_ignored() -> None:
    """
    A backfilled day (gold built years later) does not count against the gold objective; a live day does.
    """
    rows = pl.DataFrame(
        {
            "day": [date(2017, 1, 1), date(2026, 12, 3)],
            "metric": ["gold_ready_h", "gold_ready_h"],
            "scope": ["all", "all"],
            "value": [86000.0, 8.0],
            "unit": ["hours", "hours"],
        }
    )
    gold = report.objectives_table(rows).filter(pl.col("objective") == "Gold ready within 12 h").row(0, named=True)
    assert gold["observations"] == 1
    assert gold["achieved"] == pytest.approx(1.0)
