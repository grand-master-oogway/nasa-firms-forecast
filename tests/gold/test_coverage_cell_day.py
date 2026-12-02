"""
Satellite coverage classes and cell-day aggregation by Kyiv day.
"""

from datetime import UTC, date, datetime, timedelta

import h3.api.basic_int as h3
import polars as pl
import pytest

from firms_ua.common.sources import default_catalog, source_for
from firms_ua.datacatalog.gold import CellDay, SatelliteDayCoverage
from firms_ua.gold import cell_day, coverage
from firms_ua.silver.labels import DAYNIGHT, SATELLITE
from firms_ua.silver.parse import KYIV_TZ

CATALOG = default_catalog()
DAY = date(2024, 7, 10)


def logged_all(day: date) -> set[tuple[str, date]]:
    """
    Every (source, UTC day) a Kyiv day needs, logged ok.
    """
    return {pair for sat in CATALOG.values() for pair in coverage.required_days(sat, day)}


def status(frame: pl.DataFrame, satellite: str) -> tuple[str | None, str | None]:
    """
    Return (status, gap_reason) of a satellite.
    """
    row = frame.filter(pl.col("satellite") == satellite).row(0, named=True)
    return row["status"], row["gap_reason"]


@pytest.mark.parametrize(
    ("counts", "expected"),
    [
        ({"snpp": 5, "noaa20": 3, "noaa21": 4}, ("ok", None)),
        ({"snpp": 5, "noaa20": 0, "noaa21": 49}, ("quiet", None)),
        ({"snpp": 5, "noaa20": 0, "noaa21": 50}, ("gap", "threshold")),
    ],
)
def test_status_from_rows_and_threshold(counts: dict[str, int], expected: tuple[str, str | None]) -> None:
    """
    Ok with rows; quiet when nobody saw much; gap when another satellite saw >= 50.
    """
    frame = coverage.classify_day(DAY, counts, logged_all(DAY), CATALOG, "run")
    SatelliteDayCoverage.check(frame)
    assert status(frame, "noaa20") == expected


def test_gap_from_the_log_needs_both_utc_days() -> None:
    """
    A missing log entry for UTC D-1 (the night pass of Kyiv D) is a gap even when rows exist.
    """
    logged = logged_all(DAY) - {(source_for(CATALOG["noaa20"], DAY - timedelta(days=1)), DAY - timedelta(days=1))}
    frame = coverage.classify_day(DAY, {"snpp": 5, "noaa20": 3, "noaa21": 4}, logged, CATALOG, "run")
    assert status(frame, "noaa20") == ("gap", "log")
    assert status(frame, "snpp") == ("ok", None)


def test_schedule_follows_the_catalog() -> None:
    """
    NOAA-21 starts on 2023-03-01; S-NPP ends after 2026-11-02; NOAA-20 starts on 2018-04-01.
    """
    assert coverage.scheduled(CATALOG, date(2023, 2, 28)) == ["noaa20", "snpp"]
    assert coverage.scheduled(CATALOG, date(2023, 3, 1)) == ["noaa20", "noaa21", "snpp"]
    assert coverage.scheduled(CATALOG, date(2026, 11, 3)) == ["noaa20", "noaa21"]
    assert coverage.scheduled(CATALOG, date(2018, 3, 31)) == ["snpp"]
    # The first NOAA-20 day needs no UTC day before it.
    assert coverage.required_days(CATALOG["noaa20"], date(2018, 4, 1)) == [("VIIRS_NOAA20_SP", date(2018, 4, 1))]


def test_unscheduled_satellite_has_no_status() -> None:
    """
    A satellite out of operation gets a row with scheduled false and a null status.
    """
    day = date(2020, 7, 10)
    frame = coverage.classify_day(day, {"snpp": 2, "noaa20": 3}, logged_all(day), CATALOG, "run")
    assert frame.filter(pl.col("satellite") == "noaa21").row(0, named=True)["scheduled"] is False
    assert status(frame, "noaa21") == (None, None)


def test_day_missing_only_when_every_scheduled_satellite_is_in_gap() -> None:
    """
    Availability counts scheduled satellites minus gaps; a day is missing when none is left.
    """
    partial = coverage.classify_day(DAY, {"snpp": 60}, logged_all(DAY), CATALOG, "run")
    none = coverage.classify_day(DAY + timedelta(days=1), {}, set(), CATALOG, "run")
    quiet = coverage.classify_day(DAY + timedelta(days=2), {}, logged_all(DAY + timedelta(days=2)), CATALOG, "run")
    out = coverage.daily_availability(pl.concat([partial, none, quiet]))
    assert out["n_sat_scheduled"].to_list() == [3, 3, 3]
    assert out["n_sat_available"].to_list() == [1, 0, 3]
    assert out["is_missing"].to_list() == [False, True, False]


def silver(*rows: dict[str, object]) -> pl.DataFrame:
    """
    Silver-like rows with the columns gold reads; `acq_time` (UTC) gives `acq_date_kyiv`.
    """
    defaults: dict[str, object] = {
        "is_preferred": True,
        "satellite": "noaa20",
        "lat": 50.45,
        "lon": 30.52,
        "type": 0,
        "is_persistent_hotspot": False,
        "daynight": "night",
        "frp": 2.0,
    }
    full = [{**defaults, **r} for r in rows]
    frame = pl.DataFrame(
        {
            "acq_time": [r["acq_time"] for r in full],
            "is_preferred": [r["is_preferred"] for r in full],
            "satellite": pl.Series([r["satellite"] for r in full], dtype=SATELLITE),
            "h3_r7": pl.Series([h3.latlng_to_cell(r["lat"], r["lon"], 7) for r in full], dtype=pl.UInt64),
            "type": pl.Series([r["type"] for r in full], dtype=pl.Int8),
            "is_persistent_hotspot": [r["is_persistent_hotspot"] for r in full],
            "daynight": pl.Series([r["daynight"] for r in full], dtype=DAYNIGHT),
            "frp": pl.Series([r["frp"] for r in full], dtype=pl.Float32),
        }
    )
    return frame.with_columns(pl.col("acq_time").dt.convert_time_zone(KYIV_TZ).dt.date().alias("acq_date_kyiv"))


def utc(*args: int) -> datetime:
    """
    A UTC datetime.
    """
    return datetime(*args, tzinfo=UTC)


def test_night_pass_before_utc_midnight_belongs_to_the_next_kyiv_day() -> None:
    """
    23:30 UTC on July 9 is 02:30 Kyiv on July 10 (summer); 21:30 UTC in January is 23:30 Kyiv, the same day.
    """
    rows = silver({"acq_time": utc(2024, 7, 9, 23, 30)}, {"acq_time": utc(2024, 7, 9, 11, 0)}, {"acq_time": utc(2024, 1, 9, 21, 30)})
    assert cell_day.kyiv_day_rows(rows, date(2024, 7, 10)).height == 1
    assert cell_day.kyiv_day_rows(rows, date(2024, 7, 9)).height == 1
    assert cell_day.kyiv_day_rows(rows, date(2024, 1, 9)).height == 1


def test_aggregate_counts_static_satellites_and_drops_non_preferred() -> None:
    """
    Static = type 2 or persistent hotspot (NRT type is null); non-preferred rows do not count.
    """
    t = utc(2024, 7, 10, 10, 0)
    rows = silver(
        {"acq_time": t, "type": 2, "daynight": "day"},
        {"acq_time": t, "is_persistent_hotspot": True, "type": None, "satellite": "noaa21"},
        {"acq_time": t, "type": None, "satellite": "snpp"},
        {"acq_time": t},
        {"acq_time": t, "is_preferred": False},
        {"acq_time": t, "lat": 48.0, "lon": 35.0, "frp": 9.0},
    )
    day_rows = cell_day.kyiv_day_rows(rows, DAY)
    out = cell_day.aggregate(day_rows, DAY, "run")
    CellDay.check(out)
    kyiv = out.filter(pl.col("h3_r6") == h3.latlng_to_cell(50.45, 30.52, 6)).row(0, named=True)
    assert (kyiv["n_detections"], kyiv["n_static"], kyiv["n_other"]) == (4, 2, 2)
    assert (kyiv["n_snpp"], kyiv["n_noaa20"], kyiv["n_noaa21"], kyiv["n_night"]) == (1, 2, 1, 3)
    assert out["n_detections"].sum() == 5
    assert out.filter(pl.col("frp_max") == 9.0).height == 1
    assert cell_day.satellite_counts(day_rows) == {"noaa20": 3, "noaa21": 1, "snpp": 1}


def test_aggregate_of_an_empty_day() -> None:
    """
    A day without rows gives an empty, valid frame.
    """
    out = cell_day.aggregate(cell_day.kyiv_day_rows(silver({"acq_time": utc(2024, 7, 1, 10)}), DAY), DAY, "run")
    CellDay.check(out)
    assert out.height == 0
