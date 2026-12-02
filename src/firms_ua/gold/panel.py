"""
The forecasting panel: one row per target cell and forecast date D, features from days up to D-1, targets for D-1+h.

Leakage rule: a feature row of D reads only days <= D-1 (the as-of day `e = D-1`). The only target-day input is the
satellite schedule, which is known in advance. A day without coverage (missing, or not complete yet) gives null values,
never zeros: lags of such days are null, rolling sums and means use the days that have data.

The panel is built one forecast month at a time over a dense cell x day frame (target cells only) that spans the longest
lookback (365 days) before the month and the longest horizon after it; neighbour counts come from the sparse active
cell-days of the whole grid, buffer cells included.
"""

import math
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Final

import polars as pl

from firms_ua.common.errors import DataError
from firms_ua.common.sources import Satellite
from firms_ua.datacatalog.gold import HORIZONS, Features
from firms_ua.gold.coverage import scheduled

LAGS: Final = (1, 2, 3, 7, 14)
WINDOWS: Final = (7, 28)
STATIC_WINDOWS: Final = (90, 365)
NEIGHBOURHOODS: Final = ("ring_1", "ring_2", "disk_4")
LOOKBACK_DAYS: Final = max(STATIC_WINDOWS)
# No activity in D-365..D-1 (the lookback every build sees, so a one-day and a one-month build agree).
DAYS_SINCE_CAP: Final = LOOKBACK_DAYS
# 28 days of war history before the first forecast.
FIRST_FORECAST_DATE: Final = date(2022, 3, 24)
FEATURE_SPEC_VERSION: Final = 1

KEYS: Final = ("h3_r6", "forecast_date")
TARGETS: Final = tuple(f"y_bin_h{h}" for h in HORIZONS) + tuple(f"y_count_h{h}" for h in HORIZONS)
_PARTITIONS: Final = ("snapshot", "forecast_month")
FEATURES: Final = tuple(c for c in Features.column_names() if c not in (*KEYS, *TARGETS, *_PARTITIONS))
_DAY: Final = "day"


@dataclass(frozen=True, slots=True, kw_only=True)
class PanelInputs:
    """
    Everything the panel reads, already loaded.

    Attributes:
        grid: `GridCells` rows.
        cell_day: `CellDay` rows (at least `h3_r6`, `acq_date_kyiv`, `n_detections`, `n_static`, `n_other`).
        availability: `coverage.daily_availability` rows; a day absent here is treated as missing.
        catalog: Satellites by name (the schedule of target days).
    """

    grid: pl.DataFrame
    cell_day: pl.DataFrame
    availability: pl.DataFrame
    catalog: Mapping[str, Satellite]

    def until(self, last_day: date) -> PanelInputs:
        """
        Return the inputs cut after `last_day` (what was known at the end of that day; used by the leakage probe).
        """
        return PanelInputs(
            grid=self.grid,
            cell_day=self.cell_day.filter(pl.col("acq_date_kyiv") <= last_day),
            availability=self.availability.filter(pl.col("acq_date_kyiv") <= last_day),
            catalog=self.catalog,
        )


def _day_range(first: date, last: date) -> pl.Series:
    return pl.date_range(first, last, interval="1d", eager=True).alias(_DAY)


def _days_info(inputs: PanelInputs, first: date, last: date) -> pl.DataFrame:
    """
    One row per day of `[first, last]`: `is_missing` (true when the day has no coverage row) and `n_sat_available`.
    """
    known = inputs.availability.select(pl.col("acq_date_kyiv").alias(_DAY), "n_sat_available", pl.col("is_missing").alias("_missing"))
    return (
        _day_range(first, last)
        .to_frame()
        .join(known, on=_DAY, how="left")
        .with_columns(pl.col("_missing").fill_null(value=True).alias("is_missing"))
        .with_columns(pl.when(~pl.col("is_missing")).then(pl.col("n_sat_available")).alias("n_sat_available"))
        .drop("_missing")
    )


def _neighbour_counts(inputs: PanelInputs, first: date, last: date) -> pl.DataFrame:
    """
    Active neighbours (non-static detections) and their detections per target cell and day, for each neighbourhood.

    Neighbourhoods are symmetric (b is in a's ring if and only if a is in b's), so each active cell's own lists say
    which cells count it as a neighbour. The cell itself is excluded from `disk_4`.
    """
    active = inputs.cell_day.filter(pl.col("acq_date_kyiv").is_between(first, last) & (pl.col("n_other") > 0)).select(
        pl.col("h3_r6").alias("source"), pl.col("acq_date_kyiv").alias(_DAY), pl.col("n_other").cast(pl.Int64)
    )
    lists = inputs.grid.select(pl.col("h3_r6").alias("source"), *NEIGHBOURHOODS)
    joined = active.join(lists, on="source", how="inner")
    frames = []
    for hood in NEIGHBOURHOODS:
        name = hood.replace("_", "")
        exploded = joined.select("source", _DAY, "n_other", pl.col(hood).alias("h3_r6")).explode("h3_r6")
        if hood == "disk_4":
            exploded = exploded.filter(pl.col("h3_r6") != pl.col("source"))
        frames.append(
            exploded.group_by("h3_r6", _DAY).agg(
                pl.len().cast(pl.Int64).alias(f"{name}_active"), pl.col("n_other").sum().alias(f"{name}_n_other")
            )
        )
    out = frames[0]
    for frame in frames[1:]:
        out = out.join(frame, on=["h3_r6", _DAY], how="full", coalesce=True)
    return out


def _dense(inputs: PanelInputs, days: pl.DataFrame, first: date, last: date) -> pl.DataFrame:
    """
    Target cells x days with counts (zero on covered days without detections, null on missing days), sorted.
    """
    targets = inputs.grid.filter(pl.col("is_target")).select("h3_r6").sort("h3_r6")
    counts = inputs.cell_day.filter(pl.col("acq_date_kyiv").is_between(first, last)).select(
        "h3_r6",
        pl.col("acq_date_kyiv").alias(_DAY),
        pl.col("n_detections").cast(pl.Int64),
        pl.col("n_static").cast(pl.Int64),
        pl.col("n_other").cast(pl.Int64),
    )
    neighbours = _neighbour_counts(inputs, first, last)
    value_cols = ["n_detections", "n_static", "n_other", *(c for c in neighbours.columns if c not in ("h3_r6", _DAY))]
    frame = (
        targets.join(days.select(_DAY, "is_missing"), how="cross")
        .join(counts, on=["h3_r6", _DAY], how="left")
        .join(neighbours, on=["h3_r6", _DAY], how="left")
        .with_columns(pl.when(~pl.col("is_missing")).then(pl.col(c).fill_null(0)).alias(c) for c in value_cols)
        .with_columns((pl.col("n_detections") > 0).cast(pl.Int64).alias("y_bin"))
        .sort("h3_r6", _DAY)
    )
    return frame


def _cell_features(frame: pl.DataFrame) -> pl.DataFrame:
    """
    Per-cell history features as of each day `e` (the row's own day is D-1).
    """
    by = "h3_r6"

    def lag(col: str, k: int) -> pl.Expr:
        return pl.col(col).shift(k - 1).over(by)

    def rolling_sum(col: str, n: int) -> pl.Expr:
        return pl.col(col).rolling_sum(n, min_samples=1).over(by)

    last_active = pl.when(pl.col("y_bin") == 1).then(pl.col(_DAY)).forward_fill().over(by)
    exprs: list[pl.Expr] = [
        *(lag("y_bin", k).alias(f"y_bin_lag{k}") for k in LAGS),
        *(lag("n_other", k).alias(f"n_other_lag{k}") for k in LAGS),
        *(rolling_sum("n_other", n).alias(f"n_other_sum{n}") for n in WINDOWS),
        *(rolling_sum("y_bin", n).alias(f"active_days{n}") for n in WINDOWS),
        (pl.col(_DAY) - last_active).dt.total_days().fill_null(DAYS_SINCE_CAP).clip(upper_bound=DAYS_SINCE_CAP).alias("days_since_active"),
        pl.col("n_static").alias("n_static_lag1"),
        *(pl.col("n_static").rolling_mean(n, min_samples=1).over(by).alias(f"n_static_mean{n}") for n in STATIC_WINDOWS),
    ]
    for hood in NEIGHBOURHOODS:
        name = hood.replace("_", "")
        exprs += [
            pl.col(f"{name}_active").alias(f"{name}_active_lag1"),
            pl.col(f"{name}_n_other").alias(f"{name}_n_other_lag1"),
            rolling_sum(f"{name}_active", 7).alias(f"{name}_active_sum7"),
            rolling_sum(f"{name}_n_other", 7).alias(f"{name}_n_other_sum7"),
        ]
    targets = [
        expr
        for h in HORIZONS
        for expr in (
            (pl.col("n_detections").shift(-h).over(by) > 0).alias(f"y_bin_h{h}"),
            pl.col("n_detections").shift(-h).over(by).alias(f"y_count_h{h}"),
        )
    ]
    return frame.with_columns(*exprs, *targets)


def _day_features(days: pl.DataFrame, catalog: Mapping[str, Satellite]) -> pl.DataFrame:
    """
    Day-level features as of each day `e`: coverage of past days, schedule of target days, calendar of D = e + 1.
    """
    forecast = pl.col(_DAY) + timedelta(days=1)
    doy = 2 * math.pi * forecast.dt.ordinal_day() / 365.25
    schedule = [
        pl.col(_DAY)
        .map_elements(lambda e, h=h: len(scheduled(catalog, e + timedelta(days=h))), return_dtype=pl.Int64)
        .alias(f"n_sat_scheduled_h{h}")
        for h in HORIZONS
    ]
    return days.select(
        _DAY,
        pl.col("n_sat_available").alias("n_sat_available_lag1"),
        pl.col("n_sat_available").rolling_mean(7, min_samples=1).alias("n_sat_available_mean7"),
        *schedule,
        forecast.dt.weekday().alias("day_of_week"),
        doy.sin().alias("doy_sin"),
        doy.cos().alias("doy_cos"),
    )


def build_panel(inputs: PanelInputs, first_forecast: date, last_forecast: date) -> pl.DataFrame:
    """
    Build the panel rows of forecast dates `[first_forecast, last_forecast]` (typically one month).

    Returns:
        Frame with `KEYS`, `FEATURES` and `TARGETS` in the `Features` dtypes (no partition columns), sorted by key.
    """
    first_e, last_e = first_forecast - timedelta(days=1), last_forecast - timedelta(days=1)
    first_day = first_e - timedelta(days=LOOKBACK_DAYS - 1)
    last_day = last_e + timedelta(days=max(HORIZONS))
    days = _days_info(inputs, first_day, last_day)
    frame = _cell_features(_dense(inputs, days, first_day, last_day))
    frame = frame.join(_day_features(days, inputs.catalog), on=_DAY, how="left")
    schema = Features.polars_schema()
    return (
        frame.filter(pl.col(_DAY).is_between(first_e, last_e))
        .with_columns((pl.col(_DAY) + timedelta(days=1)).alias("forecast_date"))
        .select(*KEYS, *FEATURES, *TARGETS)
        .cast({c: schema[c] for c in (*KEYS, *FEATURES, *TARGETS)})
        .sort(*KEYS)
    )


def require_contiguous(availability: pl.DataFrame, first: date, last: date) -> None:
    """
    Fail unless coverage holds every Kyiv day of `[first, last]` (a gold partition that was never built is not a zero).

    Raises:
        DataError: Listing the first absent days.
    """
    have = set(availability["acq_date_kyiv"].to_list())
    absent = [d for d in _day_range(first, last).to_list() if d not in have]
    if absent:
        msg = f"gold coverage lacks {len(absent)} days in {first}..{last}, first: {absent[:10]}; build those partitions first"
        raise DataError(msg)
