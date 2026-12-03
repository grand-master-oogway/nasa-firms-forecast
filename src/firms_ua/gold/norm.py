"""
The pre-war norm: how many detections a satellite records in a cell on an ordinary observed day of a given week.

For satellite s, cell c and week w (1..52), the raw rate is the detections of s in c over the observed days of s in weeks
w-2..w+2 of 2018-01-01..2022-02-23, divided by the number of those days. An observed day has coverage status ok or
quiet; gap days are left out of both the count and the denominator, so a missing day is never read as a quiet one.

Two variants of the raw rate:

- `pooled`: all window days of all years together (one mean);
- `median`: one rate per year (years with at least `MIN_YEAR_DAYS` observed days), then the median across years, so a
  single extreme year (2020: the Chornobyl zone and Zhytomyr fires) cannot set the norm.

The raw rate of a cell is shrunk towards its neighbourhood: `(raw * days + k * disk) / (days + k)`, where `disk` is the
mean raw rate of the grid cells of its `disk_4` (itself included) plus half a detection spread over the whole disk.
That half detection keeps every norm above zero, so a detection in a cell and neighbourhood that never had one is
unusual, not infinitely so.

NOAA-21 started in 2023 and has no pre-war days; its norm copies NOAA-20 (same instrument and orbit, half an orbit apart).

Excess: a count `n` is above the norm when `n > q`, where `q` is the 95th percentile of a count with mean lambda, the
sum of the norms of the satellites that delivered data that day. The count is negative binomial with variance
`lambda + alpha * lambda^2`, one dispersion `alpha` per cell class fitted on the norm period: `static` cells (a
static-source detection in the period: industrial sites, flares) vary far more than a Poisson count, `other` cells
less so. Alpha is cross-fitted (each year against a norm without it), so it includes year-to-year swings.

For small lambda the percentile is 0, so in quiet cells any detection is an excess and `y_excess` equals `y_bin`; the
two differ in active and static cells.
"""

import math
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
from enum import StrEnum
from functools import cache
from typing import Final

import numpy as np
import polars as pl

from firms_ua.common.errors import DataError
from firms_ua.datacatalog.gold import Norm
from firms_ua.silver.labels import SATELLITES

NORM_FIRST: Final = date(2018, 1, 1)
NORM_LAST: Final = date(2022, 2, 23)
WEEKS: Final = 52
HALF_WINDOW_WEEKS: Final = 2
OBSERVED: Final = ("ok", "quiet")
# Satellites with pre-war data; the others copy one of them.
NORM_SATELLITES: Final = ("snpp", "noaa20")
COPIES: Final = (("noaa21", "noaa20"),)
# Chosen by the leave-one-year-out check (docs/norm.md): the only setting within the gate for every year and class.
DEFAULT_SHRINK_DAYS: Final = 30.0
# Half a detection over the whole disk: keeps the norm > 0 where nothing was ever seen.
PSEUDO_COUNT: Final = 0.5
# A year enters the median only with this many observed days in the 5-week window (partial years are noisy).
MIN_YEAR_DAYS: Final = 14
EXCESS_QUANTILE: Final = 0.95
# Bump when the computation changes without a change of the parameters below.
ALGORITHM_VERSION: Final = 3
# exp(-lambda) underflows above ~745; norms are a few detections per day at most.
_MAX_TAIL_LAMBDA: Final = 700.0
_BISECTION_STEPS: Final = 60
_DAY: Final = "acq_date_kyiv"
_COUNT_COLUMNS: Final = tuple(f"n_{s}" for s in SATELLITES)


class Variant(StrEnum):
    """
    How the raw rate combines the years.
    """

    POOLED = "pooled"
    MEDIAN = "median"


@dataclass(frozen=True, slots=True, kw_only=True)
class NormMethod:
    """
    Everything that defines a norm; `version` names its partition and enters the snapshot id.
    """

    variant: Variant = Variant.POOLED
    shrink_days: float = DEFAULT_SHRINK_DAYS
    first: date = NORM_FIRST
    last: date = NORM_LAST

    @property
    def version(self) -> str:
        """
        Return the partition name, for example `pooled-k30-20180101-20220223-a1`.
        """
        return f"{self.variant}-k{self.shrink_days:g}-{self.first:%Y%m%d}-{self.last:%Y%m%d}-a{ALGORITHM_VERSION}"


# The method the panel uses (chosen with `firms-ua norm-check`, see docs/norm.md).
DEFAULT_METHOD: Final = NormMethod()


def week_of_year(day: pl.Expr) -> pl.Expr:
    """
    Return the week of the year 1..52 of a date expression: `(day of year - 1) // 7 + 1`, the last days in week 52.

    Day-of-year weeks, not ISO weeks: the same week number always covers the same calendar days.
    """
    return ((day.dt.ordinal_day() - 1) // 7 + 1).clip(upper_bound=WEEKS).cast(pl.UInt8)


def observed_days(coverage: pl.DataFrame, first: date, last: date) -> pl.DataFrame:
    """
    Return the observed `(satellite, acq_date_kyiv)` pairs of `[first, last]` (status ok or quiet), satellite as string.
    """
    return (
        coverage.filter(pl.col(_DAY).is_between(first, last) & pl.col("status").cast(pl.String).is_in(OBSERVED))
        .select(pl.col("satellite").cast(pl.String), _DAY)
        .unique()
    )


def window_weeks(days: pl.DataFrame) -> pl.DataFrame:
    """
    Expand each day to the weeks whose window (w-2..w+2, wrapping 52 -> 1) contains it.

    Adds `week_of_year` (the target week) and `year`: the year of the target week, so the December days in the window of
    week 1 belong to the next year's January, as they should for a per-year rate.
    """
    raw = pl.col("_own") + pl.col("_offset")
    return (
        days.with_columns(
            week_of_year(pl.col(_DAY)).cast(pl.Int32).alias("_own"),
            pl.int_ranges(-HALF_WINDOW_WEEKS, HALF_WINDOW_WEEKS + 1).alias("_offset"),
        )
        .explode("_offset")
        .with_columns(
            pl.when(raw < 1).then(raw + WEEKS).when(raw > WEEKS).then(raw - WEEKS).otherwise(raw).cast(pl.UInt8).alias("week_of_year"),
            (pl.col(_DAY).dt.year() + pl.when(raw < 1).then(-1).when(raw > WEEKS).then(1).otherwise(0)).alias("year"),
        )
        .drop("_own", "_offset")
    )


def satellite_counts(cell_day: pl.DataFrame) -> pl.DataFrame:
    """
    Return the non-zero per-satellite counts of cell-days: `h3_r6`, `satellite` (string), `acq_date_kyiv`, `n`.
    """
    return (
        cell_day.select("h3_r6", _DAY, *_COUNT_COLUMNS)
        .unpivot(index=["h3_r6", _DAY], on=list(_COUNT_COLUMNS), variable_name="satellite", value_name="n")
        .filter(pl.col("n") > 0)
        .with_columns(pl.col("satellite").str.strip_prefix("n_"), pl.col("n").cast(pl.Int64))
    )


def _per_year(counts: pl.DataFrame, observed: pl.DataFrame) -> tuple[pl.DataFrame, pl.DataFrame]:
    """
    Return the observed days per `(satellite, week, year)` and the detections per `(satellite, h3_r6, week, year)`.
    """
    windows = window_weeks(observed)
    days = windows.group_by("satellite", "week_of_year", "year").agg(pl.len().cast(pl.Int64).alias("days"))
    detections = (
        counts.join(windows, on=["satellite", _DAY], how="inner")
        .group_by("satellite", "h3_r6", "week_of_year", "year")
        .agg(pl.col("n").sum().alias("n"))
    )
    return days, detections


def raw_rates(counts: pl.DataFrame, observed: pl.DataFrame, cells: pl.DataFrame, variant: Variant) -> pl.DataFrame:
    """
    Return the raw rate of every cell of `cells`, satellite and week with observed days.

    Args:
        counts: `satellite_counts` rows of the norm period.
        observed: `observed_days` of the norm period.
        cells: One `h3_r6` column: the cells to cover (cells without detections get a rate of 0).
        variant: Pooled mean or median of yearly rates.

    Returns:
        `satellite`, `h3_r6`, `week_of_year`, `lambda_raw` (Float64), `n_obs_days`, `n_years`.
    """
    days, detections = _per_year(counts, observed)
    support = days.group_by("satellite", "week_of_year").agg(
        pl.col("days").sum().alias("n_obs_days"), pl.col("year").n_unique().cast(pl.Int64).alias("n_years")
    )
    if variant is Variant.POOLED:
        rates = (
            detections.group_by("satellite", "h3_r6", "week_of_year")
            .agg(pl.col("n").sum())
            .join(support, on=["satellite", "week_of_year"])
            .select("satellite", "h3_r6", "week_of_year", (pl.col("n") / pl.col("n_obs_days")).alias("lambda_raw"))
        )
    else:
        years = days.filter(pl.col("days") >= MIN_YEAR_DAYS)
        active = detections.select("satellite", "h3_r6", "week_of_year").unique()
        rates = (
            active.join(years, on=["satellite", "week_of_year"])
            .join(detections, on=["satellite", "h3_r6", "week_of_year", "year"], how="left")
            .with_columns((pl.col("n").fill_null(0) / pl.col("days")).alias("rate"))
            .group_by("satellite", "h3_r6", "week_of_year")
            .agg(pl.col("rate").median().alias("lambda_raw"))
        )
    return (
        cells.select("h3_r6")
        .join(support, how="cross")
        .join(rates, on=["satellite", "h3_r6", "week_of_year"], how="left")
        .with_columns(pl.col("lambda_raw").fill_null(0.0))
        .select("satellite", "h3_r6", "week_of_year", "lambda_raw", "n_obs_days", "n_years")
    )


def disk_rates(raw: pl.DataFrame, grid: pl.DataFrame) -> pl.DataFrame:
    """
    Return the neighbourhood prior of each cell.

    The prior is the mean raw rate of the cell's `disk_4` grid cells (itself included) plus `PSEUDO_COUNT` detections
    spread over all of them.

    Returns:
        `satellite`, `h3_r6`, `week_of_year`, `lambda_disk`.
    """
    pairs = (
        grid.select("h3_r6", pl.col("disk_4").alias("source"))
        .explode("source")
        .join(grid.select(pl.col("h3_r6").alias("source")), on="source", how="semi")
    )
    sizes = pairs.group_by("h3_r6").agg(pl.len().cast(pl.Int64).alias("n_cells"))
    # One satellite and week at a time: joining every non-zero rate with its 61 neighbours at once takes gigabytes.
    active = raw.filter(pl.col("lambda_raw") > 0).select("satellite", "week_of_year", pl.col("h3_r6").alias("source"), "lambda_raw")
    parts = [
        pairs.join(part, on="source", how="inner")
        .group_by("satellite", "h3_r6", "week_of_year")
        .agg(pl.col("lambda_raw").sum().alias("raw_sum"))
        for part in active.partition_by("satellite", "week_of_year")
    ]
    schema = {"satellite": raw.schema["satellite"], "h3_r6": pl.UInt64, "week_of_year": pl.UInt8, "raw_sum": pl.Float64}
    sums = pl.concat(parts) if parts else pl.DataFrame(schema=schema)
    return (
        raw.select("satellite", "h3_r6", "week_of_year", "n_obs_days")
        .join(sizes, on="h3_r6", how="left")
        .join(sums, on=["satellite", "h3_r6", "week_of_year"], how="left")
        .select(
            "satellite",
            "h3_r6",
            "week_of_year",
            (
                (pl.col("raw_sum").fill_null(0.0) + PSEUDO_COUNT / pl.col("n_obs_days"))
                / pl.col("n_cells").fill_null(1).clip(lower_bound=1)
            ).alias("lambda_disk"),
        )
    )


def shrink(raw: pl.Expr, days: pl.Expr, prior: pl.Expr, k: float) -> pl.Expr:
    """
    Return `(raw * days + k * prior) / (days + k)`: the raw rate with `k` pseudo-days at the prior rate.
    """
    return (raw * days + k * prior) / (days + k)


def copy_satellites(norm: pl.DataFrame) -> pl.DataFrame:
    """
    Append the rows of satellites without pre-war data, copied from their stand-in (`COPIES`).
    """
    copies = [norm.filter(pl.col("satellite") == source).with_columns(pl.lit(target).alias("satellite")) for target, source in COPIES]
    return pl.concat([norm, *copies])


def static_cells(cell_day: pl.DataFrame, first: date, last: date) -> pl.DataFrame:
    """
    Return the cells (`h3_r6`) with a static-source detection in `[first, last]`: industrial sites and the like.
    """
    return cell_day.filter(pl.col(_DAY).is_between(first, last) & (pl.col("n_static") > 0)).select("h3_r6").unique()


def available_flags(coverage: pl.DataFrame) -> pl.DataFrame:
    """
    Return one row per day with at least one observed satellite: `acq_date_kyiv` and `avail_<s>` for every satellite.
    """
    observed = observed_days(coverage, date.min, date.max)
    wide = observed.with_columns(pl.concat_str(pl.lit("avail_"), "satellite").alias("_sat"), pl.lit(value=True).alias("_on")).pivot(
        on="_sat", index=_DAY, values="_on"
    )
    flags = (
        (pl.col(f"avail_{s}").fill_null(value=False) if f"avail_{s}" in wide.columns else pl.lit(value=False)).alias(f"avail_{s}")
        for s in SATELLITES
    )
    return wide.select(_DAY, *flags)


def sum_available(prefix: str) -> pl.Expr:
    """
    Return the sum of `<prefix>_<s>` over the satellites with `avail_<s>` true.
    """
    return pl.sum_horizontal(pl.when(pl.col(f"avail_{s}")).then(pl.col(f"{prefix}_{s}")).otherwise(0) for s in SATELLITES)


def satellite_counts_wide(cell_day: pl.DataFrame) -> pl.DataFrame:
    """
    Return `h3_r6`, `acq_date_kyiv` and `n_<s>` (Int64) of the cell-days with detections.
    """
    return cell_day.filter(pl.sum_horizontal(*_COUNT_COLUMNS) > 0).select(
        "h3_r6", _DAY, *(pl.col(c).cast(pl.Int64) for c in _COUNT_COLUMNS)
    )


def dispersion_sums(lams: pl.DataFrame, flags: pl.DataFrame, counts: pl.DataFrame) -> pl.DataFrame:
    """
    Return the moment sums behind the dispersion of each cell class: `static_cell`, `lam2`, `excess`.

    Over all observed cell-days, `alpha * sum(lam^2) = sum((n - lam)^2 - n) = sum(lam^2) + sum_active(n^2 - n - 2 n lam)`,
    where `n` and `lam` are the detections and norm of the satellites with data. So the sums need only the active
    cell-days plus the number of days per week and satellite set.

    Args:
        lams: `norm_by_satellite` rows of the cells to fit (with `static_cell`).
        flags: `available_flags` of the fitting days.
        counts: `satellite_counts_wide` of the same cells and days.
    """
    days = (
        flags.with_columns(week_of_year(pl.col(_DAY)).alias("week_of_year"))
        .group_by("week_of_year", *(f"avail_{s}" for s in SATELLITES))
        .agg(pl.len().cast(pl.Float64).alias("days"))
    )
    lam = sum_available("lam")
    all_days = days.join(lams, on="week_of_year").group_by("static_cell").agg((lam.pow(2) * pl.col("days")).sum().alias("lam2"))
    active = (
        counts.join(flags, on=_DAY, how="inner")
        .with_columns(week_of_year(pl.col(_DAY)).alias("week_of_year"))
        .join(lams, on=["h3_r6", "week_of_year"], how="inner")
        .with_columns(sum_available("n").cast(pl.Float64).alias("n"), lam.alias("lam"))
        .group_by("static_cell")
        .agg((pl.col("n").pow(2) - pl.col("n") - 2 * pl.col("n") * pl.col("lam")).sum().alias("excess"))
    )
    return all_days.join(active, on="static_cell", how="left").with_columns(pl.col("excess").fill_null(0.0))


def alpha_from_sums(sums: pl.DataFrame) -> dict[bool, float]:
    """
    Return alpha by `static_cell` from `dispersion_sums` rows (summed first if several); a class without cells gets 0.
    """
    total = sums.group_by("static_cell").agg(pl.col("lam2").sum(), pl.col("excess").sum())
    fitted = total.select("static_cell", (1 + pl.col("excess") / pl.col("lam2")).clip(lower_bound=0.0).alias("alpha"))
    alphas = {bool(k): float(v) for k, v in fitted.iter_rows()}
    return {cls: alphas.get(cls, 0.0) for cls in (False, True)}


def fit_dispersion(lams: pl.DataFrame, flags: pl.DataFrame, counts: pl.DataFrame) -> dict[bool, float]:
    """
    Fit the negative-binomial dispersion alpha (variance = mean + alpha * mean^2) of each cell class by moments.

    Alpha 0 is the Poisson. See `dispersion_sums` for the arguments.
    """
    return alpha_from_sums(dispersion_sums(lams, flags, counts))


def _rates(in_period: pl.DataFrame, coverage: pl.DataFrame, grid: pl.DataFrame, method: NormMethod, static: pl.DataFrame) -> pl.DataFrame:
    """
    Return the shrunk norm of every grid cell, satellite (copies included) and week, with `static_cell`.
    """
    observed = observed_days(coverage, method.first, method.last).filter(pl.col("satellite").is_in(NORM_SATELLITES))
    raw = raw_rates(satellite_counts(in_period), observed, grid.select("h3_r6"), method.variant)
    prior = disk_rates(raw, grid)
    rates = copy_satellites(
        raw.join(prior, on=["satellite", "h3_r6", "week_of_year"])
        .with_columns(shrink(pl.col("lambda_raw"), pl.col("n_obs_days"), pl.col("lambda_disk"), method.shrink_days).alias("lambda_shrunk"))
        .select("satellite", "h3_r6", "week_of_year", "lambda_raw", "lambda_shrunk", "n_obs_days", "n_years")
    )
    return rates.join(static, on="h3_r6", how="left").with_columns(pl.col("static_cell").fill_null(value=False))


def build_norm(coverage: pl.DataFrame, cell_day: pl.DataFrame, grid: pl.DataFrame, method: NormMethod) -> pl.DataFrame:
    """
    Build the norm of every grid cell, satellite and week, with each cell's class and dispersion.

    The dispersion is cross-fitted: each year's target cell-days are scored against a norm built without that year,
    and the moment sums of all years give alpha. It therefore covers what a norm meets out of sample (a site that runs
    harder one year), not only the day-to-day spread within the years it was fitted on.

    Args:
        coverage: `SatelliteDayCoverage` rows of the norm period (at least `satellite`, `status`, `acq_date_kyiv`).
        cell_day: `CellDay` rows (at least `h3_r6`, `acq_date_kyiv`, `n_static` and the per-satellite counts).
        grid: `GridCells` rows (`h3_r6`, `is_target`, `disk_4`).
        method: Variant, shrinkage and period.

    Returns:
        The `Norm` file columns except `run_id`, sorted by key.
    """
    period = pl.col(_DAY).is_between(method.first, method.last)
    in_period, coverage = cell_day.filter(period), coverage.filter(period)
    static = static_cells(in_period, method.first, method.last).with_columns(pl.lit(value=True).alias("static_cell"))
    rates = _rates(in_period, coverage, grid, method, static)
    targets = grid.filter(pl.col("is_target")).select("h3_r6")
    flags = available_flags(coverage)
    counts = satellite_counts_wide(in_period.join(targets, on="h3_r6", how="semi"))
    year = pl.col(_DAY).dt.year()
    years = sorted(flags.select(year.unique())[_DAY].to_list())

    def wide(rows: pl.DataFrame) -> pl.DataFrame:
        return norm_by_satellite(rows.join(targets, on="h3_r6", how="semi").with_columns(pl.lit(0.0).alias("dispersion")))

    if len(years) < 2:  # noqa: PLR2004  (cross-fitting needs another year)
        alphas = fit_dispersion(wide(rates), flags, counts)
    else:
        sums = [
            dispersion_sums(
                wide(_rates(in_period.filter(year != y), coverage.filter(year != y), grid, method, static)),
                flags.filter(year == y),
                counts.filter(year == y),
            )
            for y in years
        ]
        alphas = alpha_from_sums(pl.concat(sums))
    schema = Norm.polars_schema()
    columns = Norm.file_columns()
    columns.remove("run_id")
    return (
        rates.with_columns(pl.col("static_cell").replace_strict(alphas, return_dtype=pl.Float64).alias("dispersion"))
        .select(columns)
        .cast({c: schema[c] for c in columns})
        .sort("satellite", "h3_r6", "week_of_year")
    )


def check_norm(norm: pl.DataFrame, grid: pl.DataFrame) -> list[str]:
    """
    Check a norm; an empty list means it passed.

    - one row per satellite, grid cell and week (every satellite, all 52 weeks, every grid cell);
    - `lambda_shrunk` not null and > 0, `lambda_raw` >= 0;
    - each copied satellite equals its stand-in;
    - one class and one dispersion (>= 0) per cell.
    """
    problems: list[str] = []
    expected = len(SATELLITES) * WEEKS * grid.height
    if norm.height != expected:
        problems.append(f"{norm.height} rows, expected {len(SATELLITES)} satellites x {WEEKS} weeks x {grid.height} cells")
    if norm.select("satellite", "h3_r6", "week_of_year").is_duplicated().any():
        problems.append("duplicate (satellite, h3_r6, week_of_year)")
    if missing := grid.join(norm, on="h3_r6", how="anti").height:
        problems.append(f"{missing} grid cells without a norm")
    if bad := norm.filter(pl.col("lambda_shrunk").is_null() | (pl.col("lambda_shrunk") <= 0)).height:
        problems.append(f"{bad} rows with lambda_shrunk null or <= 0")
    if bad := norm.filter(pl.col("lambda_raw").is_null() | (pl.col("lambda_raw") < 0)).height:
        problems.append(f"{bad} rows with lambda_raw null or < 0")
    if norm.select("h3_r6", "static_cell", "dispersion").unique().select("h3_r6").is_duplicated().any():
        problems.append("a cell with more than one class or dispersion")
    if bad := norm.filter(pl.col("dispersion").is_null() | (pl.col("dispersion") < 0)).height:
        problems.append(f"{bad} rows with dispersion null or < 0")
    key = ["h3_r6", "week_of_year"]
    values = ["lambda_raw", "lambda_shrunk"]
    for target, source in COPIES:
        a = norm.filter(pl.col("satellite") == target).select(*key, *values).sort(key)
        b = norm.filter(pl.col("satellite") == source).select(*key, *values).sort(key)
        if not a.equals(b):
            problems.append(f"{target} does not copy {source}")
    return problems


def norm_by_satellite(norm: pl.DataFrame) -> pl.DataFrame:
    """
    Return the norm wide: `h3_r6`, `week_of_year`, `static_cell`, `dispersion` and `lam_<satellite>` (Float64).
    """
    index = ["h3_r6", "week_of_year", "static_cell", "dispersion"]
    wide = norm.select(
        pl.col("satellite").cast(pl.String),
        "h3_r6",
        "week_of_year",
        "static_cell",
        pl.col("dispersion").cast(pl.Float64),
        pl.col("lambda_shrunk").cast(pl.Float64),
    ).pivot(on="satellite", index=index, values="lambda_shrunk")
    lams = (pl.col(s) if s in wide.columns else pl.lit(None, pl.Float64) for s in SATELLITES)
    return wide.select(*index, *(lam.alias(f"lam_{s}") for lam, s in zip(lams, SATELLITES, strict=True)))


def count_cdf(q: int, lam: float, alpha: float = 0.0) -> float:
    """
    Return P(N <= q) for a count with mean `lam`, summed in log space (exact for any `lam`).

    Poisson when `alpha` is 0, else negative binomial with variance `lam + alpha * lam^2`.
    """
    if q < 0:
        return 0.0
    if lam <= 0:
        return 1.0
    if alpha <= 0:
        log_terms = [i * math.log(lam) - lam - math.lgamma(i + 1) for i in range(q + 1)]
    else:
        r = 1.0 / alpha
        log_p, log_1p = math.log(r / (r + lam)), math.log(lam / (r + lam))
        base = r * log_p - math.lgamma(r)
        log_terms = [base + math.lgamma(i + r) - math.lgamma(i + 1) + i * log_1p for i in range(q + 1)]
    top = max(log_terms)
    return min(1.0, math.exp(top) * math.fsum(math.exp(t - top) for t in log_terms))


def poisson_cdf(q: int, lam: float) -> float:
    """
    Return P(N <= q) for N ~ Poisson(lam).
    """
    return count_cdf(q, lam)


@cache
def _breakpoint(q: int, quantile: float, alpha: float) -> float:
    """
    Return the mean at which P(N <= q) = quantile (the CDF falls as the mean grows), by bisection.
    """
    lo, hi = 0.0, q + 10.0 * math.sqrt(q + 1) + 10.0
    while count_cdf(q, hi, alpha) >= quantile:
        lo, hi = hi, 2 * hi
    for _ in range(_BISECTION_STEPS):
        mid = (lo + hi) / 2
        if count_cdf(q, mid, alpha) >= quantile:
            lo = mid
        else:
            hi = mid
    return (lo + hi) / 2


def breakpoints(max_lambda: float, quantile: float = EXCESS_QUANTILE, alpha: float = 0.0) -> pl.Series:
    """
    Return `b_0 < b_1 < ...`, enough to cover `max_lambda`: the quantile of the count is the number of `b_q` below lam.

    `P(N <= q) >= quantile` holds exactly when `lam <= b_q`, so the smallest such q is the count of breakpoints < lam.
    """
    values = [_breakpoint(0, quantile, alpha)]
    while values[-1] < max_lambda:
        values.append(_breakpoint(len(values), quantile, alpha))
    return pl.Series("breakpoints", values, dtype=pl.Float64)


def poisson_quantile(lam: pl.Expr, points: pl.Series) -> pl.Expr:
    """
    Return the quantile of `lam` for the distribution `points` was built for, as Int64; null where `lam` is null.

    `points` must reach the largest `lam` (see `breakpoints`), or larger lambdas get a quantile that is too low.
    """
    return pl.when(lam.is_not_null()).then(pl.lit(points).search_sorted(lam, side="left").cast(pl.Int64))


def excess(n: pl.Expr, lam: pl.Expr, points: pl.Series) -> pl.Expr:
    """
    Return `n > quantile(lam)`; null where `n` or `lam` is null.
    """
    return n > poisson_quantile(lam, points)


@dataclass(frozen=True, slots=True, kw_only=True)
class ExcessRule:
    """
    The excess thresholds of a norm: one dispersion and one set of breakpoints per cell class (`static_cell`).
    """

    alphas: Mapping[bool, float]
    points: Mapping[bool, pl.Series]

    def quantile(self, lam: pl.Expr, static: pl.Expr) -> pl.Expr:
        """
        Return the 95th percentile of the count with mean `lam` in a cell of class `static` (Int64, null if lam is).
        """
        return pl.when(static).then(poisson_quantile(lam, self.points[True])).otherwise(poisson_quantile(lam, self.points[False]))

    def excess(self, n: pl.Expr, lam: pl.Expr, static: pl.Expr) -> pl.Expr:
        """
        Return `n > quantile`; null where `n` or `lam` is null.
        """
        return n > self.quantile(lam, static)


def excess_rule(lams: pl.DataFrame, quantile: float = EXCESS_QUANTILE) -> ExcessRule:
    """
    Return the excess rule of a wide norm (`norm_by_satellite`), covering its largest daily norm in each class.
    """
    total = pl.sum_horizontal(pl.col(f"lam_{s}").fill_null(0) for s in SATELLITES)
    alphas: dict[bool, float] = {}
    points: dict[bool, pl.Series] = {}
    for cls in (False, True):
        part = lams.filter(pl.col("static_cell") == cls)
        alphas[cls] = float(part["dispersion"][0]) if part.height else 0.0
        top = float(part.select(total.max()).item() or 0.0) if part.height else 0.0
        points[cls] = breakpoints(top, quantile, alphas[cls])
    return ExcessRule(alphas=alphas, points=points)


def tail_probability(lam: pl.Series, q: pl.Series, alpha: pl.Series | None = None) -> pl.Series:
    """
    Return P(N > q) element-wise for counts with mean `lam` and dispersion `alpha` (0 or None: Poisson).

    Raises:
        DataError: If a Poisson lambda is too large for the direct sum (> 700).
    """
    lam_np = lam.cast(pl.Float64).to_numpy()
    q_np = q.cast(pl.Int64).to_numpy()
    alpha_np = np.zeros_like(lam_np) if alpha is None else alpha.cast(pl.Float64).to_numpy()
    pois = alpha_np <= 0
    if lam_np.size and float(np.max(np.where(pois, lam_np, 0.0))) > _MAX_TAIL_LAMBDA:
        msg = f"lambda {float(lam_np.max())} too large for tail_probability"
        raise DataError(msg)
    r = np.where(pois, 1.0, 1.0 / np.where(pois, 1.0, alpha_np))
    p = np.where(pois, 1.0, r / (r + lam_np))
    pmf = np.where(pois, np.exp(-lam_np), p**r)
    cdf = pmf.copy()
    for i in range(1, int(q_np.max(initial=0)) + 1):
        pmf = pmf * np.where(pois, lam_np / i, (i - 1 + r) / i * (1 - p))
        cdf += np.where(q_np >= i, pmf, 0.0)
    return pl.Series("tail", np.clip(1.0 - cdf, 0.0, 1.0))
