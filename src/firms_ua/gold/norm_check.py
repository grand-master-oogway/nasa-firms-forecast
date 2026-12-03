"""
Leave-one-year-out check of the pre-war norm: does a norm built without year Y predict how often Y exceeds it?

For each pre-war year Y, the norm is rebuilt from the other years and Y's observed target cell-days are scored:

- observed: cell-days with detections (of the satellites with data) above the norm's 95th percentile;
- expected: the sum over the same cell-days of P(N > percentile) under Poisson(norm), computed exactly.

Under a correct norm the two agree. With a discrete Poisson the expected rate is not 5% but lower (P(N > q95) <= 5%,
often about 1%), which is why the check compares observed with expected and not with a fixed share. Ratios above 1 mean
the norm understates the tail (overdispersion: fire counts come in bursts), below 1 that it overstates it.

Results are split by month (spring and autumn burning should not stand out) and by cell class: `static` cells had a
static-source detection in the training years, `other` cells did not. Each class has its own fitted dispersion, so the
thresholds and the expected rates are negative binomial (Poisson where the dispersion is 0).
"""

from collections.abc import Iterable, Sequence
from typing import Final

import polars as pl

from firms_ua.gold import norm
from firms_ua.silver.labels import SATELLITES

LOYO_YEARS: Final = (2018, 2019, 2020, 2021)
# Flag when observed / expected exceeds this (the plan's 8% against an expected 5%).
MAX_RATIO: Final = 1.6
_DAY: Final = "acq_date_kyiv"


def score_year(norm_rows: pl.DataFrame, coverage: pl.DataFrame, cell_day: pl.DataFrame, targets: pl.DataFrame) -> pl.DataFrame:
    """
    Score the observed target cell-days of `coverage` (one held-out year) against `norm_rows`.

    Args:
        norm_rows: `Norm` rows built without the held-out year (they carry each cell's class and dispersion).
        coverage: Coverage rows of the held-out year.
        cell_day: Cell-day rows of the held-out year (per-satellite counts).
        targets: One `h3_r6` column: the target cells.

    Returns:
        `month`, `cell_class`, `cell_days`, `observed`, `expected` (Float64).
    """
    lams = norm.norm_by_satellite(norm_rows).join(targets, on="h3_r6", how="semi")
    rule = norm.excess_rule(lams)
    flags = norm.available_flags(coverage).with_columns(
        norm.week_of_year(pl.col(_DAY)).alias("week_of_year"), pl.col(_DAY).dt.month().alias("month")
    )
    cell_class = pl.when(pl.col("static_cell")).then(pl.lit("static")).otherwise(pl.lit("other")).alias("cell_class")
    groups = flags.group_by("month", "week_of_year", *(f"avail_{s}" for s in SATELLITES)).agg(pl.len().cast(pl.Float64).alias("days"))
    expected = groups.join(lams, on="week_of_year").with_columns(norm.sum_available("lam").alias("lam"))
    expected = expected.with_columns(rule.quantile(pl.col("lam"), pl.col("static_cell")).alias("q"))
    expected = (
        expected.with_columns(norm.tail_probability(expected["lam"], expected["q"], expected["dispersion"]).alias("tail"))
        .group_by("month", cell_class)
        .agg(pl.col("days").sum().alias("cell_days"), (pl.col("tail") * pl.col("days")).sum().alias("expected"))
    )
    active = (
        norm.satellite_counts_wide(cell_day.join(targets, on="h3_r6", how="semi"))
        .join(flags, on=_DAY, how="inner")
        .join(lams, on=["h3_r6", "week_of_year"], how="inner")
        .with_columns(norm.sum_available("n").alias("n"), norm.sum_available("lam").alias("lam"))
        .filter(rule.excess(pl.col("n"), pl.col("lam"), pl.col("static_cell")))
        .group_by("month", cell_class)
        .agg(pl.len().cast(pl.Float64).alias("observed"))
    )
    return (
        expected.join(active, on=["month", "cell_class"], how="left")
        .with_columns(pl.col("observed").fill_null(0.0))
        .select("month", "cell_class", "cell_days", "observed", "expected")
    )


def leave_one_year_out(
    coverage: pl.DataFrame,
    cell_day: pl.DataFrame,
    grid: pl.DataFrame,
    methods: Iterable[norm.NormMethod],
    years: Sequence[int] = LOYO_YEARS,
) -> pl.DataFrame:
    """
    Run the check for every method and held-out year.

    Returns:
        `method_version`, `year`, `month`, `cell_class`, `cell_days`, `observed`, `expected`, `ratio`.
    """
    targets = grid.filter(pl.col("is_target")).select("h3_r6")
    year = pl.col(_DAY).dt.year()
    parts = []
    for method in methods:
        for held in years:
            train_cov, train_cd = coverage.filter(year != held), cell_day.filter(year != held)
            norm_rows = norm.build_norm(train_cov, train_cd, grid, method)
            scored = score_year(norm_rows, coverage.filter(year == held), cell_day.filter(year == held), targets)
            parts.append(scored.with_columns(pl.lit(method.version).alias("method_version"), pl.lit(held).alias("year")))
    return (
        pl.concat(parts)
        .with_columns((pl.col("observed") / pl.col("expected")).alias("ratio"))
        .select("method_version", "year", "month", "cell_class", "cell_days", "observed", "expected", "ratio")
        .sort("method_version", "year", "month", "cell_class")
    )


def summarize(results: pl.DataFrame, by: Sequence[str] = ("method_version",)) -> pl.DataFrame:
    """
    Aggregate results over the other columns: observed and expected rates (per cell-day) and their ratio.
    """
    return (
        results.group_by(*by)
        .agg(pl.col("cell_days").sum(), pl.col("observed").sum(), pl.col("expected").sum())
        .with_columns(
            (pl.col("observed") / pl.col("cell_days")).alias("observed_rate"),
            (pl.col("expected") / pl.col("cell_days")).alias("expected_rate"),
            (pl.col("observed") / pl.col("expected")).alias("ratio"),
        )
        .with_columns((pl.col("ratio") <= MAX_RATIO).alias("passes"))
        .sort(*by)
    )
