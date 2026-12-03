"""
The pre-war norm (rates, windows, shrinkage, satellite copies, Poisson thresholds) and the panel's excess columns.
"""

import math
from collections.abc import Collection
from datetime import date, timedelta

import h3.api.basic_int as h3
import numpy as np
import polars as pl
import pytest
from gold_factory import CENTER, availability, cell_days, grid_frame, inputs

from firms_ua.datacatalog.gold import SatelliteDayCoverage
from firms_ua.gold import norm, panel
from firms_ua.silver.labels import SATELLITES

JULY = norm.NormMethod(first=date(2019, 7, 1), last=date(2019, 7, 31), shrink_days=0.0)


def coverage(days: list[date], gaps: Collection[date] = ()) -> pl.DataFrame:
    """
    Coverage rows for snpp and noaa20 on `days`: ok, except noaa20 in gap on `gaps`.
    """
    rows = [
        {
            "satellite": s,
            "scheduled": True,
            "status": "gap" if s == "noaa20" and d in gaps else "ok",
            "gap_reason": None,
            "n_detections": 0,
            "run_id": "t",
            "acq_date_kyiv": d,
        }
        for d in days
        for s in ("snpp", "noaa20")
    ]
    return pl.DataFrame(rows, schema=SatelliteDayCoverage.polars_schema())


def days_between(first: date, last: date) -> list[date]:
    """
    Every day of `[first, last]`.
    """
    return [first + timedelta(days=i) for i in range((last - first).days + 1)]


def rate(frame: pl.DataFrame, column: str, week: int, satellite: str = "noaa20", cell: int = CENTER) -> float:
    """
    One norm value.
    """
    return frame.filter((pl.col("satellite") == satellite) & (pl.col("h3_r6") == cell) & (pl.col("week_of_year") == week))[column].item()


@pytest.mark.parametrize(("lam", "q"), [(0.01, 0), (0.0512, 0), (0.0515, 1), (0.5, 2), (2.0, 5), (10.0, 15)])
def test_poisson_quantile_matches_the_cdf(lam: float, q: int) -> None:
    """
    The quantile from the breakpoints is the smallest q with P(N <= q) >= 0.95.
    """
    points = norm.breakpoints(lam)
    out = pl.DataFrame({"lam": [lam]}).select(norm.poisson_quantile(pl.col("lam"), points)).item()
    assert out == q
    assert norm.poisson_cdf(q, lam) >= norm.EXCESS_QUANTILE > norm.poisson_cdf(q - 1, lam)


def test_first_breakpoint_is_minus_log_of_the_quantile() -> None:
    """
    Below -ln(0.95) the 95th percentile is 0.
    """
    assert norm.breakpoints(0.0)[0] == pytest.approx(-math.log(0.95), rel=1e-9)


def test_tail_probability() -> None:
    """
    P(N > q) against closed forms and the scalar CDF.
    """
    tail = norm.tail_probability(pl.Series([0.5, 0.01, 2.0]), pl.Series([2, 0, 5])).to_list()
    assert tail[0] == pytest.approx(1 - math.exp(-0.5) * (1 + 0.5 + 0.125))
    assert tail[1] == pytest.approx(1 - math.exp(-0.01))
    assert tail[2] == pytest.approx(1 - norm.poisson_cdf(5, 2.0))


def test_shrink_limits() -> None:
    """
    With k = 0 the raw rate stays, with no days the prior wins, with k = days it is the midpoint.
    """
    frame = pl.DataFrame({"raw": [0.2], "days": [100.0], "prior": [0.05]})
    assert frame.select(norm.shrink(pl.col("raw"), pl.col("days"), pl.col("prior"), 0.0)).item() == pytest.approx(0.2)
    assert frame.select(norm.shrink(pl.col("raw"), pl.lit(0.0), pl.col("prior"), 30.0)).item() == pytest.approx(0.05)
    assert frame.select(norm.shrink(pl.col("raw"), pl.col("days"), pl.col("prior"), 100.0)).item() == pytest.approx(0.125)


def test_week_windows_wrap_the_year_and_move_the_year() -> None:
    """
    Late December feeds weeks 1-2 of the next year; early January weeks 51-52 of the previous one.
    """
    days = pl.DataFrame({"satellite": ["noaa20", "noaa20"], "acq_date_kyiv": [date(2019, 12, 30), date(2019, 1, 2)]})
    out = norm.window_weeks(days)
    december = out.filter(pl.col("acq_date_kyiv") == date(2019, 12, 30)).sort("week_of_year")
    assert december.select("week_of_year", "year").rows() == [(1, 2020), (2, 2020), (50, 2019), (51, 2019), (52, 2019)]
    january = out.filter(pl.col("acq_date_kyiv") == date(2019, 1, 2)).sort("week_of_year")
    assert january.select("week_of_year", "year").rows() == [(1, 2019), (2, 2019), (3, 2019), (51, 2018), (52, 2018)]


def test_gap_days_leave_both_count_and_denominator() -> None:
    """
    Week 28 (9..15 July) reads weeks 26..30 (25 June..29 July): 29 July days, minus the noaa20 gap on 10 July.
    """
    grid = grid_frame([CENTER])
    counts = cell_days({(CENTER, date(2019, 7, 5)): 1, (CENTER, date(2019, 7, 10)): 100, (CENTER, date(2019, 7, 15)): 1})
    out = norm.build_norm(coverage(days_between(JULY.first, JULY.last), gaps={date(2019, 7, 10)}), counts, grid, JULY)
    assert rate(out, "n_obs_days", 28) == 28
    assert rate(out, "lambda_raw", 28) == pytest.approx(2 / 28)
    assert rate(out, "lambda_raw", 28, satellite="snpp") == 0.0


def test_norm_is_complete_positive_and_copies_noaa20() -> None:
    """
    A full year gives every row, a positive norm and noaa21 = noaa20; shrinkage pulls towards the disk.
    """
    grid = grid_frame([CENTER, sorted(h3.grid_ring(CENTER, 1))[0]])
    counts = cell_days({(CENTER, date(2019, 7, 5)): 3})
    method = norm.NormMethod(first=JULY.first, last=JULY.last)
    out = norm.build_norm(coverage(days_between(JULY.first, JULY.last)), counts, grid, method)
    # Only July has observed days: the other weeks have no support and are absent, which the check reports.
    assert any("rows, expected" in p for p in norm.check_norm(out, grid))
    full = days_between(date(2019, 1, 1), date(2019, 12, 31))
    out = norm.build_norm(coverage(full), counts, grid, norm.NormMethod(first=full[0], last=full[-1]))
    assert norm.check_norm(out, grid) == []
    assert out.filter(pl.col("lambda_shrunk") <= 0).is_empty()
    assert rate(out, "lambda_shrunk", 28, satellite="noaa21") == rate(out, "lambda_shrunk", 28)
    # Shrinkage pulls the active cell towards its (empty) neighbourhood, never to zero.
    assert 0 < rate(out, "lambda_shrunk", 40) < rate(out, "lambda_shrunk", 27) < rate(out, "lambda_raw", 27)


def test_median_ignores_one_extreme_year() -> None:
    """
    One year with 50 detections moves the pooled mean, not the median of three years.
    """
    julys = [d for y in (2018, 2019, 2020) for d in days_between(date(y, 7, 1), date(y, 7, 31))]
    counts = cell_days({(CENTER, date(2020, 7, 12)): 50, (CENTER, date(2019, 7, 12)): 1, (CENTER, date(2018, 7, 12)): 1})
    grid = grid_frame([CENTER])
    first, last = date(2018, 1, 1), date(2020, 12, 31)
    pooled = norm.build_norm(coverage(julys), counts, grid, norm.NormMethod(first=first, last=last, shrink_days=0.0))
    method = norm.NormMethod(variant=norm.Variant.MEDIAN, first=first, last=last, shrink_days=0.0)
    median = norm.build_norm(coverage(julys), counts, grid, method)
    assert rate(pooled, "lambda_raw", 28) == pytest.approx(52 / 86)  # 29 + 29 + 28 window days (2020 is a leap year)
    assert rate(median, "lambda_raw", 28) == pytest.approx(1 / 29)
    assert rate(pooled, "n_years", 28) == 3


D = date(2024, 7, 10)
FIRST, LAST = D - timedelta(days=400), D + timedelta(days=10)


def excess_row(counts: dict[tuple[int, date], int], gaps: dict[date, list[str]] | None = None) -> dict[str, object]:
    """
    The panel row of CENTER on D, with noaa20 norm 2.0 and 0.01 for the others (`gaps`: satellites in gap per day).
    """
    avail = availability(FIRST, LAST, missing=[D + timedelta(days=2)])
    built = panel.build_panel(inputs(grid_frame([CENTER]), cell_days(counts), avail, lam={"noaa20": 2.0}, gaps=gaps), D, D)
    return built.row(0, named=True)


def test_excess_targets_use_the_poisson_threshold() -> None:
    """
    Norm 2.02 on every day (three satellites): threshold 5; 7 and 31 are above, 2 is not, the missing day is null.
    """
    counts = {(CENTER, D): 7, (CENTER, D + timedelta(days=3)): 5, (CENTER, D + timedelta(days=4)): 31}
    r = excess_row(counts)
    assert [r[f"y_excess_h{h}"] for h in range(1, 6)] == [True, False, None, False, True]
    assert [r[f"lambda_norm_h{h}"] for h in range(1, 6)] == pytest.approx([2.02] * 5)


def test_excess_counts_only_satellites_with_data() -> None:
    """
    With noaa20 in gap on D its detections and its norm both leave the comparison.
    """
    r = excess_row({(CENTER, D): 7}, gaps={D: ["noaa20"]})
    assert (r["y_bin_h1"], r["y_excess_h1"]) == (True, False)
    assert r["lambda_norm_h1"] == pytest.approx(2.02)  # the feature uses the schedule, known in advance


def test_excess_history_features() -> None:
    """
    One excess day in 28; the log ratio uses detections and norm of days with data.
    """
    counts = {(CENTER, D - timedelta(days=1)): 9, (CENTER, D - timedelta(days=3)): 1}
    r = excess_row(counts)
    assert r["excess_days28"] == 1.0
    assert r["excess_ratio_sum7"] == pytest.approx(math.log(11 / (7 * 2.02 + 1)), rel=1e-5)
    assert r["disk4_excess_sum7"] == 0.0


def test_missing_norm_fails_the_build() -> None:
    """
    A target cell without a norm stops the build instead of reading as zero.
    """
    grid = grid_frame([CENTER])
    data = inputs(grid, cell_days({}), availability(FIRST, LAST))
    broken = panel.PanelInputs(
        grid=data.grid,
        cell_day=data.cell_day,
        availability=data.availability,
        coverage=data.coverage,
        norm=data.norm.head(0),
        catalog=data.catalog,
    )
    with pytest.raises(Exception, match="have no norm"):
        panel.build_panel(broken, D, D)


def test_negative_binomial_cdf_and_tail() -> None:
    """
    Alpha 1 with mean 2 is a geometric count (p = 1/3): P(N <= q) = 1 - (2/3)^(q+1); the tail agrees, alpha 0 is Poisson.
    """
    assert norm.count_cdf(3, 2.0, 1.0) == pytest.approx(1 - (2 / 3) ** 4)
    assert norm.count_cdf(3, 2.0, 0.0) == pytest.approx(norm.poisson_cdf(3, 2.0))
    tail = norm.tail_probability(pl.Series([2.0, 2.0]), pl.Series([3, 3]), pl.Series([1.0, 0.0])).to_list()
    assert tail == pytest.approx([(2 / 3) ** 4, 1 - norm.poisson_cdf(3, 2.0)])
    # Geometric 95th percentile at mean 2: smallest q with 1 - (2/3)^(q+1) >= 0.95, q = 7.
    points = norm.breakpoints(2.0, alpha=1.0)
    assert pl.DataFrame({"lam": [2.0]}).select(norm.poisson_quantile(pl.col("lam"), points)).item() == 7


def test_dispersion_fit_recovers_alpha() -> None:
    """
    Counts drawn with mean 0.5 and alpha 2 (static cells) and Poisson (other cells) give back those dispersions.
    """
    rng = np.random.default_rng(3)
    lam, alpha, n_cells = 0.5, 2.0, 20
    days = days_between(date(2018, 1, 1), date(2021, 12, 31))
    cells = list(range(1, 2 * n_cells + 1))
    static = {c: c <= n_cells for c in cells}
    r = 1 / alpha
    draws = {
        c: (rng.negative_binomial(r, r / (r + lam), size=len(days)) if static[c] else rng.poisson(lam, size=len(days))).tolist()
        for c in cells
    }
    counts = pl.DataFrame(
        [
            {"h3_r6": c, "acq_date_kyiv": d, **{f"n_{s}": n if s == "noaa20" else 0 for s in SATELLITES}}
            for c in cells
            for d, n in zip(days, draws[c], strict=True)
            if n > 0
        ]
    )
    lams = pl.DataFrame(
        [
            {"h3_r6": c, "week_of_year": w, "static_cell": static[c], **{f"lam_{s}": lam if s == "noaa20" else 0.0 for s in SATELLITES}}
            for c in cells
            for w in range(1, norm.WEEKS + 1)
        ],
        schema_overrides={"week_of_year": pl.UInt8},
    )
    flags = pl.DataFrame({"acq_date_kyiv": days}).with_columns(*(pl.lit(s == "noaa20").alias(f"avail_{s}") for s in SATELLITES))
    alphas = norm.fit_dispersion(lams, flags, counts)
    assert alphas[False] == pytest.approx(0.0, abs=0.05)
    assert alphas[True] == pytest.approx(alpha, rel=0.15)
