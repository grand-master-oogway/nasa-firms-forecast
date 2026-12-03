"""
Leave-one-year-out check: on data drawn from a Poisson norm, observed and expected excess agree.
"""

from datetime import date, timedelta

import h3.api.basic_int as h3
import numpy as np
import polars as pl
from gold_factory import CENTER, availability, cell_days, coverage_rows, grid_frame

from firms_ua.gold import norm, norm_check

FIRST, LAST = date(2018, 4, 1), date(2021, 12, 31)


def test_poisson_data_gives_a_ratio_near_one() -> None:
    """
    Counts drawn from Poisson(0.3) exceed the norm about as often as the norm expects.
    """
    cells = [CENTER, sorted(h3.grid_ring(CENTER, 1))[0]]
    rng = np.random.default_rng(7)
    days = [FIRST + timedelta(days=i) for i in range((LAST - FIRST).days + 1)]
    draws: list[list[int]] = rng.poisson(0.3, size=(len(cells), len(days))).tolist()
    counts = {(c, d): n for c, row in zip(cells, draws, strict=True) for d, n in zip(days, row, strict=True) if n > 0}
    cell_day = cell_days(counts)
    coverage = coverage_rows(availability(date(2018, 1, 1), LAST))
    method = norm.NormMethod(shrink_days=30.0)
    results = norm_check.leave_one_year_out(coverage, cell_day, grid_frame(cells), [method], years=(2019, 2020))
    summary = norm_check.summarize(results).row(0, named=True)
    assert summary["cell_days"] == 2 * (365 + 366)
    assert 0.8 < summary["ratio"] < 1.25
    assert summary["passes"]
    assert set(results["cell_class"].unique().to_list()) == {"other"}
    assert results.filter(pl.col("expected") <= 0).is_empty()
