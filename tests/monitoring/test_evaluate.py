"""
Scoring one target day.
"""

from datetime import date

import numpy as np
import polars as pl
import pytest

from firms_ua.monitoring.evaluate import average_precision, capture_top, score_target_day

T = date(2026, 12, 4)


def test_average_precision_and_capture_by_hand() -> None:
    """
    Ranking [hit, miss, hit]: precision at the hits 1 and 2/3, so AP = 5/6; the top cell holds one of two events.
    """
    y = np.array([1, 0, 1, 0])
    p = np.array([0.9, 0.8, 0.7, 0.1])
    assert average_precision(y, p) == pytest.approx(5 / 6)
    assert capture_top(y, p, share=0.25) == pytest.approx(0.5)
    assert average_precision(np.zeros(3), np.ones(3)) is None
    assert capture_top(np.zeros(3), np.ones(3)) is None


def test_score_target_day_per_forecast_and_event() -> None:
    """
    Two forecasts (h1 issued on T, h2 issued on T-1) of three cells; a cell without truth is dropped for that event.
    """
    forecasts = pl.DataFrame(
        {
            "h3_r6": [1, 2, 3, 1, 2, 3],
            "horizon": [1, 1, 1, 2, 2, 2],
            "forecast_date": [T] * 3 + [date(2026, 12, 3)] * 3,
            "p_any": [0.5, 0.1, 0.0, 0.2, 0.2, 0.2],
            "p_excess": [0.1] * 6,
            "model_any": ["firms_bin_h1/1"] * 3 + ["firms_bin_h2/1"] * 3,
            "model_excess": ["firms_excess_h1/1"] * 3 + ["firms_excess_h2/1"] * 3,
        },
        schema_overrides={"h3_r6": pl.UInt64, "horizon": pl.UInt8},
    )
    truth = pl.DataFrame(
        {"h3_r6": [1, 2, 3], "y_bin_h1": [True, False, False], "y_excess_h1": [True, None, False]},
        schema_overrides={"h3_r6": pl.UInt64},
    )
    scores = score_target_day(forecasts, truth)
    assert scores.height == 4
    h1_any = scores.filter(pl.col("horizon") == 1, pl.col("event") == "any").row(0, named=True)
    assert h1_any["n_cells"] == 3
    assert h1_any["n_events"] == 1
    assert h1_any["expected"] == pytest.approx(0.6)
    assert h1_any["brier"] == pytest.approx((0.25 + 0.01 + 0.0) / 3)
    assert h1_any["model"] == "firms_bin_h1/1"
    h1_excess = scores.filter(pl.col("horizon") == 1, pl.col("event") == "excess").row(0, named=True)
    assert h1_excess["n_cells"] == 2
