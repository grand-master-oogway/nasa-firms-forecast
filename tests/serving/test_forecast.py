"""
Forecast rows from daily features and their checks.
"""

from datetime import date

import numpy as np
import polars as pl
import pytest

from firms_ua.ml.bundle import served_names
from firms_ua.serving.forecast import check_forecast, forecast_rows, summary


class Ramp:
    """
    Forecasts by cell order, so rows can be traced back to cells.
    """

    snapshot = "snap"

    def __init__(self, scale: float) -> None:
        """
        Keep the scale.
        """
        self.scale = scale

    def predict(self, rows: pl.DataFrame) -> np.ndarray:
        """
        Return `scale * (row index + 1)`.
        """
        return self.scale * np.arange(1, rows.height + 1)


def champions() -> dict[str, tuple[Ramp, str]]:
    """
    p_any = 0.1, 0.2; p_excess = 0.01, 0.02 for the two cells.
    """
    return {t: (Ramp(0.1 if t.startswith("y_bin") else 0.01), f"{n}/7") for t, n in served_names().items()}


def features() -> pl.DataFrame:
    """
    Two cells of forecast date 2026-07-01.
    """
    return pl.DataFrame({"h3_r6": [11, 22], "forecast_date": [date(2026, 7, 1)] * 2}, schema_overrides={"h3_r6": pl.UInt64})


def test_rows_per_cell_and_horizon() -> None:
    """
    Each cell keeps its own probabilities at every horizon, and the target day moves with the horizon.
    """
    rows = forecast_rows(features(), champions(), "run")
    assert rows.height == 10
    assert check_forecast(rows, 2) == []
    h2 = rows.filter(pl.col("horizon") == 2).sort("h3_r6")
    assert h2["p_any"].to_list() == [pytest.approx(0.1), pytest.approx(0.2)]
    assert h2["target_date"].unique().to_list() == [date(2026, 7, 2)]
    assert h2["model_any"].unique().to_list() == ["firms_bin_h2/7"]
    assert summary(rows)["mean_p_excess_h1"] == pytest.approx(0.015)


def test_checks_find_bad_rows() -> None:
    """
    A NaN, a probability above 1 and a missing horizon are each reported.
    """
    rows = forecast_rows(features(), champions(), "run")
    nan = rows.with_columns(pl.when(pl.col("horizon") == 1).then(float("nan")).otherwise(pl.col("p_any")).alias("p_any"))
    assert check_forecast(nan, 2) == ["p_any has nulls or NaN"]
    high = rows.with_columns(pl.col("p_excess") * 100)
    assert check_forecast(high, 2) == ["p_excess outside [0, 1]"]
    assert check_forecast(rows.filter(pl.col("horizon") != 5), 2) == ["8 rows, expected 2 cells x 5 horizons"]


def test_one_forecast_date_only() -> None:
    """
    Features of two dates are refused.
    """
    two = pl.concat([features(), features().with_columns(pl.lit(date(2026, 7, 2)).alias("forecast_date"))])
    with pytest.raises(ValueError, match="one forecast date"):
        forecast_rows(two, champions(), "run")
