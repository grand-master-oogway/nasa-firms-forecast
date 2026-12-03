"""
The daily forecast: champion models applied to one day's panel features, as one row per cell and horizon.
"""

from collections.abc import Mapping
from datetime import date, timedelta
from typing import Final, Protocol

import numpy as np
import polars as pl

from firms_ua.datacatalog.gold import HORIZONS
from firms_ua.datacatalog.serving import Forecast

PROBABILITIES: Final = ("p_any", "p_excess")


class Predictor(Protocol):
    """
    Anything with calibrated `predict` and the snapshot it was trained on (`ml.bundle.ForecastModel`).
    """

    @property
    def snapshot(self) -> str:
        """
        Return the training snapshot id.
        """
        ...

    def predict(self, rows: pl.DataFrame) -> np.ndarray:
        """
        Return one probability per row.
        """
        ...


type Champions = Mapping[str, tuple[Predictor, str]]


def forecast_rows(features: pl.DataFrame, champions: Champions, run_id: str) -> pl.DataFrame:
    """
    Return the `Forecast` rows of the forecast date in `features` (one date, target cells).

    Args:
        features: `FeaturesDaily` rows of one forecast date.
        champions: Target column (`y_bin_h1` .. `y_excess_h5`) -> (model, "name/version").
        run_id: The issuing run.

    Raises:
        ValueError: If `features` holds more than one forecast date.
    """
    dates = features["forecast_date"].unique()
    if dates.len() != 1:
        msg = f"expected one forecast date, got {dates.len()}"
        raise ValueError(msg)
    day: date = dates.item()
    keys = features.select("h3_r6")
    parts = []
    for h in HORIZONS:
        (any_model, any_ref), (excess_model, excess_ref) = champions[f"y_bin_h{h}"], champions[f"y_excess_h{h}"]
        parts.append(
            keys.with_columns(
                pl.lit(h, pl.UInt8).alias("horizon"),
                pl.lit(day + timedelta(days=h - 1)).alias("target_date"),
                pl.Series("p_any", any_model.predict(features), dtype=pl.Float32),
                pl.Series("p_excess", excess_model.predict(features), dtype=pl.Float32),
                pl.lit(any_ref).alias("model_any"),
                pl.lit(excess_ref).alias("model_excess"),
                pl.lit(any_model.snapshot).alias("snapshot"),
                pl.lit(run_id).alias("run_id"),
                pl.lit(day).alias("forecast_date"),
            )
        )
    return pl.concat(parts).select(Forecast.column_names()).sort("horizon", "h3_r6")


def check_forecast(rows: pl.DataFrame, n_cells: int) -> list[str]:
    """
    Return problems: a missing cell or horizon, a duplicate, a null, or a probability outside [0, 1].
    """
    problems = []
    if rows.height != n_cells * len(HORIZONS):
        problems.append(f"{rows.height} rows, expected {n_cells} cells x {len(HORIZONS)} horizons")
    if rows.select("h3_r6", "horizon").is_duplicated().any():
        problems.append("duplicate (cell, horizon)")
    for column in PROBABILITIES:
        values = rows[column]
        if values.null_count() or values.is_nan().any():
            problems.append(f"{column} has nulls or NaN")
        elif (values < 0).any() or (values > 1).any():
            problems.append(f"{column} outside [0, 1]")
    return problems


def summary(rows: pl.DataFrame) -> dict[str, float]:
    """
    Return the mean probabilities per horizon (metadata of the issuing run).
    """
    means = rows.group_by("horizon").agg(pl.col("p_any").mean(), pl.col("p_excess").mean()).sort("horizon")
    out = {}
    for h, any_, excess in means.iter_rows():
        out[f"mean_p_any_h{h}"] = float(any_)
        out[f"mean_p_excess_h{h}"] = float(excess)
    return out
