"""
Baselines: the bar every learned model has to clear, on the same folds.

- `Persistence`: tomorrow looks like yesterday (any detection on D-1; for excess, any excess day in D-28..D-1).
- `CellRate`: the cell's share of active (or excess) days over D-28..D-1.
- `SeasonalRate`: the cell's target rate in the same week of the year in the training data (earlier war years).
"""

from typing import Any, Final

import numpy as np
import polars as pl

from firms_ua.gold.norm import week_of_year

_WINDOW: Final = 28.0


def _is_excess(target: str) -> bool:
    return target.startswith("y_excess")


def _horizon(target: str) -> int:
    return int(target.rsplit("_h", 1)[1])


class Persistence:
    """
    Score 1 if the cell was active on D-1 (excess: had an excess day in D-28..D-1), else 0; null history counts as 0.
    """

    name = "persistence"

    def __init__(self) -> None:
        """
        No parameters.
        """
        self._column = "y_bin_lag1"

    def fit(self, rows: pl.DataFrame, target: str) -> None:  # noqa: ARG002  (same interface as learned models)
        """
        Choose the column for the target kind.
        """
        self._column = "excess_days28" if _is_excess(target) else "y_bin_lag1"

    def predict(self, rows: pl.DataFrame) -> np.ndarray:
        """
        Return 0 or 1 per row.
        """
        return rows.select((pl.col(self._column).fill_null(0) > 0).cast(pl.Float64)).to_series().to_numpy()

    def params(self) -> dict[str, Any]:
        """
        Return the column used.
        """
        return {"column": self._column}


class CellRate:
    """
    Score = active days (excess: excess days) over D-28..D-1, divided by 28.
    """

    name = "cell_rate"

    def __init__(self) -> None:
        """
        No parameters.
        """
        self._column = "active_days28"

    def fit(self, rows: pl.DataFrame, target: str) -> None:  # noqa: ARG002  (same interface as learned models)
        """
        Choose the column for the target kind.
        """
        self._column = "excess_days28" if _is_excess(target) else "active_days28"

    def predict(self, rows: pl.DataFrame) -> np.ndarray:
        """
        Return the rate per row.
        """
        return rows.select((pl.col(self._column).fill_null(0) / _WINDOW).clip(0.0, 1.0).cast(pl.Float64)).to_series().to_numpy()

    def params(self) -> dict[str, Any]:
        """
        Return the column used.
        """
        return {"column": self._column, "window_days": _WINDOW}


class SeasonalRate:
    """
    Score = the cell's mean target in the target day's week of the year over the training rows.

    The mean is shrunk to the global mean with `prior_rows` pseudo-rows; cells and weeks without history get the
    global mean.

    Training rows are subsampled, so the rate is inflated by the same factor everywhere: ranking is unaffected, and
    calibration rescales it.
    """

    name = "seasonal_rate"

    def __init__(self, prior_rows: float = 5.0) -> None:
        """
        Keep the shrinkage strength.
        """
        self.prior_rows = prior_rows
        self._table = pl.DataFrame()
        self._global = 0.0
        self._horizon = 1

    def _week(self) -> pl.Expr:
        return week_of_year(pl.col("forecast_date") + pl.duration(days=self._horizon - 1)).alias("week_of_year")

    def fit(self, rows: pl.DataFrame, target: str) -> None:
        """
        Average the target per cell and target week.
        """
        self._horizon = _horizon(target)
        y = pl.col(target).cast(pl.Float64)
        self._global = float(rows.select(y.mean()).item() or 0.0)
        self._table = (
            rows.with_columns(self._week())
            .group_by("h3_r6", "week_of_year")
            .agg(y.sum().alias("_pos"), pl.len().alias("_n"))
            .select(
                "h3_r6",
                "week_of_year",
                ((pl.col("_pos") + self.prior_rows * self._global) / (pl.col("_n") + self.prior_rows)).alias("_rate"),
            )
        )

    def predict(self, rows: pl.DataFrame) -> np.ndarray:
        """
        Look up the rate of each row's cell and target week.
        """
        joined = (
            rows.select("h3_r6", "forecast_date")
            .with_columns(self._week())
            .join(self._table, on=["h3_r6", "week_of_year"], how="left", maintain_order="left")
        )
        return joined["_rate"].fill_null(self._global).to_numpy()

    def params(self) -> dict[str, Any]:
        """
        Return the shrinkage strength.
        """
        return {"prior_rows": self.prior_rows}
