"""
Score the forecasts issued for one target day against what VIIRS then detected.
"""

from typing import Final

import numpy as np
import polars as pl

EVENTS: Final = {"any": ("p_any", "model_any", "y_bin_h1"), "excess": ("p_excess", "model_excess", "y_excess_h1")}
TOP_SHARE: Final = 0.05


def capture_top(y: np.ndarray, p: np.ndarray, share: float = TOP_SHARE) -> float | None:
    """
    Return the share of events among the `share` highest-probability cells (at least one cell); None without events.
    """
    total = int(y.sum())
    if total == 0:
        return None
    k = max(1, int(np.ceil(len(p) * share)))
    top = np.argsort(-p, kind="stable")[:k]
    return float(y[top].sum()) / total


def average_precision(y: np.ndarray, p: np.ndarray) -> float | None:
    """
    Return the average precision (PR-AUC as in training); None without events.
    """
    if int(y.sum()) == 0:
        return None
    order = np.argsort(-p, kind="stable")
    hits = y[order].astype(np.float64)
    precision = np.cumsum(hits) / np.arange(1, len(hits) + 1)
    return float((precision * hits).sum() / hits.sum())


def score_target_day(forecasts: pl.DataFrame, truth: pl.DataFrame) -> pl.DataFrame:
    """
    Score every (forecast date, horizon, event) of `forecasts` (rows with one target date) against `truth`.

    `truth` has `h3_r6`, `y_bin_h1` and `y_excess_h1` (nullable: no data that day); cells without a truth are dropped.
    """
    rows: list[dict[str, object]] = []
    joined = forecasts.join(truth.select("h3_r6", "y_bin_h1", "y_excess_h1"), on="h3_r6", how="inner")
    for (forecast_date, horizon), group in sorted(joined.group_by("forecast_date", "horizon"), key=lambda kv: kv[0]):
        for event, (p_col, model_col, y_col) in EVENTS.items():
            scored = group.filter(pl.col(y_col).is_not_null())
            if scored.is_empty():
                continue
            y = scored[y_col].cast(pl.Int8).to_numpy()
            p = scored[p_col].cast(pl.Float64).to_numpy()
            rows.append(
                {
                    "forecast_date": forecast_date,
                    "horizon": horizon,
                    "event": event,
                    "model": scored[model_col].first(),
                    "n_cells": scored.height,
                    "n_events": int(y.sum()),
                    "expected": float(p.sum()),
                    "brier": float(np.mean((p - y) ** 2)),
                    "pr_auc": average_precision(y, p),
                    "capture_top5pct": capture_top(y, p),
                }
            )
    schema = {
        "forecast_date": pl.Date,
        "horizon": pl.UInt8,
        "event": pl.String,
        "model": pl.String,
        "n_cells": pl.UInt32,
        "n_events": pl.UInt32,
        "expected": pl.Float64,
        "brier": pl.Float64,
        "pr_auc": pl.Float64,
        "capture_top5pct": pl.Float64,
    }
    return pl.DataFrame(rows, schema=schema)
