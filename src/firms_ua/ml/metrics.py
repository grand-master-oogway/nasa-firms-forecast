"""
Metrics for rare-event daily forecasts (base rate about 0.4%): ranking, probability quality and a top-k view per day.

| Metric | Why |
|---|---|
| `pr_auc` (average precision) | main ranking metric at a low base rate |
| `brier`, `log_loss` | quality of the calibrated probabilities the map colours |
| `precision_top1pct` | of the top 1% of cells each day (172 of 17,210), the share that had the event; mean over days |
| `roc_auc` | for comparability only (flattered by the many easy negatives) |
| `pr_auc_lift` | PR-AUC / base rate: how many times better than random (random PR-AUC equals the base rate, not 0.5) |
| `capture_top{1,5,10}pct` | share of all events that fall in each day's top 1 / 5 / 10% of cells: what a risk map catches |
| `brier_skill` | 1 - Brier / Brier of always forecasting the window's base rate (0: no better, 1: perfect) |

Ranking metrics (`pr_auc`, `roc_auc`, `precision_top1pct`) are computed on the model's raw scores, probability metrics
(`brier`, `log_loss`, `mean_p`) on the calibrated probabilities. Calibration is fitted per month (cross-fitting), so
pooling calibrated values of different months would mix several monotone maps and distort the ranking: on the last
fold of snapshot 20261202-a9606692 it took persistence's ROC-AUC from 0.579 to 0.508.
"""

import math
from typing import Final

import numpy as np
import polars as pl
from sklearn.metrics import average_precision_score, brier_score_loss, log_loss, roc_auc_score

TOP_SHARE: Final = 0.01
CAPTURE_SHARES: Final = (0.01, 0.05, 0.10)
_EPS: Final = 1e-7


def _top_rows(days: np.ndarray, y: np.ndarray, p: np.ndarray, share: float) -> pl.DataFrame:
    frame = pl.DataFrame({"day": days, "y": y.astype(np.float64), "p": p})
    return frame.with_columns(
        pl.col("p").rank("ordinal", descending=True).over("day").alias("_rank"), pl.len().over("day").alias("_n")
    ).filter(pl.col("_rank") <= (pl.col("_n") * share).ceil().clip(lower_bound=1))


def precision_at_top(days: np.ndarray, y: np.ndarray, p: np.ndarray, share: float = TOP_SHARE) -> float:
    """
    Return the mean over days of the event share among each day's top `share` of rows by `p` (at least one row).
    """
    per_day = _top_rows(days, y, p, share).group_by("day").agg(pl.col("y").mean())
    return per_day.select(pl.col("y").mean().cast(pl.Float64)).item() if per_day.height else math.nan


def capture_at_top(days: np.ndarray, y: np.ndarray, p: np.ndarray, share: float) -> float:
    """
    Return the share of all events that fall within each day's top `share` of rows by `p`.
    """
    total = float(y.sum())
    if not total:
        return math.nan
    return float(_top_rows(days, y, p, share)["y"].sum()) / total


def evaluate(days: np.ndarray, y: np.ndarray, p: np.ndarray, scores: np.ndarray | None = None) -> dict[str, float]:
    """
    Return every metric of binary outcomes `y` (one value per row; `days` per row).

    Args:
        days: Forecast date of each row (for the per-day top 1%).
        y: Outcomes, 0 or 1.
        p: Calibrated probabilities (probability metrics).
        scores: Raw model scores for the ranking metrics; default `p`.
    """
    y = y.astype(np.int8)
    rank = p if scores is None else scores
    n_pos = int(y.sum())
    both = 0 < n_pos < y.size
    q = np.clip(p, _EPS, 1 - _EPS)
    out = {
        "pr_auc": float(average_precision_score(y, rank)) if both else math.nan,
        "roc_auc": float(roc_auc_score(y, rank)) if both else math.nan,
        "brier": float(brier_score_loss(y, q)),
        "log_loss": float(log_loss(y, q, labels=[0, 1])),
        "precision_top1pct": precision_at_top(days, y, rank),
        **{f"capture_top{round(share * 100)}pct": capture_at_top(days, y, rank, share) for share in CAPTURE_SHARES},
        "base_rate": float(y.mean()) if y.size else math.nan,
        "mean_p": float(p.mean()) if p.size else math.nan,
        "n_rows": float(y.size),
        "n_pos": float(n_pos),
    }
    base = out["base_rate"]
    out["pr_auc_lift"] = out["pr_auc"] / base if base > 0 else math.nan
    reference = base * (1 - base)
    out["brier_skill"] = 1 - out["brier"] / reference if reference > 0 else math.nan
    return out


def reliability(y: np.ndarray, p: np.ndarray, bins: int = 10) -> pl.DataFrame:
    """
    Return the reliability table: rows split into `bins` quantile bins of `p`, mean predicted and observed per bin.
    """
    frame = pl.DataFrame({"y": y.astype(np.float64), "p": p})
    edges = frame.select(pl.col("p").rank("ordinal").alias("_r"))["_r"].to_numpy()
    bin_id = np.minimum((edges - 1) * bins // max(len(edges), 1), bins - 1)
    return (
        frame.with_columns(pl.Series("bin", bin_id))
        .group_by("bin")
        .agg(pl.len().alias("n"), pl.col("p").mean().alias("mean_p"), pl.col("y").mean().alias("observed"))
        .sort("bin")
    )
