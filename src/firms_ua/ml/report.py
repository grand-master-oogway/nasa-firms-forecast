"""
Markdown tables for `docs/results/` from a backtest's per-fold metrics (the CSV `firms-ua backtest --out` writes).
"""

from typing import Final

import polars as pl

from firms_ua.ml.final import BASELINES

_METRICS: Final = ("pr_auc", "pr_auc_lift", "capture_top5pct", "precision_top1pct", "brier_skill", "roc_auc")


def model_table(folds: pl.DataFrame) -> pl.DataFrame:
    """
    Return, per target and model, the mean and spread over folds, and the PR-AUC lift over the best baseline.
    """
    means = folds.group_by("target", "model").agg(
        *(pl.col(m).mean().alias(m) for m in _METRICS), pl.col("pr_auc").std().alias("pr_auc_sd"), pl.len().alias("folds")
    )
    best = means.filter(pl.col("model").is_in(BASELINES)).group_by("target").agg(pl.col("pr_auc").max().alias("best_baseline_pr_auc"))
    return (
        means.join(best, on="target", how="left")
        .with_columns((pl.col("pr_auc") / pl.col("best_baseline_pr_auc")).alias("lift"))
        .sort("target", "pr_auc", descending=[False, True])
    )


def to_markdown(table: pl.DataFrame, digits: int = 4) -> str:
    """
    Return a GitHub markdown table (floats rounded to `digits`).
    """
    columns = table.columns
    lines = ["| " + " | ".join(columns) + " |", "|" + "---|" * len(columns)]
    for row in table.iter_rows():
        cells = [f"{v:.{digits}f}" if isinstance(v, float) else str(v) for v in row]
        lines.append("| " + " | ".join(cells) + " |")
    return "\n".join(lines) + "\n"


def backtest_report(folds: pl.DataFrame, snapshot: str) -> str:
    """
    Return the markdown report of one backtest: one table per target kind, models by mean PR-AUC.
    """
    table = model_table(folds)
    parts = [
        f"# Backtest of snapshot `{snapshot}`\n",
        "Mean over rolling-origin folds; `lift` = PR-AUC / best baseline's PR-AUC. Probabilities are calibrated by "
        "monthly cross-fitting inside each validation window.\n",
    ]
    for kind in ("y_bin", "y_excess"):
        part = table.filter(pl.col("target").str.starts_with(kind))
        if part.height:
            parts.append(f"\n## {kind}\n\n" + to_markdown(part.drop("best_baseline_pr_auc")))
    return "".join(parts)
