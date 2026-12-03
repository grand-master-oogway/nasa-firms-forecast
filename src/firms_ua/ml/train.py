"""
Backtests: every model of the ladder, for each target and horizon, on the same rolling-origin folds of one snapshot.

Per fold, the training rows (all positives plus the negative sample) and the full validation rows are loaded once and
shared by every model, target and horizon. A model is fitted on its target's subsample, scored on the full validation
window, calibrated by monthly cross-fitting, and measured. MLflow gets one parent run per (model, target, horizon) with
the mean over folds, and one nested run per fold.
"""

import logging
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

import polars as pl

from firms_ua.datacatalog.gold import HORIZONS
from firms_ua.gold import norm, panel
from firms_ua.ml import calibrate, metrics, tracking
from firms_ua.ml.data import ALL_TARGETS, FEATURES, Subsample, Target, load_full, load_training, select_target, target_column
from firms_ua.ml.models import LADDER, build
from firms_ua.ml.split import FOLD_MONTHS, PURGE_DAYS, Fold, rolling_folds
from firms_ua.storage.base import Storage

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True, kw_only=True)
class Backtest:
    """
    What to run.
    """

    snapshot: str
    models: Sequence[str] = LADDER
    targets: Sequence[Target] = tuple(Target)
    horizons: Sequence[int] = HORIZONS
    folds: Sequence[Fold] = field(default_factory=rolling_folds)
    sample: Subsample = field(default_factory=Subsample)
    model_params: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)


def score_fold(
    name: str, params: Mapping[str, Any], train: pl.DataFrame, valid: pl.DataFrame, target: str, sample: Subsample
) -> dict[str, float]:
    """
    Fit `name` on the target's training subsample and measure it on the full validation rows.

    Metrics use the probabilities calibrated by monthly cross-fitting; `pr_auc_raw` is the PR-AUC of the raw scores.
    """
    model = build(name, **params)
    model.fit(select_target(train, target, sample), target)
    rows = select_target(valid, target)
    scores = model.predict(rows)
    y = rows[target].cast(pl.Int8).to_numpy()
    months = rows["forecast_date"].dt.strftime("%Y-%m").to_numpy()
    calibrated = calibrate.cross_fit(scores, y, months)
    values = metrics.evaluate(rows["forecast_date"].to_numpy(), y, calibrated)
    values["pr_auc_raw"] = metrics.evaluate(rows["forecast_date"].to_numpy(), y, scores)["pr_auc"]
    return values


def spec_params(spec: Backtest) -> dict[str, Any]:
    """
    Return the parameters every run of the backtest shares.
    """
    return {
        "feature_spec_version": panel.FEATURE_SPEC_VERSION,
        "norm_method": norm.DEFAULT_METHOD.version,
        "h3_res": 6,
        "period": "Kyiv day",
        "validation_scheme": f"rolling origin, expanding, {FOLD_MONTHS}-month windows, purge {PURGE_DAYS} days",
        "n_origins": len(spec.folds),
        "folds": [f"{f.name}:{f.train_last}..{f.valid_first}..{f.valid_last}" for f in spec.folds],
        "negative_rate": spec.sample.negative_rate,
        "random_seed": spec.sample.seed,
        "n_features": len(FEATURES),
        "features": list(FEATURES),
        "calibration": "isotonic (Platt below 1000 positives), cross-fitted by month",
    }


def run_backtest(store: Storage, spec: Backtest) -> pl.DataFrame:
    """
    Run the backtest, log it to MLflow and return one row per model, target, horizon and fold.
    """
    tracking.configure()
    columns = sorted({target_column(t, h) for t in spec.targets for h in spec.horizons})
    rows: list[dict[str, Any]] = []
    for fold in spec.folds:
        logger.info("fold %s: train %s..%s, valid %s..%s", fold.name, fold.train_first, fold.train_last, fold.valid_first, fold.valid_last)
        train = load_training(store, spec.snapshot, fold.train_first, fold.train_last, spec.sample, targets=ALL_TARGETS)
        valid = load_full(store, spec.snapshot, fold.valid_first, fold.valid_last, FEATURES, columns)
        for target in columns:
            for name in spec.models:
                values = score_fold(name, spec.model_params.get(name, {}), train, valid, target, spec.sample)
                rows.append({"model": name, "target": target, "fold": fold.name, **values})
                logger.info("%s %s %s: pr_auc %.4f brier %.6f", fold.name, target, name, values["pr_auc"], values["brier"])
        del train, valid
    table = pl.DataFrame(rows)
    _log(spec, table)
    return table


def _log(spec: Backtest, table: pl.DataFrame) -> None:
    """
    One parent run per (model, target) with fold means; one nested run per fold.
    """
    shared = spec_params(spec)
    metric_cols = [c for c in table.columns if c not in ("model", "target", "fold")]
    for (name, target), part in table.group_by("model", "target", maintain_order=True):
        target_kind, horizon = str(target).rsplit("_h", 1)
        tags = {"data.snapshot_id": spec.snapshot, "model": str(name), "target": target_kind, "horizon": horizon, "kind": "backtest"}
        params = {**shared, "model": name, "target": target_kind, "horizon": int(horizon), **spec.model_params.get(str(name), {})}
        with tracking.run(f"{name}-{target}", tags, params):
            means = part.select(pl.col(c).cast(pl.Float64).mean() for c in metric_cols).row(0, named=True)
            tracking.log_metrics({c: float("nan") if v is None else v for c, v in means.items()}, prefix="mean_")
            tracking.log_table(part, "folds.csv")
            for row in part.iter_rows(named=True):
                with tracking.run(f"{name}-{target}-{row['fold']}", {**tags, "fold": row["fold"]}, {"fold": row["fold"]}, nested=True):
                    tracking.log_metrics({c: row[c] for c in metric_cols})


def summarize(table: pl.DataFrame) -> pl.DataFrame:
    """
    Return the mean metrics over folds per model and target, best PR-AUC first within each target.
    """
    return (
        table.group_by("target", "model")
        .agg(
            pl.col("pr_auc").mean(),
            pl.col("brier").mean(),
            pl.col("precision_top1pct").mean(),
            pl.col("roc_auc").mean(),
            pl.len().alias("folds"),
        )
        .sort("target", "pr_auc", descending=[False, True])
    )
