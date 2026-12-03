"""
LightGBM hyperparameter search with Optuna on the last rolling-origin folds (never on the hold-out).

The objective is the mean PR-AUC of the raw scores over the chosen folds (calibration is monotone, so it does not change
the ranking). The sampler is seeded; each trial is a nested MLflow run, and the parent run holds the best parameters,
which `firms-ua final --params` then uses.
"""

import logging
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any, Final

import numpy as np
import optuna
import polars as pl

from firms_ua.ml import metrics, tracking
from firms_ua.ml.data import ALL_TARGETS, FEATURES, Subsample, load_full, load_training, select_target
from firms_ua.ml.models import build
from firms_ua.ml.split import Fold, rolling_folds
from firms_ua.ml.train import Backtest, spec_params
from firms_ua.storage.base import Storage

logger = logging.getLogger(__name__)

TUNING_FOLDS: Final = 2
DEFAULT_TRIALS: Final = 40


@dataclass(frozen=True, slots=True, kw_only=True)
class TuneSpec:
    """
    What to tune.
    """

    snapshot: str
    target: str = "y_bin_h1"
    trials: int = DEFAULT_TRIALS
    folds: Sequence[Fold] = field(default_factory=lambda: rolling_folds()[-TUNING_FOLDS:])
    sample: Subsample = field(default_factory=Subsample)
    seed: int = 0
    n_jobs: int = -1


def suggest(trial: optuna.Trial) -> dict[str, Any]:
    """
    Return one point of the search space.
    """
    return {
        "learning_rate": trial.suggest_float("learning_rate", 0.01, 0.2, log=True),
        "num_leaves": trial.suggest_int("num_leaves", 15, 255, log=True),
        "min_data_in_leaf": trial.suggest_int("min_data_in_leaf", 20, 2000, log=True),
        "feature_fraction": trial.suggest_float("feature_fraction", 0.5, 1.0),
        "bagging_fraction": trial.suggest_float("bagging_fraction", 0.5, 1.0),
        "lambda_l2": trial.suggest_float("lambda_l2", 1e-3, 100.0, log=True),
        "n_estimators": trial.suggest_int("n_estimators", 100, 1500, log=True),
    }


def fold_score(params: dict[str, Any], train: pl.DataFrame, valid: pl.DataFrame, target: str, sample: Subsample, n_jobs: int) -> float:
    """
    Return the PR-AUC of LightGBM with `params` on one fold (raw scores).
    """
    model = build("lightgbm", n_jobs=n_jobs, **params)
    model.fit(select_target(train, target, sample), target)
    rows = select_target(valid, target)
    y = rows[target].cast(pl.Int8).to_numpy()
    return metrics.evaluate(rows["forecast_date"].to_numpy(), y, model.predict(rows))["pr_auc"]


def run_tuning(store: Storage, spec: TuneSpec) -> dict[str, Any]:
    """
    Run the search, log it to MLflow and return the best parameters.
    """
    tracking.configure()
    data = [
        (
            load_training(store, spec.snapshot, f.train_first, f.train_last, spec.sample, targets=ALL_TARGETS),
            load_full(store, spec.snapshot, f.valid_first, f.valid_last, FEATURES, [spec.target]),
        )
        for f in spec.folds
    ]
    kind, horizon = spec.target.rsplit("_h", 1)
    tags = {"data.snapshot_id": spec.snapshot, "model": "lightgbm", "target": kind, "horizon": horizon, "kind": "tuning"}
    shared = spec_params(Backtest(snapshot=spec.snapshot, folds=spec.folds, sample=spec.sample))
    with tracking.run(f"tune-lightgbm-{spec.target}", tags, {**shared, "trials": spec.trials, "sampler": "TPE", "sampler_seed": spec.seed}):

        def objective(trial: optuna.Trial) -> float:
            params = suggest(trial)
            scores = [fold_score(params, train, valid, spec.target, spec.sample, spec.n_jobs) for train, valid in data]
            value = float(np.mean(scores))
            with tracking.run(f"trial-{trial.number}", {**tags, "trial": str(trial.number)}, params, nested=True):
                tracking.log_metrics({"mean_pr_auc": value, **{f"pr_auc_{f.name}": s for f, s in zip(spec.folds, scores, strict=True)}})
            logger.info("trial %d: mean PR-AUC %.4f", trial.number, value)
            return value

        optuna.logging.set_verbosity(optuna.logging.WARNING)
        study = optuna.create_study(direction="maximize", sampler=optuna.samplers.TPESampler(seed=spec.seed))
        study.optimize(objective, n_trials=spec.trials)
        tracking.log_metrics({"best_mean_pr_auc": study.best_value})
        tracking.log_dict(study.best_params, "best_params.json")
    return dict(study.best_params)
