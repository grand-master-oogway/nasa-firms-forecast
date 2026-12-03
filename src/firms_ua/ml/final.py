"""
The final models: one fit per target and horizon, calibrated, scored once on the hold-out, registered in MLflow.

For every target column (`y_bin_h1` .. `y_excess_h5`):

1. the model trains on the development rows up to the last fold's cut-off (all positives, sampled negatives);
2. its calibrator is fitted on the full rows of the calibration window (cut-off + purge .. `DEV_LAST`);
3. the calibrated model and the baselines (same training rows, same calibration) are scored once on the hold-out
   (`HOLDOUT_FIRST` onwards); the hold-out is never used to choose anything else;
4. the bundle (model, calibrator, features, snapshot) is registered as a new version of `firms_<kind>_h<h>`. It takes
   the `champion` alias only when asked (`promote`) and only if it beats every baseline on hold-out PR-AUC without a
   worse Brier score than the best baseline; the decision and its numbers are logged with the run.
"""

import logging
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date
from typing import Any, Final

import numpy as np
import polars as pl

from firms_ua.datacatalog.gold import HORIZONS, Features
from firms_ua.ml import calibrate, metrics, tracking
from firms_ua.ml.bundle import ForecastModel, registered_name
from firms_ua.ml.data import ALL_TARGETS, FEATURES, Subsample, Target, load_full, load_training, select_target, target_column
from firms_ua.ml.models import build
from firms_ua.ml.split import Fold, final_split
from firms_ua.ml.train import Backtest, spec_params
from firms_ua.storage.base import Storage

logger = logging.getLogger(__name__)

BASELINES: Final = ("persistence", "cell_rate", "seasonal_rate")


@dataclass(frozen=True, slots=True, kw_only=True)
class FinalSpec:
    """
    What to fit and register.
    """

    snapshot: str
    model: str = "lightgbm"
    params: Mapping[str, Any] = field(default_factory=dict)
    targets: Sequence[Target] = tuple(Target)
    horizons: Sequence[int] = HORIZONS
    sample: Subsample = field(default_factory=Subsample)
    promote: bool = False


@dataclass(frozen=True, slots=True, kw_only=True)
class Decision:
    """
    The promotion rule's verdict for one target.
    """

    promote: bool
    reason: str


def last_forecast_date(store: Storage, snapshot: str) -> date:
    """
    Return the last forecast date of a snapshot.

    Raises:
        ValueError: If the snapshot has no rows.
    """
    last = Features.scan_dataset(store).filter(pl.col("snapshot") == snapshot).select(pl.col("forecast_date").max()).collect().item()
    if not isinstance(last, date):
        msg = f"snapshot {snapshot} has no rows"
        raise ValueError(msg)
    return last


def decide(candidate: Mapping[str, float], baselines: Mapping[str, Mapping[str, float]]) -> Decision:
    """
    Promote when the candidate's hold-out PR-AUC beats every baseline and its Brier score is not worse than the best.
    """
    best_pr = max(b["pr_auc"] for b in baselines.values())
    best_brier = min(b["brier"] for b in baselines.values())
    if not candidate["pr_auc"] > best_pr:
        return Decision(promote=False, reason=f"PR-AUC {candidate['pr_auc']:.4f} does not beat the best baseline {best_pr:.4f}")
    if candidate["brier"] > best_brier:
        return Decision(promote=False, reason=f"Brier {candidate['brier']:.6f} is worse than the best baseline {best_brier:.6f}")
    return Decision(
        promote=True, reason=f"PR-AUC {candidate['pr_auc']:.4f} > {best_pr:.4f}, Brier {candidate['brier']:.6f} <= {best_brier:.6f}"
    )


def fit_bundle(
    name: str, params: Mapping[str, Any], train: pl.DataFrame, calib: pl.DataFrame, target: str, sample: Subsample, snapshot: str
) -> ForecastModel:
    """
    Fit `name` on the training subsample and its calibrator on the full calibration rows.
    """
    model = build(name, **params)
    model.fit(select_target(train, target, sample), target)
    rows = select_target(calib, target)
    calibrator = calibrate.fit_calibrator(model.predict(rows), rows[target].cast(pl.Int8).to_numpy())
    return ForecastModel(target=target, model=model, calibrator=calibrator, features=FEATURES, snapshot=snapshot)


def score(bundle: ForecastModel, holdout: pl.DataFrame) -> tuple[dict[str, float], np.ndarray, np.ndarray]:
    """
    Return the hold-out metrics of a bundle (ranking on raw scores), with the outcomes and probabilities.
    """
    rows = select_target(holdout, bundle.target)
    y = rows[bundle.target].cast(pl.Int8).to_numpy()
    scores = bundle.model.predict(rows)
    p = bundle.calibrator.apply(scores)
    return metrics.evaluate(rows["forecast_date"].to_numpy(), y, p, scores=scores), y, p


def run_final(store: Storage, spec: FinalSpec) -> pl.DataFrame:
    """
    Fit, score, register (and optionally promote) one model per target and horizon; return the hold-out metrics.
    """
    tracking.configure()
    calibration, holdout = final_split()
    holdout = Fold(
        name=holdout.name,
        train_first=holdout.train_first,
        train_last=holdout.train_last,
        valid_first=holdout.valid_first,
        valid_last=last_forecast_date(store, spec.snapshot),
    )
    columns = [target_column(t, h) for t in spec.targets for h in spec.horizons]
    logger.info("final: train %s..%s, calibrate %s..%s, hold-out %s..%s", calibration.train_first, calibration.train_last,
                calibration.valid_first, calibration.valid_last, holdout.valid_first, holdout.valid_last)  # fmt: skip
    train = load_training(store, spec.snapshot, calibration.train_first, calibration.train_last, spec.sample, targets=ALL_TARGETS)
    calib = load_full(store, spec.snapshot, calibration.valid_first, calibration.valid_last, FEATURES, columns)
    test = load_full(store, spec.snapshot, holdout.valid_first, holdout.valid_last, FEATURES, columns)
    shared = {
        **spec_params_final(spec, calibration, holdout),
        "model": spec.model,
        **{f"model.{k}": v for k, v in spec.params.items()},
    }
    out = []
    for target in columns:
        kind, horizon = target.rsplit("_h", 1)
        name = registered_name(Target(kind), int(horizon))
        bundle = fit_bundle(spec.model, spec.params, train, calib, target, spec.sample, spec.snapshot)
        candidate, y, p = score(bundle, test)
        baselines = {b: score(fit_bundle(b, {}, train, calib, target, spec.sample, spec.snapshot), test)[0] for b in BASELINES}
        decision = decide(candidate, baselines)
        tags = {"data.snapshot_id": spec.snapshot, "model": spec.model, "target": kind, "horizon": horizon, "kind": "final"}
        with tracking.run(f"final-{spec.model}-{target}", tags, {**shared, "target": kind, "horizon": int(horizon)}):
            tracking.log_metrics(candidate, prefix="holdout_")
            for b, values in baselines.items():
                tracking.log_metrics(values, prefix=f"holdout_{b}_")
            tracking.log_table(metrics.reliability(y, p), "reliability_holdout.csv")
            if importance := feature_importance(bundle):
                tracking.log_table(pl.DataFrame({"feature": list(importance), "gain": list(importance.values())}), "importance.csv")
            version = tracking.register(bundle, name, champion=spec.promote and decision.promote)
            tracking.log_dict(
                {"promote_requested": spec.promote, "passes_rule": decision.promote, "reason": decision.reason, "version": version},
                "promotion.json",
            )
        logger.info("%s v%s: %s (%s)", name, version, "champion" if spec.promote and decision.promote else "registered", decision.reason)
        best = max(baselines, key=lambda b: baselines[b]["pr_auc"])
        out.append(
            {
                "target": target,
                "registered": f"{name}/{version}",
                "champion": spec.promote and decision.promote,
                "pr_auc": candidate["pr_auc"],
                "brier": candidate["brier"],
                "precision_top1pct": candidate["precision_top1pct"],
                "best_baseline": best,
                "baseline_pr_auc": baselines[best]["pr_auc"],
                "reason": decision.reason,
            }
        )
    return pl.DataFrame(out)


def spec_params_final(spec: FinalSpec, calibration: Fold, holdout: Fold) -> dict[str, Any]:
    """
    Return the parameters every final run shares (the backtest's, with this split instead of the folds).
    """
    shared = spec_params(Backtest(snapshot=spec.snapshot, folds=[calibration], sample=spec.sample))
    shared |= {
        "validation_scheme": "final: train to the last cut-off, calibrate on the window to DEV_LAST, score the hold-out once",
        "train_window": f"{calibration.train_first}..{calibration.train_last}",
        "calibration_window": f"{calibration.valid_first}..{calibration.valid_last}",
        "holdout_window": f"{holdout.valid_first}..{holdout.valid_last}",
        "promotion_rule": "hold-out PR-AUC above every baseline and Brier not above the best baseline",
    }
    shared.pop("folds", None)
    shared.pop("n_origins", None)
    return shared


def feature_importance(bundle: ForecastModel) -> dict[str, float]:
    """
    Return gain importance per feature for tree models (empty for others).
    """
    booster = getattr(bundle.model, "booster", None)
    if booster is None:
        return {}
    gains = booster.feature_importance(importance_type="gain")
    return dict(sorted(zip(booster.feature_name(), (float(g) for g in gains), strict=True), key=lambda kv: -kv[1]))
