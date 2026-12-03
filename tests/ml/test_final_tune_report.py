"""
Final models (hold-out score, registration, promotion rule), the LightGBM search and the backtest report.
"""

import json
from datetime import date
from pathlib import Path

import mlflow
import polars as pl
import pytest
from test_backtest import write_snapshot

from firms_ua.ml import tracking
from firms_ua.ml.data import Subsample, Target
from firms_ua.ml.final import FinalSpec, decide, last_forecast_date, run_final
from firms_ua.ml.report import backtest_report, model_table
from firms_ua.ml.split import Fold
from firms_ua.ml.tune import TuneSpec, run_tuning

SNAP = "20260731-test"


@pytest.fixture
def store(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):  # noqa: ANN201  (a LocalStorage)
    """
    A synthetic snapshot of 2026-01..2026-07 (training, calibration window and hold-out) and a local MLflow store.
    """
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("MLFLOW_TRACKING_URI", f"sqlite:///{(tmp_path / 'mlflow.db').as_posix()}")
    return write_snapshot(tmp_path, date(2026, 1, 1), date(2026, 7, 31), snap=SNAP)


def test_decide() -> None:
    """
    Promotion needs a better PR-AUC than every baseline and a Brier score no worse than the best one.
    """
    baselines = {"persistence": {"pr_auc": 0.30, "brier": 0.010}, "cell_rate": {"pr_auc": 0.35, "brier": 0.012}}
    assert decide({"pr_auc": 0.40, "brier": 0.009}, baselines).promote
    assert not decide({"pr_auc": 0.34, "brier": 0.009}, baselines).promote
    assert "Brier" in decide({"pr_auc": 0.40, "brier": 0.011}, baselines).reason


def test_final_registers_and_promotes_only_by_the_rule(store) -> None:  # noqa: ANN001
    """
    One version per target; the champion alias follows the rule's verdict, and the champion serves its own predictions.
    """
    assert last_forecast_date(store, SNAP) == date(2026, 7, 31)
    spec = FinalSpec(
        snapshot=SNAP,
        params={"n_estimators": 20, "min_data_in_leaf": 5, "n_jobs": 1},
        targets=[Target.BIN],
        horizons=[1, 2],
        sample=Subsample(negative_rate=0.5),
        promote=True,
    )
    table = run_final(store, spec)
    assert table["target"].to_list() == ["y_bin_h1", "y_bin_h2"]
    assert table["registered"].to_list() == ["firms_bin_h1/1", "firms_bin_h2/1"]
    runs = mlflow.search_runs(experiment_names=["firms-ua/daily-r6"], output_format="list")
    assert {r.data.tags["kind"] for r in runs} == {"final"}
    assert all("holdout_pr_auc" in r.data.metrics and "holdout_persistence_pr_auc" in r.data.metrics for r in runs)
    for row in table.iter_rows(named=True):
        name = row["registered"].split("/")[0]
        if row["champion"]:
            assert tracking.load_champions({row["target"]: name})[row["target"]][1] == row["registered"]
        else:
            with pytest.raises(tracking.ChampionMissingError):
                tracking.load_champions({row["target"]: name})


def test_tuning_returns_the_best_trial(store) -> None:  # noqa: ANN001
    """
    Two seeded trials on one fold: the best parameters come back and every trial is a nested run.
    """
    fold = Fold(
        name="f", train_first=date(2026, 1, 1), train_last=date(2026, 4, 30), valid_first=date(2026, 5, 5), valid_last=date(2026, 6, 30)
    )
    best = run_tuning(store, TuneSpec(snapshot=SNAP, trials=2, folds=[fold], sample=Subsample(negative_rate=0.5), n_jobs=1))
    assert {"learning_rate", "num_leaves", "n_estimators"} <= set(best)
    runs = mlflow.search_runs(experiment_names=["firms-ua/daily-r6"], output_format="list")
    assert sum("mlflow.parentRunId" in r.data.tags for r in runs) == 2
    [parent] = [r for r in runs if "mlflow.parentRunId" not in r.data.tags]
    assert (
        json.loads(Path(mlflow.artifacts.download_artifacts(f"runs:/{parent.info.run_id}/best_params.json")).read_text(encoding="utf-8"))
        == best
    )


def test_report_lift_over_the_best_baseline() -> None:
    """
    Lift divides each model's mean PR-AUC by the best baseline's; the markdown has one section per target kind.
    """
    folds = pl.DataFrame(
        {
            "model": ["persistence", "cell_rate", "lightgbm"] * 2,
            "target": ["y_bin_h1"] * 6,
            "fold": ["f0"] * 3 + ["f1"] * 3,
            "pr_auc": [0.2, 0.3, 0.6, 0.2, 0.3, 0.6],
            "brier": [0.01] * 6,
            "precision_top1pct": [0.5] * 6,
            "roc_auc": [0.8] * 6,
            "pr_auc_lift": [20.0] * 6,
            "capture_top5pct": [0.3] * 6,
            "brier_skill": [0.05] * 6,
        }
    )
    table = model_table(folds)
    assert table["model"].to_list() == ["lightgbm", "cell_rate", "persistence"]
    assert table["lift"].to_list()[0] == pytest.approx(2.0)
    text = backtest_report(folds, "snap")
    assert "## y_bin" in text
    assert "## y_excess" not in text
