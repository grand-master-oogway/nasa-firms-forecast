"""
End to end: a synthetic snapshot in local storage, the whole ladder on two small folds, runs in a local MLflow store.
"""

from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import h3.api.basic_int as h3
import mlflow
import numpy as np
import polars as pl
import pytest

from firms_ua.datacatalog.gold import Features
from firms_ua.gold import panel, snapshot
from firms_ua.ml.data import Subsample, Target
from firms_ua.ml.split import Fold
from firms_ua.ml.train import Backtest, run_backtest, summarize
from firms_ua.storage.local import LocalStorage
from gold.gold_factory import CENTER, availability, cell_days, grid_frame, inputs

SNAP = "20240531-test"


def write_snapshot(
    root: Path, first_forecast: date = date(2024, 1, 1), last_forecast: date = date(2024, 5, 31), snap: str = SNAP
) -> LocalStorage:
    """
    Seven cells, a year of history, detections on about 15% of cell-days; forecasts `[first_forecast, last_forecast]`.
    """
    cells = [CENTER, *sorted(h3.grid_ring(CENTER, 1))]
    rng = np.random.default_rng(5)
    first, last = first_forecast - timedelta(days=366), last_forecast + timedelta(days=10)
    days = [first + timedelta(days=i) for i in range((last - first).days + 1)]
    counts = {(c, d): int(rng.integers(1, 4)) for c in cells for d in days if rng.random() < 0.15}
    data = inputs(grid_frame(cells), cell_days(counts), availability(first, last))
    store = LocalStorage(root / "gold")
    for month_first, month_last in snapshot.months(first_forecast, last_forecast):
        rows = panel.build_panel(data, month_first, month_last)
        Features.write(snapshot.with_partitions(rows, snap), store, datetime(2026, 1, 1, tzinfo=UTC))
    return store


def test_backtest_runs_every_model_and_logs_runs(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Every model, target and fold gets finite metrics, a parent run per (model, target) and a nested run per fold.
    """
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("MLFLOW_TRACKING_URI", f"sqlite:///{(tmp_path / 'mlflow.db').as_posix()}")
    store = write_snapshot(tmp_path)
    folds = [
        Fold(
            name="f0",
            train_first=date(2024, 1, 1),
            train_last=date(2024, 2, 29),
            valid_first=date(2024, 3, 5),
            valid_last=date(2024, 4, 30),
        ),
        Fold(
            name="f1",
            train_first=date(2024, 1, 1),
            train_last=date(2024, 3, 31),
            valid_first=date(2024, 4, 5),
            valid_last=date(2024, 5, 31),
        ),
    ]
    spec = Backtest(
        snapshot=SNAP,
        targets=[Target.BIN, Target.EXCESS],
        horizons=[1, 5],
        folds=folds,
        sample=Subsample(negative_rate=0.5, seed=1),
        model_params={"lightgbm": {"n_estimators": 20, "min_data_in_leaf": 5, "n_jobs": 1}},
    )
    table = run_backtest(store, spec)
    assert table.height == 5 * 4 * 2
    assert table.filter(pl.col("pr_auc").is_nan() | (pl.col("brier") > 1)).is_empty()
    assert summarize(table).height == 5 * 4
    runs = mlflow.search_runs(experiment_names=["firms-ua/daily-r6"], output_format="list")
    parents = [r for r in runs if "mlflow.parentRunId" not in r.data.tags]
    assert len(parents) == 5 * 4
    assert len(runs) == 5 * 4 * 3
    assert {r.data.tags["data.snapshot_id"] for r in runs} == {SNAP}
    assert all("mean_pr_auc" in r.data.metrics for r in parents)
