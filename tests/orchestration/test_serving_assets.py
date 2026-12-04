"""
End-to-end runs of the serving assets in local storage: daily features from gold, then the forecast.
"""

import json
from datetime import date, timedelta
from pathlib import Path

import dagster as dg
import numpy as np
import polars as pl
import pytest
from test_gold_assets import seed_gold
from test_silver_assets import LocalPipeline

from firms_ua.common.sources import default_catalog
from firms_ua.datacatalog.gold import CellDay, FeaturesDaily, GridCells, Norm, SatelliteDayCoverage
from firms_ua.datacatalog.serving import Forecast
from firms_ua.gold import coverage, panel
from firms_ua.ml import tracking
from firms_ua.ml.bundle import served_names
from firms_ua.orchestration.serving_assets import LATEST_KEY, LATEST_MAP_KEY, gold_features_daily, serving_forecast
from firms_ua.storage.local import LocalStorage

DAY = date(2026, 6, 10)


class Constant:
    """
    A champion stand-in that forecasts the same probability everywhere.
    """

    snapshot = "snap-test"

    def __init__(self, p: float) -> None:
        """
        Keep the probability.
        """
        self.p = p

    def predict(self, rows: pl.DataFrame) -> np.ndarray:
        """
        Return `p` for every row.
        """
        return np.full(rows.height, self.p)


def materialize(root: Path, assets: list[dg.AssetsDefinition], day: date) -> dg.ExecuteInProcessResult:
    """
    Materialize one forecast date.
    """
    return dg.materialize(
        assets, partition_key=day.isoformat(), resources={"pipeline": LocalPipeline(root=str(root))}, raise_on_error=False
    )


def fake_champions(monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Serve constant models: 0.1 for any detection, 0.02 for an excess.
    """
    champions = {t: (Constant(0.1 if t.startswith("y_bin") else 0.02), f"{n}/1") for t, n in served_names().items()}
    monkeypatch.setattr(tracking, "load_champions", lambda names: champions)  # noqa: ARG005


def test_daily_features_match_the_snapshot_code(tmp_path: Path) -> None:
    """
    D's features are the snapshot panel's features of D (same code path), with no targets and a lineage hash.
    """
    seed_gold(tmp_path, DAY - timedelta(days=400), DAY - timedelta(days=1), missing=set())
    result = materialize(tmp_path, [gold_features_daily], DAY)
    assert result.success
    gold = LocalStorage(tmp_path / "gold")
    daily = FeaturesDaily.scan_dataset(gold).collect()
    assert daily["forecast_date"].unique().to_list() == [DAY]
    assert daily.height == 2
    assert not set(panel.TARGETS) & set(daily.columns)

    cov = SatelliteDayCoverage.scan_dataset(gold).collect()
    inputs = panel.PanelInputs(
        grid=GridCells.scan_dataset(gold).collect(),
        cell_day=CellDay.scan_dataset(gold).collect(),
        availability=coverage.daily_availability(cov),
        coverage=cov,
        norm=Norm.scan_dataset(gold).collect(),
        catalog=default_catalog(),
    )
    expected = panel.build_panel(inputs, DAY, DAY).select(*panel.KEYS, *panel.FEATURES)
    assert daily.select(*panel.KEYS, *panel.FEATURES).sort("h3_r6").equals(expected.sort("h3_r6"))


def test_no_data_on_the_previous_day_issues_nothing(tmp_path: Path) -> None:
    """
    Every satellite in gap on D-1: the features step fails with the reason and writes nothing.
    """
    seed_gold(tmp_path, DAY - timedelta(days=400), DAY - timedelta(days=1), missing={DAY - timedelta(days=1)})
    result = materialize(tmp_path, [gold_features_daily], DAY)
    assert not result.success
    [failure] = result.get_step_failure_events()
    assert "no satellite delivered data on 2026-06-09" in str(failure.step_failure_data.error)
    assert not FeaturesDaily.has_files(LocalStorage(tmp_path / "gold"))


def test_forecast_is_written_checked_and_published(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Two cells x five horizons with the champions' probabilities; the newest day becomes `latest`, an older one does not.
    """
    fake_champions(monkeypatch)
    seed_gold(tmp_path, DAY - timedelta(days=400), DAY, missing=set())
    assert materialize(tmp_path, [gold_features_daily, serving_forecast], DAY + timedelta(days=1)).success
    serving = LocalStorage(tmp_path / "serving")
    rows = Forecast.scan_dataset(serving).collect()
    assert rows.height == 2 * 5
    assert rows["p_any"].unique().to_list() == [pytest.approx(0.1)]
    assert rows.filter(pl.col("horizon") == 5)["target_date"].unique().to_list() == [DAY + timedelta(days=5)]
    assert set(rows["model_excess"]) == {f"firms_excess_h{h}/1" for h in range(1, 6)}
    latest = pl.read_parquet(serving.get(LATEST_KEY))
    assert latest["forecast_date"].unique().to_list() == [DAY + timedelta(days=1)]
    assert json.loads(serving.get(LATEST_MAP_KEY))["forecast_date"] == (DAY + timedelta(days=1)).isoformat()

    older = materialize(tmp_path, [gold_features_daily, serving_forecast], DAY)
    assert older.success
    meta = older.asset_materializations_for_node("serving_forecast")[0].metadata
    assert meta["published_latest"].value is False
    assert pl.read_parquet(serving.get(LATEST_KEY))["forecast_date"].unique().to_list() == [DAY + timedelta(days=1)]
    assert json.loads(serving.get(LATEST_MAP_KEY))["forecast_date"] == (DAY + timedelta(days=1)).isoformat()


def test_forecast_without_champions_fails(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """
    An empty model registry: the forecast step fails, naming the missing champions, and writes nothing.
    """
    monkeypatch.setenv("MLFLOW_TRACKING_URI", f"sqlite:///{(tmp_path / 'mlflow.db').as_posix()}")
    seed_gold(tmp_path, DAY - timedelta(days=400), DAY - timedelta(days=1), missing=set())
    result = materialize(tmp_path, [gold_features_daily, serving_forecast], DAY)
    assert not result.success
    [failure] = result.get_step_failure_events()
    assert "no 'champion' version" in str(failure.step_failure_data.error)
    assert not Forecast.has_files(LocalStorage(tmp_path / "serving"))
