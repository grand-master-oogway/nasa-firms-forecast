"""
End to end in local storage: issue a forecast, then score its target day once gold has that day.
"""

from datetime import timedelta
from pathlib import Path

import dagster as dg
import polars as pl
import pytest
from test_gold_assets import seed_gold
from test_serving_assets import DAY, fake_champions, materialize
from test_silver_assets import LocalPipeline

from firms_ua.datacatalog.serving import ForecastEval
from firms_ua.orchestration.monitoring import failure_body, serving_forecast_eval
from firms_ua.orchestration.serving_assets import gold_features_daily, serving_forecast
from firms_ua.storage.local import LocalStorage


def evaluate(root: Path, day: object) -> dg.ExecuteInProcessResult:
    """
    Materialize one target day's evaluation.
    """
    return dg.materialize(
        [serving_forecast_eval], partition_key=str(day), resources={"pipeline": LocalPipeline(root=str(root))}, raise_on_error=False
    )


def test_issued_forecast_is_scored_against_its_target_day(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """
    The forecast issued on DAY (h1 targets DAY) is scored once gold has DAY; a day without a forecast writes nothing.
    """
    fake_champions(monkeypatch)
    seed_gold(tmp_path, DAY - timedelta(days=400), DAY, missing=set())
    assert materialize(tmp_path, [gold_features_daily, serving_forecast], DAY).success
    result = evaluate(tmp_path, DAY)
    assert result.success
    rows = ForecastEval.scan_dataset(LocalStorage(tmp_path / "serving")).collect()
    assert set(rows["event"]) == {"any", "excess"}
    assert rows["horizon"].to_list() == [1, 1]
    assert rows["target_date"].unique().to_list() == [DAY]
    any_row = rows.filter(pl.col("event") == "any").row(0, named=True)
    assert any_row["n_cells"] == 2
    assert any_row["expected"] == pytest.approx(0.2)  # constant 0.1 in two cells

    empty = evaluate(tmp_path, DAY - timedelta(days=1))
    assert empty.success
    assert empty.asset_materializations_for_node("serving_forecast_eval")[0].metadata["rows"].value == 0


def test_failure_body_names_the_run() -> None:
    """
    The e-mail gives the job, the run, the partition and the message.
    """
    body = failure_body("firms_ingest_job", "abc", {"dagster/partition": "2026-12-03"}, "boom")
    assert "firms_ingest_job" in body
    assert "2026-12-03" in body
    assert "/runs/abc" in body
