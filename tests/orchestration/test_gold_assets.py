"""
End-to-end runs of the gold assets in local storage: bronze -> silver -> gold days, and a panel snapshot.
"""

import json
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import dagster as dg
import h3.api.basic_int as h3
import polars as pl
from test_silver_assets import RANGE_END, RANGE_START, LocalPipeline, seed_bronze

from bronze_factory import bronze
from firms_ua.common.sources import default_catalog
from firms_ua.common.windows import Window
from firms_ua.datacatalog.gold import CellDay, Features, GridCells, Norm, SatelliteDayCoverage
from firms_ua.gold import coverage, norm
from firms_ua.gold.grid import boundary_version
from firms_ua.gold.land import default_land
from firms_ua.ingestion.log import LogEntry, record
from firms_ua.orchestration.gold_assets import gold_cell_day, gold_features, gold_norm, gold_satellite_day_coverage
from firms_ua.orchestration.silver_assets import firms_h3_activity, firms_silver
from firms_ua.silver.border import default_border
from firms_ua.storage.local import LocalStorage
from gold.gold_factory import CENTER, availability, cell_days, coverage_rows, grid_frame, norm_frame

LOGGED_AT = datetime(2026, 11, 10, tzinfo=UTC)


def log_bronze_ok(root: Path, first: date, last: date) -> None:
    """
    Log every source the catalog needs for `[first, last]` as built in bronze.
    """
    store = LocalStorage(root / "raw")
    pairs = {
        pair
        for day in (first + timedelta(days=i) for i in range((last - first).days + 1))
        for s in default_catalog().values()
        for pair in coverage.required_days(s, day)
    }
    for i, (source, day) in enumerate(sorted(pairs)):
        entry = LogEntry(window=Window(source, day, 1), stage="bronze", status="ok", requested_at=LOGGED_AT, rows=1)
        record(store, entry, LOGGED_AT + timedelta(microseconds=i))


def run(root: Path, assets: list[dg.AssetsDefinition], first: str, last: str) -> dg.ExecuteInProcessResult:
    """
    Materialize partitioned assets for an inclusive day range.
    """
    return dg.materialize(
        assets, resources={"pipeline": LocalPipeline(root=str(root))}, tags={RANGE_START: first, RANGE_END: last}, raise_on_error=False
    )


def test_kyiv_day_from_two_utc_days_and_rerun_is_identical(tmp_path: Path) -> None:
    """
    The 23:58 UTC detection of July 14 belongs to Kyiv July 15; coverage marks satellites ok / quiet; reruns are stable.
    """
    seed_bronze(
        tmp_path,
        bronze(
            {"acq_date": "2025-07-14", "acq_time": "2358"},  # 02:58 Kyiv, July 15
            {"acq_date": "2025-07-14", "acq_time": "1040"},  # Kyiv July 14
            {"acq_time": "1040", "latitude": "48.0", "longitude": "35.0"},  # Kyiv July 15
        ),
    )
    assert run(tmp_path, [firms_h3_activity, firms_silver], "2025-07-14", "2025-07-15").success
    log_bronze_ok(tmp_path, date(2025, 7, 14), date(2025, 7, 15))

    first = run(tmp_path, [gold_satellite_day_coverage, gold_cell_day], "2025-07-15", "2025-07-15")
    assert first.success
    assert all(c.passed for c in first.get_asset_check_evaluations())
    gold = LocalStorage(tmp_path / "gold")
    cells = CellDay.scan_dataset(gold).collect()
    assert cells["n_detections"].sum() == 2
    assert cells["acq_date_kyiv"].unique().to_list() == [date(2025, 7, 15)]
    cov = SatelliteDayCoverage.scan_dataset(gold).collect()
    assert dict(zip(cov["satellite"].cast(pl.String), cov["status"].cast(pl.String), strict=True)) == {
        "snpp": "quiet",
        "noaa20": "ok",
        "noaa21": "quiet",
    }

    again = run(tmp_path, [gold_satellite_day_coverage, gold_cell_day], "2025-07-15", "2025-07-15")
    assert again.success
    assert CellDay.scan_dataset(gold).collect().drop("run_id").equals(cells.drop("run_id"))
    assert len(CellDay.part_files(gold, {"acq_date_kyiv": date(2025, 7, 15)})) == 1


def test_kyiv_day_without_its_utc_day_before_is_not_written(tmp_path: Path) -> None:
    """
    Silver lacks UTC July 14, so Kyiv July 15 fails `silver_complete`, the run fails and nothing is written.
    """
    seed_bronze(tmp_path, bronze({"acq_time": "1040"}))
    assert run(tmp_path, [firms_h3_activity, firms_silver], "2025-07-15", "2025-07-15").success
    result = run(tmp_path, [gold_cell_day], "2025-07-15", "2025-07-15")
    assert not result.success
    [failure] = result.get_step_failure_events()
    error = failure.step_failure_data.user_failure_data
    assert error is not None
    assert "silver UTC day 2025-07-14 not built" in str(error.metadata["silver_complete"].value)
    assert not CellDay.has_files(LocalStorage(tmp_path / "gold"))


def seed_gold(root: Path, first: date, last: date, missing: set[date]) -> None:
    """
    Write a two-cell grid under the real boundary version, coverage for every day and a few cell-days.
    """
    gold = LocalStorage(root / "gold")
    version = boundary_version(default_border(), default_land(), 30.0)
    neighbour = sorted(h3.grid_ring(CENTER, 1))[0]
    GridCells.write(grid_frame([CENTER, neighbour], version=version), gold, LOGGED_AT)
    catalog = default_catalog()
    days = [first + timedelta(days=i) for i in range((last - first).days + 1)]
    frames = [
        coverage.classify_day(
            d,
            {"noaa20": 1},
            set() if d in missing else {p for s in catalog.values() for p in coverage.required_days(s, d)},
            catalog,
            "seed",
        )
        for d in days
    ]
    SatelliteDayCoverage.write(pl.concat(frames), gold, LOGGED_AT)
    CellDay.write(cell_days({(CENTER, d): 1 for d in days[::5]}), gold, LOGGED_AT)
    Norm.write(norm_frame([CENTER, neighbour], version=norm.DEFAULT_METHOD.version), gold, LOGGED_AT)


def test_norm_is_built_checked_and_reused(tmp_path: Path) -> None:
    """
    The norm covers every satellite, grid cell and week, is written under its method version, and a rerun reuses it.
    """
    gold = LocalStorage(tmp_path / "gold")
    version = boundary_version(default_border(), default_land(), 30.0)
    neighbour = sorted(h3.grid_ring(CENTER, 1))[0]
    GridCells.write(grid_frame([CENTER, neighbour], version=version), gold, LOGGED_AT)
    method = norm.DEFAULT_METHOD
    SatelliteDayCoverage.write(coverage_rows(availability(method.first, method.last)), gold, LOGGED_AT)
    CellDay.write(cell_days({(CENTER, date(2019, 7, d)): 2 for d in range(1, 29)}), gold, LOGGED_AT)
    resources = {"pipeline": LocalPipeline(root=str(tmp_path))}
    result = dg.materialize([gold_norm], resources=resources, raise_on_error=False)
    assert result.success
    rows = Norm.scan_dataset(gold).collect()
    assert rows.height == 3 * norm.WEEKS * 2
    assert rows["method_version"].unique().to_list() == [method.version]
    july = rows.filter((pl.col("h3_r6") == CENTER) & (pl.col("satellite") == "noaa20") & (pl.col("week_of_year") == 27))
    assert july["lambda_raw"].item() > 0
    again = dg.materialize([gold_norm], resources=resources, raise_on_error=False)
    [mat] = again.asset_materializations_for_node("gold_norm")
    assert mat.metadata["reused"].value is True


def test_snapshot_is_built_checked_and_reused(tmp_path: Path) -> None:
    """
    A snapshot covers every target cell and forecast date, writes its manifest last, and a rerun reuses it.
    """
    last_complete = date(2024, 7, 12)
    seed_gold(tmp_path, date(2023, 6, 1), last_complete, missing={date(2024, 7, 5)})
    config = {"ops": {"gold_features": {"config": {"first_forecast_date": "2024-06-28", "last_complete_day": last_complete.isoformat()}}}}
    resources = {"pipeline": LocalPipeline(root=str(tmp_path))}
    result = dg.materialize([gold_features], resources=resources, run_config=config, raise_on_error=False)
    assert result.success
    assert all(c.passed for c in result.get_asset_check_evaluations())
    [mat] = result.asset_materializations_for_node("gold_features")
    snap = str(mat.metadata["snapshot"].value)
    assert snap.startswith("20240712-")
    gold = LocalStorage(tmp_path / "gold")
    rows = Features.scan_dataset(gold).collect()
    days = (last_complete + timedelta(days=1) - date(2024, 6, 28)).days + 1
    assert rows.height == 2 * days
    assert sorted(rows["forecast_month"].unique().to_list()) == ["2024-06", "2024-07"]
    assert rows.filter(pl.col("forecast_date") == date(2024, 7, 5))["y_bin_h1"].null_count() == 2
    manifest = json.loads(gold.get(f"{Features.dataset_prefix()}/snapshot={snap}/manifest.json"))
    assert manifest["rows"] == rows.height
    assert manifest["missing_days"] == ["2024-07-05"]

    again = dg.materialize([gold_features], resources=resources, run_config=config, raise_on_error=False)
    assert again.success
    [mat2] = again.asset_materializations_for_node("gold_features")
    assert mat2.metadata["snapshot"].value == snap
    assert mat2.metadata["reused"].value is True
    assert Features.scan_dataset(gold).collect().height == rows.height

    # Rebuilding the grid and a base partition with the same data (new files, new run) keeps the id.
    version = boundary_version(default_border(), default_land(), 30.0)
    later = LOGGED_AT + timedelta(days=1)
    grid = GridCells.scan_dataset(gold).collect()
    GridCells.replace_partition(grid, gold, later, {"boundary_version": version})
    day = CellDay.scan_dataset(gold).filter(pl.col("acq_date_kyiv") == date(2024, 6, 30)).collect()
    assert day.height == 1
    CellDay.replace_partition(day.with_columns(pl.lit("rebuild").alias("run_id")), gold, later, {"acq_date_kyiv": date(2024, 6, 30)})
    rebuilt = dg.materialize([gold_features], resources=resources, run_config=config, raise_on_error=False)
    [mat3] = rebuilt.asset_materializations_for_node("gold_features")
    assert mat3.metadata["snapshot"].value == snap
    assert mat3.metadata["reused"].value is True
