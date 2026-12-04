"""
Serving assets: each morning, the panel features of the day and the forecast of the champion models.

A partition key is the forecast date D (Kyiv). D's partition exists from 00:00 UTC on D (`end_offset=1`) and reads the
gold partitions of D-1, which are complete once silver holds UTC day D-1 (about 06:30 UTC after the daily ingestion).

- `gold_features_daily`: `panel.build_panel` for D alone (the code that builds the training snapshots), no targets.
- `serving_forecast`: loads the `champion` version of every registered model (`firms_{bin,excess}_h{1..5}`) from MLflow,
  writes calibrated probabilities to `serving.forecast`, and the newest forecast to `latest/forecast.parquet` and, for
  the web map, `latest/forecast.json`.

Both are issued once: `serving_automation` (stopped by default; start it once champions are registered) builds the
newest partition when its inputs are there and never rebuilds it, so the table records what was forecast at the time.
A failed partition stays failed until it is launched again by hand.
"""

import hashlib
import io
import json
from datetime import UTC, date, datetime, timedelta
from typing import Final

import dagster as dg
import polars as pl

from firms_ua.common.settings import Settings
from firms_ua.common.sources import default_catalog
from firms_ua.datacatalog.gold import CellDay, FeaturesDaily, Norm, SatelliteDayCoverage
from firms_ua.datacatalog.serving import Forecast
from firms_ua.gold import coverage, norm, panel, snapshot
from firms_ua.orchestration.gold_assets import Stores, current_grid, gold_cell_day, gold_norm, gold_satellite_day_coverage
from firms_ua.orchestration.resources import FirmsPipeline
from firms_ua.serving.map_export import map_payload, to_json
from firms_ua.storage.base import Storage

_GROUP: Final = "serving"
LATEST_KEY: Final = "latest/forecast.parquet"
LATEST_MAP_KEY: Final = "latest/forecast.json"  # read by the web map (web/map/)
FIRST_FORECAST: Final = date(2026, 6, 1)  # the hold-out start: earlier days were used to choose the models

serving_partitions: Final = dg.DailyPartitionsDefinition(start_date=FIRST_FORECAST.isoformat(), timezone="UTC", end_offset=1)

# Forecast date D reads the gold Kyiv day D-1.
_PREVIOUS_DAY: Final = dg.TimeWindowPartitionMapping(start_offset=-1, end_offset=-1)

# Build the newest partition once its inputs exist; never rebuild it, never retry a failure on its own.
ISSUE_ONCE: Final = (
    dg.AutomationCondition.in_latest_time_window()
    & dg.AutomationCondition.missing()
    & ~dg.AutomationCondition.any_deps_missing()
    & ~dg.AutomationCondition.any_deps_in_progress()
    & ~dg.AutomationCondition.in_progress()
    & ~dg.AutomationCondition.execution_failed()
).with_label("issue once")

FEATURE_CHECKS: Final = ("previous_day_observed",)
FORECAST_CHECKS: Final = ("forecast_complete",)


def _forecast_date(context: dg.AssetExecutionContext) -> date:
    return date.fromisoformat(context.partition_key)


def inputs_hash(hashes: dict[str, str]) -> str:
    """
    Return one short hash of the per-table content hashes.
    """
    return hashlib.sha256(json.dumps(hashes, sort_keys=True).encode()).hexdigest()[:16]


@dg.asset(
    partitions_def=serving_partitions,
    deps=[
        dg.AssetDep(gold_cell_day, partition_mapping=_PREVIOUS_DAY),
        dg.AssetDep(gold_satellite_day_coverage, partition_mapping=_PREVIOUS_DAY),
        gold_norm,
    ],
    automation_condition=ISSUE_ONCE,
    group_name=_GROUP,
    kinds={"python", "parquet"},
    check_specs=[dg.AssetCheckSpec(name, asset="gold_features_daily", blocking=True) for name in FEATURE_CHECKS],
    description="Panel features of forecast date D (data up to the end of D-1), built by the snapshot code; no targets.",
)
def gold_features_daily(context: dg.AssetExecutionContext, pipeline: FirmsPipeline) -> dg.MaterializeResult:
    """
    Build and replace the features partition of D.
    """
    day = _forecast_date(context)
    as_of = day - timedelta(days=1)
    stores = Stores(pipeline)
    method = norm.DEFAULT_METHOD
    inputs = panel_inputs(stores, as_of)
    if not observed_on(inputs, as_of):
        msg = f"no satellite delivered data on {as_of}: the forecast of {day} is not issued"
        raise dg.Failure(msg, metadata={"as_of": as_of.isoformat()})
    cell_day, coverage_rows = inputs.cell_day, inputs.coverage
    built_from = inputs_hash(
        {
            CellDay.table_name(): snapshot.content_hash(
                cell_day, key=["acq_date_kyiv", "h3_r6"], exclude=CellDay.columns_with_metadata("lineage")
            ),
            SatelliteDayCoverage.table_name(): snapshot.content_hash(
                coverage_rows, key=["acq_date_kyiv", "satellite"], exclude=SatelliteDayCoverage.columns_with_metadata("lineage")
            ),
            Norm.table_name(): method.version,
        }
    )
    rows = panel.build_panel(inputs, day, day).with_columns(
        pl.lit(built_from).alias("built_from"), pl.lit(context.run.run_id).alias("run_id")
    )
    FeaturesDaily.replace_partition(rows.select(FeaturesDaily.column_names()), stores.gold, datetime.now(UTC), {"forecast_date": day})
    return dg.MaterializeResult(
        metadata={"forecast_date": day.isoformat(), "rows": rows.height, "built_from": built_from, "norm": method.version},
        check_results=[dg.AssetCheckResult(check_name="previous_day_observed", passed=True)],
    )


def panel_inputs(stores: Stores, as_of: date) -> panel.PanelInputs:
    """
    Load what `build_panel` needs for a forecast date after `as_of`: the grid, the norm and gold up to `as_of`.

    Raises:
        dg.Failure: the norm is missing, or a day of the history window has no coverage.
    """
    grid, _ = current_grid(stores)
    method = norm.DEFAULT_METHOD
    norm_rows = Norm.scan_dataset(stores.gold).filter(pl.col("method_version") == method.version).collect()
    if norm_rows.is_empty():
        msg = f"no gold norm {method.version}: materialize gold_norm first"
        raise dg.Failure(msg)
    history_start = as_of - timedelta(days=panel.LOOKBACK_DAYS)
    period = pl.col("acq_date_kyiv").is_between(history_start, as_of)
    coverage_rows = SatelliteDayCoverage.scan_dataset(stores.gold).filter(period).collect()
    availability = coverage.daily_availability(coverage_rows)
    panel.require_contiguous(availability, history_start, as_of)
    return panel.PanelInputs(
        grid=grid,
        cell_day=CellDay.scan_dataset(stores.gold).filter(period).collect(),
        availability=availability,
        coverage=coverage_rows,
        norm=norm_rows,
        catalog=default_catalog(stores.settings.snpp_last_day),
    )


def observed_on(inputs: panel.PanelInputs, day: date) -> bool:
    """
    Return whether at least one satellite delivered data on `day`.
    """
    return not inputs.availability.filter(pl.col("acq_date_kyiv") == day)["is_missing"].item()


def _serving_store(pipeline: FirmsPipeline, settings: Settings, layer: str) -> Storage:
    return pipeline.storage(settings, layer, impersonate=settings.serving_service_account)


def _forecast_days(store: Storage) -> set[date]:
    marker = "forecast_date="
    return {
        date.fromisoformat(key.split(marker, 1)[1].split("/", 1)[0])
        for key in store.list_keys(f"{Forecast.dataset_prefix()}/")
        if key.endswith(".parquet") and marker in key
    }


def publish_latest(store: Storage, rows: pl.DataFrame, day: date) -> bool:
    """
    Replace `latest/forecast.parquet` and `latest/forecast.json` with `rows` unless a newer forecast exists.

    The JSON is the web map's copy (`serving/map_export.py`). A backfill never moves either back.
    """
    if any(d > day for d in _forecast_days(store)):
        return False
    buffer = io.BytesIO()
    rows.write_parquet(buffer, compression="zstd")
    for key, data in ((LATEST_KEY, buffer.getvalue()), (LATEST_MAP_KEY, to_json(map_payload(rows)))):
        if store.exists(key):
            store.delete(key)
        store.put_new(key, data)
    return True


@dg.asset(
    partitions_def=serving_partitions,
    deps=[gold_features_daily],
    automation_condition=ISSUE_ONCE,
    group_name=_GROUP,
    kinds={"python", "parquet", "mlflow"},
    check_specs=[dg.AssetCheckSpec(name, asset="serving_forecast", blocking=True) for name in FORECAST_CHECKS],
    description="Calibrated probabilities of any detection and of an excess over the pre-war norm, per cell and horizon 1..5.",
)
def serving_forecast(context: dg.AssetExecutionContext, pipeline: FirmsPipeline) -> dg.MaterializeResult:
    """
    Score D's features with the champion models, check and write the forecast, and publish it as the latest.
    """
    from firms_ua.ml import tracking  # noqa: PLC0415  (MLflow and the model libraries load only in this step)
    from firms_ua.ml.bundle import served_names  # noqa: PLC0415
    from firms_ua.serving.forecast import check_forecast, forecast_rows, summary  # noqa: PLC0415

    day = _forecast_date(context)
    settings = pipeline.settings()
    gold = _serving_store(pipeline, settings, "gold")
    serving = _serving_store(pipeline, settings, "serving")
    features = FeaturesDaily.scan_dataset(gold).filter(pl.col("forecast_date") == day).collect()
    if features.is_empty():
        msg = f"no gold_features_daily for {day}"
        raise dg.Failure(msg)
    tracking.connect()
    try:
        champions = tracking.load_champions(served_names())
    except tracking.ChampionMissingError as err:
        raise dg.Failure(str(err)) from err
    rows = forecast_rows(features, champions, context.run.run_id)
    problems = check_forecast(rows, features.height)
    check = dg.AssetCheckResult(
        check_name="forecast_complete", passed=not problems, severity=dg.AssetCheckSeverity.ERROR, metadata={"details": "; ".join(problems)}
    )
    if problems:
        msg = f"forecast of {day} failed its checks and was not written"
        raise dg.Failure(msg, metadata={"details": "; ".join(problems)})
    Forecast.replace_partition(rows, serving, datetime.now(UTC), {"forecast_date": day})
    latest = publish_latest(serving, rows, day)
    models = sorted({*rows["model_any"].unique().to_list(), *rows["model_excess"].unique().to_list()})
    return dg.MaterializeResult(
        metadata={
            "forecast_date": day.isoformat(),
            "rows": rows.height,
            "published_latest": latest,
            "models": ", ".join(models),
            **summary(rows),
        },
        check_results=[check],
    )
