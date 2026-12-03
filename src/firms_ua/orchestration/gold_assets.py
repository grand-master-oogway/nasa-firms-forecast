"""
Gold assets: silver -> the H3 r6 grid, satellite coverage and cell-day counts per Kyiv day, and panel snapshots.

- `gold_grid_cells` (unpartitioned): the grid for the current border, land polygon and buffer.
- `gold_satellite_day_coverage`, `gold_cell_day`: one Kyiv day per partition. Kyiv day D spans UTC days D-1 (night pass
  after 21:00/22:00 UTC) and D, so each partition reads both silver partitions. A Kyiv day's partition exists only once
  the day has ended, and silver must hold both UTC days, so an incomplete day is never written.
- `gold_norm` (unpartitioned, manual): the pre-war norm, one partition per method version; built once per version.
- `gold_features` (unpartitioned, manual): an immutable snapshot of the panel, written under a new `snapshot=<id>/`.

All act as the `gold` service account when `FIRMS_GOLD_SERVICE_ACCOUNT` is set (silver and raw read, gold write).
"""

import json
from collections.abc import Iterable, Sequence
from datetime import UTC, date, datetime, time, timedelta
from functools import cache
from itertools import batched
from typing import Final

import dagster as dg
import polars as pl

from firms_ua.common.settings import Settings
from firms_ua.common.sources import HISTORY_START, default_catalog
from firms_ua.datacatalog.gold import CellDay, Features, GridCells, Norm, SatelliteDayCoverage
from firms_ua.datacatalog.silver import FirmsSilver
from firms_ua.datacatalog_core.parquet_table import ParquetTable
from firms_ua.gold import cell_day, coverage, norm, panel, snapshot
from firms_ua.gold.grid import boundary_version, build_grid
from firms_ua.gold.land import default_land
from firms_ua.ingestion.log import covered_days, read_log
from firms_ua.orchestration.resources import FirmsPipeline
from firms_ua.orchestration.silver_assets import SILVER_AUTOMATION, firms_silver
from firms_ua.silver.border import default_border
from firms_ua.storage.base import Storage

CHUNK_DAYS: Final = 31
_GROUP: Final = "gold"
_MAX_LISTED: Final = 20
_SILVER_COLUMNS: Final = (
    "acq_date_kyiv",
    "is_preferred",
    "satellite",
    "h3_r7",
    "type",
    "is_persistent_hotspot",
    "daynight",
    "frp",
)

# A partition key is a Kyiv calendar day. Dagster cannot map partitions across time zones, so the keys sit on a UTC
# calendar: the partition of Kyiv day D appears when UTC day D ends (2-3 hours after the Kyiv day; silver arrives later).
gold_partitions: Final = dg.DailyPartitionsDefinition(start_date=HISTORY_START.isoformat(), timezone="UTC")

# Kyiv day D reads UTC days D-1 and D. Day 1 of the series has no UTC day before it.
_SILVER_BY_KYIV_DAY: Final = dg.AssetDep(
    firms_silver,
    partition_mapping=dg.TimeWindowPartitionMapping(start_offset=-1, end_offset=0, allow_nonexistent_upstream_partitions=True),
)
DAY_CHECKS: Final = ("silver_complete", "unique_keys", "reconciliation", "cells_in_grid")
SNAPSHOT_CHECKS: Final = ("panel_complete", "no_leakage")
NORM_CHECKS: Final = ("norm_valid",)


class Stores:
    """
    The storages a gold asset uses, opened as the gold service account.
    """

    def __init__(self, pipeline: FirmsPipeline) -> None:
        """
        Open raw (ingestion log), silver and gold.
        """
        self.settings: Settings = pipeline.settings()
        acting_as = self.settings.gold_service_account
        self.raw = pipeline.storage(self.settings, "raw", impersonate=acting_as)
        self.silver = pipeline.storage(self.settings, "silver", impersonate=acting_as)
        self.gold = pipeline.storage(self.settings, "gold", impersonate=acting_as)


def _days(context: dg.AssetExecutionContext) -> list[date]:
    return sorted(date.fromisoformat(k) for k in context.partition_keys)


def _chunks(days: Sequence[date]) -> Iterable[tuple[date, ...]]:
    return batched(days, CHUNK_DAYS, strict=False)


def _describe(problems: dict[date, list[str]]) -> str:
    items = sorted(problems.items())
    shown = [f"{day}: {'; '.join(p)}" for day, p in items[:_MAX_LISTED]]
    more = len(items) - len(shown)
    return " | ".join(shown) + (f" | ... and {more} more days" if more else "")


def _partition_days(table: type[ParquetTable], store: Storage, column: str) -> set[date]:
    """
    Return the days that have at least one data file (one listing, no reads).
    """
    marker = f"{column}="
    days = set()
    for key in store.list_keys(f"{table.dataset_prefix()}/"):
        if key.endswith(".parquet") and marker in key:
            days.add(date.fromisoformat(key.split(marker, 1)[1].split("/", 1)[0]))
    return days


def _silver_rows(store: Storage, first: date, last: date) -> pl.DataFrame:
    """
    Read the silver columns gold needs for Kyiv days `[first, last]` (UTC days `first - 1 .. last`).
    """
    try:
        lf = FirmsSilver.scan_dataset(store)
    except FileNotFoundError:
        return pl.DataFrame(schema={c: FirmsSilver.polars_schema()[c] for c in _SILVER_COLUMNS})
    return lf.filter(pl.col("acq_date").is_between(first - timedelta(days=1), last)).select(_SILVER_COLUMNS).collect()


def _silver_gaps(day: date, silver_days: set[date]) -> list[str]:
    needed = [d for d in (day - timedelta(days=1), day) if d >= HISTORY_START]
    return [f"silver UTC day {d} not built" for d in needed if d not in silver_days]


@cache
def _grid_cells(buffer_km: float) -> frozenset[int]:
    return frozenset(build_grid(default_border(), default_land(), buffer_km)["h3_r6"].to_list())


def _check_results(names: Sequence[str], problems: dict[str, dict[date, list[str]]]) -> list[dg.AssetCheckResult]:
    return [
        dg.AssetCheckResult(
            check_name=name,
            passed=not problems[name],
            severity=dg.AssetCheckSeverity.ERROR,
            metadata={"failed_days": len(problems[name]), "details": _describe(problems[name])},
        )
        for name in names
    ]


def _fail_if(problems: dict[str, dict[date, list[str]]], n_days: int) -> None:
    failed = sorted({day for found in problems.values() for day in found})
    if failed:
        details = {name: _describe(found) for name, found in problems.items() if found}
        msg = f"{len(failed)} of {n_days} days failed blocking checks and were not written: {failed[:_MAX_LISTED]}"
        raise dg.Failure(msg, metadata=details)


@dg.asset(
    group_name=_GROUP,
    kinds={"python", "parquet"},
    description="H3 r6 cells of Ukraine plus the buffer, target flag (centroid on land) and neighbour lists.",
)
def gold_grid_cells(pipeline: FirmsPipeline) -> dg.MaterializeResult:
    """
    Build and replace the grid partition of the current boundary version.
    """
    stores = Stores(pipeline)
    admin, land, buffer_km = default_border(), default_land(), stores.settings.border_buffer_km
    grid = build_grid(admin, land, buffer_km)
    version = boundary_version(admin, land, buffer_km)
    GridCells.replace_partition(
        grid,
        stores.gold,
        datetime.now(UTC),
        {"boundary_version": version},
        file_metadata={"boundary": admin.name, "boundary_sha256": admin.sha256, "land": land.name, "land_sha256": land.sha256},
    )
    return dg.MaterializeResult(metadata={"boundary_version": version, "cells": grid.height, "target_cells": int(grid["is_target"].sum())})


@dg.asset(
    partitions_def=gold_partitions,
    backfill_policy=dg.BackfillPolicy.single_run(),
    deps=[_SILVER_BY_KYIV_DAY],
    automation_condition=SILVER_AUTOMATION,
    group_name=_GROUP,
    kinds={"python", "parquet"},
    check_specs=[dg.AssetCheckSpec(name, asset="gold_satellite_day_coverage", blocking=True) for name in ("silver_complete",)],
    description="Per satellite and Kyiv day: scheduled, and ok / quiet / gap (from the bronze log and the 50-detection rule).",
)
def gold_satellite_day_coverage(context: dg.AssetExecutionContext, pipeline: FirmsPipeline) -> dg.MaterializeResult:
    """
    Classify and replace the coverage partition of every Kyiv day in the run.
    """
    stores = Stores(pipeline)
    catalog = default_catalog(stores.settings.snpp_last_day)
    logged = covered_days(read_log(stores.raw), "bronze")
    silver_days = _partition_days(FirmsSilver, stores.silver, "acq_date")
    written_at = datetime.now(UTC)
    days = _days(context)
    problems: dict[str, dict[date, list[str]]] = {"silver_complete": {}}
    statuses: dict[str, int] = {"ok": 0, "quiet": 0, "gap": 0}
    missing = 0
    for chunk in _chunks(days):
        silver = _silver_rows(stores.silver, chunk[0], chunk[-1])
        for day in chunk:
            if gaps := _silver_gaps(day, silver_days):
                problems["silver_complete"][day] = gaps
                continue
            counts = cell_day.satellite_counts(cell_day.kyiv_day_rows(silver, day))
            frame = coverage.classify_day(day, counts, logged, catalog, context.run.run_id)
            SatelliteDayCoverage.replace_partition(frame, stores.gold, written_at, {"acq_date_kyiv": day})
            for status in frame["status"].drop_nulls().cast(pl.String).to_list():
                statuses[status] += 1
            missing += int(coverage.daily_availability(frame)["is_missing"].any())
    checks = _check_results(("silver_complete",), problems)
    _fail_if(problems, len(days))
    return dg.MaterializeResult(
        metadata={"days": len(days), "missing_days": missing, **{f"satellite_days_{k}": v for k, v in statuses.items()}},
        check_results=checks,
    )


@dg.asset(
    partitions_def=gold_partitions,
    backfill_policy=dg.BackfillPolicy.single_run(),
    deps=[_SILVER_BY_KYIV_DAY],
    automation_condition=SILVER_AUTOMATION,
    group_name=_GROUP,
    kinds={"python", "parquet"},
    check_specs=[dg.AssetCheckSpec(name, asset="gold_cell_day", blocking=True) for name in DAY_CHECKS],
    description="Preferred detections per H3 r6 cell and Kyiv day (static / other, per satellite, night, FRP); active cells only.",
)
def gold_cell_day(context: dg.AssetExecutionContext, pipeline: FirmsPipeline) -> dg.MaterializeResult:
    """
    Aggregate, check and replace the cell-day partition of every Kyiv day in the run.
    """
    stores = Stores(pipeline)
    grid = _grid_cells(stores.settings.border_buffer_km)
    silver_days = _partition_days(FirmsSilver, stores.silver, "acq_date")
    written_at = datetime.now(UTC)
    days = _days(context)
    problems: dict[str, dict[date, list[str]]] = {name: {} for name in DAY_CHECKS}
    totals = {"detections": 0, "cell_days": 0, "static": 0}
    for chunk in _chunks(days):
        silver = _silver_rows(stores.silver, chunk[0], chunk[-1])
        for day in chunk:
            if gaps := _silver_gaps(day, silver_days):
                problems["silver_complete"][day] = gaps
                continue
            rows = cell_day.kyiv_day_rows(silver, day)
            frame = cell_day.aggregate(rows, day, context.run.run_id)
            found = {
                "unique_keys": ["duplicate h3_r6"] if frame["h3_r6"].is_duplicated().any() else [],
                "reconciliation": _reconcile(frame, rows.height),
                "cells_in_grid": _outside_grid(frame, grid),
            }
            for name, issues in found.items():
                if issues:
                    problems[name][day] = issues
            if any(found.values()):
                continue
            CellDay.replace_partition(frame, stores.gold, written_at, {"acq_date_kyiv": day})
            totals["detections"] += rows.height
            totals["cell_days"] += frame.height
            totals["static"] += int(frame["n_static"].sum())
    checks = _check_results(DAY_CHECKS, problems)
    _fail_if(problems, len(days))
    return dg.MaterializeResult(metadata={"days": len(days), **totals}, check_results=checks)


def _reconcile(frame: pl.DataFrame, silver_rows: int) -> list[str]:
    issues = []
    if (total := int(frame["n_detections"].sum())) != silver_rows:
        issues.append(f"{total} detections in cells, {silver_rows} preferred silver rows")
    by_satellite = frame["n_snpp"] + frame["n_noaa20"] + frame["n_noaa21"]
    if not (by_satellite == frame["n_detections"]).all():
        issues.append("per-satellite counts do not add up")
    if not (frame["n_static"] + frame["n_other"] == frame["n_detections"]).all():
        issues.append("static + other != detections")
    return issues


def _outside_grid(frame: pl.DataFrame, grid: frozenset[int]) -> list[str]:
    outside = [c for c in frame["h3_r6"].to_list() if c not in grid]
    return [f"{len(outside)} cells outside the grid, e.g. {outside[:3]}"] if outside else []


def _current_grid(stores: Stores) -> tuple[pl.DataFrame, str]:
    """
    Return the grid of the current boundary version and the version.

    Raises:
        dg.Failure: If that grid was never built.
    """
    version = boundary_version(default_border(), default_land(), stores.settings.border_buffer_km)
    if not GridCells.part_files(stores.gold, {"boundary_version": version}):
        msg = f"no gold grid for boundary version {version}: materialize gold_grid_cells first"
        raise dg.Failure(msg)
    return GridCells.scan_dataset(stores.gold).filter(pl.col("boundary_version") == version).collect(), version


class NormConfig(dg.Config):
    """
    Run options for `gold_norm`.
    """

    # Rebuild even if the method version's partition exists (after a base-table fix in the norm period).
    force: bool = False


@dg.asset(
    deps=[gold_grid_cells, gold_cell_day, gold_satellite_day_coverage],
    group_name=_GROUP,
    kinds={"python", "parquet"},
    check_specs=[dg.AssetCheckSpec(name, asset="gold_norm", blocking=True) for name in NORM_CHECKS],
    description="Pre-war norm (2018-01-01..2022-02-23): detections per observed day per satellite, cell and week of the year.",
)
def gold_norm(context: dg.AssetExecutionContext, pipeline: FirmsPipeline, config: NormConfig) -> dg.MaterializeResult:
    """
    Build, check and write the norm of `norm.DEFAULT_METHOD`, unless its partition already exists.
    """
    stores = Stores(pipeline)
    method = norm.DEFAULT_METHOD
    partition = {"method_version": method.version}
    if Norm.part_files(stores.gold, partition) and not config.force:
        context.log.info(f"norm {method.version} already exists")
        return dg.MaterializeResult(
            metadata={"method_version": method.version, "reused": True},
            check_results=[dg.AssetCheckResult(check_name=n, passed=True) for n in NORM_CHECKS],
        )
    grid, _ = _current_grid(stores)
    in_period = pl.col("acq_date_kyiv").is_between(method.first, method.last)
    coverage_rows = SatelliteDayCoverage.scan_dataset(stores.gold).filter(in_period).collect()
    panel.require_contiguous(coverage.daily_availability(coverage_rows), method.first, method.last)
    counts = (
        CellDay.scan_dataset(stores.gold)
        .filter(in_period)
        .select("h3_r6", "acq_date_kyiv", "n_static", "n_snpp", "n_noaa20", "n_noaa21")
        .collect()
    )
    frame = norm.build_norm(coverage_rows, counts, grid, method)
    problems = norm.check_norm(frame, grid)
    checks = [
        dg.AssetCheckResult(
            check_name="norm_valid", passed=not problems, severity=dg.AssetCheckSeverity.ERROR, metadata={"details": "; ".join(problems)}
        )
    ]
    if problems:
        msg = f"norm {method.version} failed its checks and was not written"
        raise dg.Failure(msg, metadata={"details": "; ".join(problems)})
    rows = frame.with_columns(pl.lit(context.run.run_id).alias("run_id"), pl.lit(method.version).alias("method_version"))
    Norm.replace_partition(rows, stores.gold, datetime.now(UTC), partition)
    target = frame.join(grid.filter(pl.col("is_target")).select("h3_r6"), on="h3_r6", how="semi")
    return dg.MaterializeResult(
        metadata={
            "method_version": method.version,
            "rows": frame.height,
            "mean_lambda_target": target.select(pl.col("lambda_shrunk").mean().cast(pl.Float64)).item(),
            "max_lambda": frame.select(pl.col("lambda_shrunk").max().cast(pl.Float64)).item(),
            "static_cells": frame.filter(pl.col("static_cell")).select(pl.col("h3_r6").n_unique()).item(),
            "dispersion_static": frame.filter(pl.col("static_cell")).select(pl.col("dispersion").first().cast(pl.Float64)).item(),
            "dispersion_other": frame.filter(~pl.col("static_cell")).select(pl.col("dispersion").first().cast(pl.Float64)).item(),
        },
        check_results=checks,
    )


class SnapshotConfig(dg.Config):
    """
    Run options for `gold_features`.
    """

    # Last complete Kyiv day the snapshot may read (ISO date); default: the latest coverage day.
    last_complete_day: str | None = None
    # First forecast date (ISO); default `panel.FIRST_FORECAST_DATE`.
    first_forecast_date: str | None = None


@dg.asset(
    deps=[gold_grid_cells, gold_cell_day, gold_satellite_day_coverage, gold_norm],
    group_name=_GROUP,
    kinds={"python", "parquet"},
    check_specs=[dg.AssetCheckSpec(name, asset="gold_features", blocking=True) for name in SNAPSHOT_CHECKS],
    description="Immutable panel snapshot: target cell x forecast date, features up to D-1, y_bin / y_count / y_excess for h = 1..5.",
)
def gold_features(context: dg.AssetExecutionContext, pipeline: FirmsPipeline, config: SnapshotConfig) -> dg.MaterializeResult:
    """
    Build a new snapshot (or report the existing one with the same id), month by month, checking each month.

    Months are written as they pass their checks, with a file name fixed by the snapshot, so a rerun after a failure
    skips what is already there. The manifest is written last: a snapshot without it is incomplete.
    """
    stores = Stores(pipeline)
    settings = stores.settings
    catalog = default_catalog(settings.snpp_last_day)
    grid, version = _current_grid(stores)
    method = norm.DEFAULT_METHOD
    if not Norm.part_files(stores.gold, {"method_version": method.version}):
        msg = f"no gold norm {method.version}: materialize gold_norm first"
        raise dg.Failure(msg)
    norm_rows = Norm.scan_dataset(stores.gold).filter(pl.col("method_version") == method.version).collect()
    coverage_all = SatelliteDayCoverage.scan_dataset(stores.gold).collect()
    availability = coverage.daily_availability(coverage_all)

    first = date.fromisoformat(config.first_forecast_date) if config.first_forecast_date else panel.FIRST_FORECAST_DATE
    latest = availability["acq_date_kyiv"].max()
    if not isinstance(latest, date):
        msg = "no gold coverage: build gold_satellite_day_coverage first"
        raise dg.Failure(msg)
    last_complete = date.fromisoformat(config.last_complete_day) if config.last_complete_day else latest
    history_start = first - timedelta(days=panel.LOOKBACK_DAYS + 1)
    panel.require_contiguous(availability, history_start, last_complete)
    availability = availability.filter(pl.col("acq_date_kyiv") <= last_complete)
    last_forecast = last_complete + timedelta(days=1)

    cell_day = CellDay.scan_dataset(stores.gold).filter(pl.col("acq_date_kyiv").is_between(history_start, last_complete)).collect()
    coverage_rows = coverage_all.filter(pl.col("acq_date_kyiv").is_between(history_start, last_complete))
    input_hashes = {
        CellDay.table_name(): snapshot.content_hash(
            cell_day, key=["acq_date_kyiv", "h3_r6"], exclude=CellDay.columns_with_metadata("lineage")
        ),
        SatelliteDayCoverage.table_name(): snapshot.content_hash(
            coverage_rows, key=["acq_date_kyiv", "satellite"], exclude=SatelliteDayCoverage.columns_with_metadata("lineage")
        ),
        Norm.table_name(): snapshot.content_hash(
            norm_rows, key=["satellite", "h3_r6", "week_of_year"], exclude=Norm.columns_with_metadata("lineage")
        ),
    }
    cfg = snapshot.panel_config(sorted(catalog), version, settings.border_buffer_km, method.version)
    code = snapshot.code_version()
    snap = snapshot.snapshot_id(cfg, input_hashes, code, last_complete)
    manifest_key = f"{Features.dataset_prefix()}/snapshot={snap}/{snapshot.MANIFEST_NAME}"
    if stores.gold.exists(manifest_key):
        context.log.info(f"snapshot {snap} already exists")
        return dg.MaterializeResult(
            metadata={"snapshot": snap, "reused": True},
            check_results=[dg.AssetCheckResult(check_name=n, passed=True) for n in SNAPSHOT_CHECKS],
        )

    inputs = panel.PanelInputs(
        grid=grid, cell_day=cell_day, availability=availability, coverage=coverage_rows, norm=norm_rows, catalog=catalog
    )
    missing = set(availability.filter(pl.col("is_missing"))["acq_date_kyiv"].to_list())
    n_targets = int(grid["is_target"].sum())
    requested_at = datetime.combine(last_complete, time(), UTC)
    problems: dict[str, dict[date, list[str]]] = {name: {} for name in SNAPSHOT_CHECKS}
    total = 0
    for month_first, month_last in snapshot.months(first, last_forecast):
        rows = panel.build_panel(inputs, month_first, month_last)
        found = {
            "panel_complete": snapshot.check_month(rows, n_targets, month_first, month_last, missing, last_complete),
            "no_leakage": snapshot.leakage_probe(inputs, rows, month_last),
        }
        for name, issues in found.items():
            if issues:
                problems[name][month_first] = issues
        if any(found.values()):
            continue
        Features.write(snapshot.with_partitions(rows, snap), stores.gold, requested_at, skip_existing=True)
        total += rows.height
        context.log.info(f"{snap}: {month_first:%Y-%m} written ({rows.height} rows)")
    checks = _check_results(SNAPSHOT_CHECKS, problems)
    if any(problems.values()):
        failed = sorted({m for found in problems.values() for m in found})
        msg = f"snapshot {snap}: {len(failed)} months failed checks, manifest not written: {failed[:_MAX_LISTED]}"
        raise dg.Failure(msg, metadata={name: _describe(found) for name, found in problems.items() if found})
    document = snapshot.manifest(snap, cfg, code, last_complete, first, last_forecast, total, n_targets, sorted(missing), input_hashes)
    stores.gold.put_new(manifest_key, (json.dumps(document, indent=2) + "\n").encode())
    return dg.MaterializeResult(
        metadata={"snapshot": snap, "rows": total, "last_complete_day": last_complete.isoformat(), "missing_days": len(missing)},
        check_results=checks,
    )
