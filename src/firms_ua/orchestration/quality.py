"""
Pipeline quality, measured daily into `serving.pipeline_quality` (see `firms_ua.quality.metrics` for the metrics).

`quality_schedule` recomputes the last 7 days every morning at 10:30 UTC (after ingestion, gold and the forecast), so
late data and late runs are counted. The history (from 2017) is filled once with a backfill of `firms_quality_job`;
one run handles any range, month by month.
"""

from datetime import UTC, date, datetime, timedelta
from typing import Final

import dagster as dg
import polars as pl

from firms_ua.common.sources import HISTORY_START
from firms_ua.datacatalog.gold import SatelliteDayCoverage
from firms_ua.datacatalog.serving import PipelineQuality
from firms_ua.datacatalog.silver import FirmsSilver
from firms_ua.orchestration.gold_assets import Stores, gold_cell_day, gold_satellite_day_coverage
from firms_ua.orchestration.resources import FirmsPipeline
from firms_ua.orchestration.serving_assets import serving_forecast
from firms_ua.quality import metrics

FORECAST_START: Final = date(2026, 12, 3)  # first forecast issued by serving_automation
RECOMPUTE_DAYS: Final = 7
QUALITY_CRON: Final = "30 10 * * *"
_RANGE_START: Final = "dagster/asset_partition_range_start"
_RANGE_END: Final = "dagster/asset_partition_range_end"
_SILVER_COLUMNS: Final = ("acq_date", "satellite", "product", "is_preferred", "in_ukraine", "acq_time", "fetched_at")

quality_partitions: Final = dg.DailyPartitionsDefinition(start_date=HISTORY_START.isoformat(), timezone="UTC")


def _first_materialization(instance: dg.DagsterInstance, key: dg.AssetKey, partition: str) -> datetime | None:
    result = instance.fetch_materializations(dg.AssetRecordsFilter(asset_key=key, asset_partitions=[partition]), limit=1, ascending=True)
    return datetime.fromtimestamp(result.records[0].timestamp, UTC) if result.records else None


def dagster_times(instance: dg.DagsterInstance, day: date) -> metrics.DagsterTimes:
    """
    Read what Dagster recorded for `day`: first gold and forecast materializations and the runs created that day.
    """
    start = datetime(day.year, day.month, day.day, tzinfo=UTC)
    end = start + timedelta(days=1)
    next_day = (day + timedelta(days=1)).isoformat()
    return metrics.DagsterTimes(
        gold_first=_first_materialization(instance, gold_cell_day.key, day.isoformat()),
        forecast_first=_first_materialization(instance, serving_forecast.key, next_day),
        forecast_expected=day + timedelta(days=1) >= FORECAST_START,
        runs_total=instance.get_runs_count(dg.RunsFilter(created_after=start, created_before=end)),
        runs_failed=instance.get_runs_count(dg.RunsFilter(statuses=[dg.DagsterRunStatus.FAILURE], created_after=start, created_before=end)),
    )


def _months(first: date, last: date) -> list[tuple[date, date]]:
    chunks = []
    start = first
    while start <= last:
        next_month = (start.replace(day=1) + timedelta(days=32)).replace(day=1)
        chunks.append((start, min(last, next_month - timedelta(days=1))))
        start = next_month
    return chunks


@dg.asset(
    partitions_def=quality_partitions,
    deps=[gold_satellite_day_coverage],
    backfill_policy=dg.BackfillPolicy.single_run(),
    group_name="monitoring",
    kinds={"python", "parquet"},
    description="Pipeline quality per day: completeness, freshness, product mix and runs (serving.pipeline_quality).",
)
def ops_pipeline_quality(context: dg.AssetExecutionContext, pipeline: FirmsPipeline) -> dg.MaterializeResult:
    """
    Measure every day of the run's partition range, one month of inputs at a time, and replace its partitions.
    """
    window = context.partition_time_window
    first, last = window.start.date(), window.end.date() - timedelta(days=1)
    stores = Stores(pipeline)
    serving = pipeline.storage(stores.settings, "serving", impersonate=stores.settings.serving_service_account)
    written = 0
    for month_first, month_last in _months(first, last):
        coverage = (
            SatelliteDayCoverage.scan_dataset(stores.gold).filter(pl.col("acq_date_kyiv").is_between(month_first, month_last)).collect()
        )
        silver = (
            FirmsSilver.scan_dataset(stores.silver)
            .filter(pl.col("acq_date").is_between(month_first, month_last))
            .select(_SILVER_COLUMNS)
            .collect()
            if FirmsSilver.has_files(stores.silver)
            else pl.DataFrame(schema={c: FirmsSilver.polars_schema()[c] for c in _SILVER_COLUMNS})
        )
        day = month_first
        while day <= month_last:
            rows = pl.concat(
                [
                    metrics.completeness(coverage.filter(pl.col("acq_date_kyiv") == day)),
                    metrics.freshness(silver.filter(pl.col("acq_date") == day)),
                    metrics.timeliness(day, dagster_times(context.instance, day)),
                ]
            ).with_columns(pl.lit(context.run.run_id).alias("run_id"), pl.lit(day).alias("day"))
            PipelineQuality.replace_partition(rows.select(PipelineQuality.column_names()), serving, datetime.now(UTC), {"day": day})
            written += 1
            day += timedelta(days=1)
        context.log.info("pipeline quality %s..%s written", month_first, month_last)
    return dg.MaterializeResult(metadata={"first": first.isoformat(), "last": last.isoformat(), "days": written})


quality_job: Final = dg.define_asset_job(
    "firms_quality_job",
    selection=[ops_pipeline_quality],
    description="Pipeline-quality metrics for a range of days (the schedule does the last week; backfill for history).",
)


@dg.schedule(job=quality_job, cron_schedule=QUALITY_CRON, execution_timezone="UTC", default_status=dg.DefaultScheduleStatus.RUNNING)
def quality_schedule(context: dg.ScheduleEvaluationContext) -> dg.RunRequest:
    """
    Recompute the last `RECOMPUTE_DAYS` days (up to yesterday) in one run.
    """
    today = context.scheduled_execution_time.date()
    first, last = today - timedelta(days=RECOMPUTE_DAYS), today - timedelta(days=1)
    return dg.RunRequest(run_key=f"quality:{today}", tags={_RANGE_START: first.isoformat(), _RANGE_END: last.isoformat()})
