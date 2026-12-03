"""
Jobs, schedules and sensors: the ingestion runs on its own, with no manual launch.

- `ingest_schedule` (daily, on by default) requests every raw partition Dagster has not materialized yet. The first tick
  is the historical backfill (one run per satellite, from its first day, 2017-01-01 at the earliest, to yesterday);
  later ticks fetch the new day and retry any day whose run failed.
- Bronze follows raw through declarative automation: `ingestion_automation` builds bronze for every raw partition that
  was just materialized.
- Silver follows bronze the same way (`silver_automation`). Its history is built once by a manual backfill of
  `silver_job` (activity first, then silver; see `orchestration/README.md`).
- Gold coverage and cell-day follow silver through `gold_automation`, which is **stopped by default**: start it after
  the gold history backfill (`gold_job`). Panel snapshots are built by hand (`gold_snapshot_job`).
- The daily forecast follows gold through `serving_automation`, **stopped by default**: start it once champion models
  are registered in MLflow. `serving_job` issues (or re-issues) chosen days by hand.
"""

from datetime import timedelta
from typing import Final

import dagster as dg

from firms_ua.common.settings import Settings
from firms_ua.common.sources import HISTORY_START, default_catalog
from firms_ua.orchestration.assets import firms_bronze, firms_raw
from firms_ua.orchestration.gold_assets import gold_cell_day, gold_features, gold_grid_cells, gold_norm, gold_satellite_day_coverage
from firms_ua.orchestration.partitions import to_key, to_partitions
from firms_ua.orchestration.planning import missing_ranges
from firms_ua.orchestration.serving_assets import gold_features_daily, serving_forecast
from firms_ua.orchestration.silver_assets import firms_h3_activity, firms_silver

# 06:00 UTC leaves several hours after the day's last overpass for NRT to arrive; detections that arrive later are filled
# in when SP replaces NRT.
INGEST_CRON: Final = "0 6 * * *"
_RANGE_START_TAG: Final = "dagster/asset_partition_range_start"
_RANGE_END_TAG: Final = "dagster/asset_partition_range_end"

ingest_job: Final = dg.define_asset_job(
    "firms_ingest_job",
    selection=[firms_raw],
    description="FIRMS API -> raw for the selected (day, satellite) partitions; bronze follows automatically.",
)

# Evaluates `firms_bronze`'s automation condition every minute and launches bronze runs (as backfills, so a whole
# backfill's partitions are built in one run). Running by default: without it bronze is never built.
ingestion_automation: Final = dg.AutomationConditionSensorDefinition(
    "ingestion_automation",
    target=dg.AssetSelection.assets(firms_bronze),
    default_status=dg.DefaultSensorStatus.RUNNING,
    minimum_interval_seconds=60,
)

silver_job: Final = dg.define_asset_job(
    "firms_silver_job",
    selection=[firms_h3_activity, firms_silver],
    description="Bronze -> silver (H3 activity, then detections) for the selected days; use it for the history backfill.",
)

# Rebuilds silver partitions whose bronze (or activity history) changed. Running by default.
silver_automation: Final = dg.AutomationConditionSensorDefinition(
    "silver_automation",
    target=dg.AssetSelection.assets(firms_h3_activity, firms_silver),
    default_status=dg.DefaultSensorStatus.RUNNING,
    minimum_interval_seconds=60,
)

gold_job: Final = dg.define_asset_job(
    "firms_gold_job",
    selection=[gold_satellite_day_coverage, gold_cell_day],
    description="Silver -> gold coverage and cell-day counts for the selected Kyiv days; use it for the history backfill.",
)

gold_snapshot_job: Final = dg.define_asset_job(
    "firms_gold_snapshot_job",
    selection=[gold_grid_cells, gold_norm, gold_features],
    description="Rebuild the grid (idempotent), build the norm if its method version is new, and build a new immutable panel snapshot.",
)

# Rebuilds gold coverage and cell-day partitions whose silver changed. Stopped by default: start it once the gold
# history is backfilled, so that the backfill is not split into many small runs.
gold_automation: Final = dg.AutomationConditionSensorDefinition(
    "gold_automation",
    target=dg.AssetSelection.assets(gold_satellite_day_coverage, gold_cell_day),
    default_status=dg.DefaultSensorStatus.STOPPED,
    minimum_interval_seconds=60,
)


serving_job: Final = dg.define_asset_job(
    "firms_serving_job",
    selection=[gold_features_daily, serving_forecast],
    description="Daily features and forecast for the selected forecast dates (normally issued by serving_automation).",
)

# Issues the newest forecast once gold has the previous day. Stopped by default: without champion models every run fails.
serving_automation: Final = dg.AutomationConditionSensorDefinition(
    "serving_automation",
    target=dg.AssetSelection.assets(gold_features_daily, serving_forecast),
    default_status=dg.DefaultSensorStatus.STOPPED,
    minimum_interval_seconds=60,
)


@dg.schedule(job=ingest_job, cron_schedule=INGEST_CRON, execution_timezone="UTC", default_status=dg.DefaultScheduleStatus.RUNNING)
def ingest_schedule(context: dg.ScheduleEvaluationContext) -> list[dg.RunRequest]:
    """
    Request one run per satellite and range of consecutive days that are not materialized yet (up to yesterday).
    """
    today = context.scheduled_execution_time.date()
    materialized = set(to_partitions(context.instance.get_materialized_partitions(firms_raw.key)))
    catalog = default_catalog(Settings().snpp_last_day)
    ranges = missing_ranges(catalog, materialized, HISTORY_START, today - timedelta(days=1))
    return [
        dg.RunRequest(
            run_key=f"ingest:{today.isoformat()}:{satellite}:{first.isoformat()}:{last.isoformat()}",
            tags={
                _RANGE_START_TAG: to_key((satellite, first)),
                _RANGE_END_TAG: to_key((satellite, last)),
                "trigger": "ingest_schedule",
            },
        )
        for satellite, first, last in ranges
    ]
