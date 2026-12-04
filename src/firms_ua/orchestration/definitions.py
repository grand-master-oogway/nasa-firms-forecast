"""
The Dagster code location: `dagster dev -m firms_ua.orchestration.definitions`.
"""

from typing import Final

import dagster as dg

from firms_ua.orchestration.assets import firms_bronze, firms_raw
from firms_ua.orchestration.gold_assets import gold_cell_day, gold_features, gold_grid_cells, gold_norm, gold_satellite_day_coverage
from firms_ua.orchestration.monitoring import health_alert, monitoring_automation, run_failure_alert, serving_forecast_eval
from firms_ua.orchestration.quality import ops_pipeline_quality, quality_job, quality_schedule
from firms_ua.orchestration.resources import FirmsPipeline
from firms_ua.orchestration.schedules import (
    gold_automation,
    gold_job,
    gold_snapshot_job,
    ingest_job,
    ingest_schedule,
    ingestion_automation,
    serving_automation,
    serving_job,
    silver_automation,
    silver_job,
)
from firms_ua.orchestration.serving_assets import gold_features_daily, serving_forecast
from firms_ua.orchestration.silver_assets import firms_h3_activity, firms_silver

defs: Final = dg.Definitions(
    assets=[
        firms_raw,
        firms_bronze,
        firms_h3_activity,
        firms_silver,
        gold_grid_cells,
        gold_satellite_day_coverage,
        gold_cell_day,
        gold_norm,
        gold_features,
        gold_features_daily,
        serving_forecast,
        serving_forecast_eval,
        ops_pipeline_quality,
    ],
    jobs=[ingest_job, silver_job, gold_job, gold_snapshot_job, serving_job, quality_job],
    schedules=[ingest_schedule, quality_schedule],
    sensors=[
        ingestion_automation,
        silver_automation,
        gold_automation,
        serving_automation,
        monitoring_automation,
        run_failure_alert,
        health_alert,
    ],
    resources={"pipeline": FirmsPipeline()},
)
