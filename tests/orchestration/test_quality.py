"""
End to end in local storage: measure a few days of pipeline quality from gold coverage (no silver yet).
"""

from datetime import timedelta
from pathlib import Path

import dagster as dg
import polars as pl
from test_gold_assets import seed_gold
from test_serving_assets import DAY
from test_silver_assets import LocalPipeline

from firms_ua.datacatalog.serving import PipelineQuality
from firms_ua.orchestration.quality import ops_pipeline_quality
from firms_ua.storage.local import LocalStorage


def test_quality_range_is_written_per_day(tmp_path: Path) -> None:
    """
    A three-day range in one run writes one partition per day with completeness and timeliness rows.
    """
    seed_gold(tmp_path, DAY - timedelta(days=10), DAY, missing=set())
    first = DAY - timedelta(days=2)
    job = dg.Definitions(
        assets=[ops_pipeline_quality], resources={"pipeline": LocalPipeline(root=str(tmp_path))}
    ).resolve_implicit_global_asset_job_def()
    result = job.execute_in_process(
        tags={"dagster/asset_partition_range_start": first.isoformat(), "dagster/asset_partition_range_end": DAY.isoformat()}
    )
    assert result.success
    rows = PipelineQuality.scan_dataset(LocalStorage(tmp_path / "serving")).collect()
    assert sorted(rows["day"].unique().to_list()) == [first + timedelta(days=i) for i in range(3)]
    assert rows.filter(pl.col("metric") == "satellite_scheduled").height > 0
    assert rows.filter(pl.col("metric") == "runs_total").height == 3
