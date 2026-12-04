"""
Serving tables: the daily forecasts the map and the evaluation read (bucket `<root>-serving`).
"""

import pandera.polars as pa
import polars as pl

from firms_ua.datacatalog_core.parquet_table import ParquetTable


class Forecast(ParquetTable):
    """
    One row per target cell, forecast date D and horizon h: calibrated probabilities for target day D-1+h.

    Issued once, on the morning of D, from the champion models of that moment, and never recomputed: the table is the
    record of what was forecast. `p_any` is the probability of any VIIRS detection in the cell that day; `p_excess` of
    more detections than the pre-war norm's 95th percentile. Neither is a probability of a strike or of shelling.
    """

    h3_r6: pl.UInt64 = pa.Field(description="H3 cell, resolution 6 (target cells only)")
    horizon: pl.UInt8 = pa.Field(description="Horizon h, 1..5 (h = 1: the forecast date itself)")
    target_date: pl.Date = pa.Field(description="Kyiv day the probabilities are for: D-1+h")
    p_any: pl.Float32 = pa.Field(description="Calibrated probability of any detection on the target day")
    p_excess: pl.Float32 = pa.Field(description="Calibrated probability of detections above the pre-war norm's 95th percentile")
    model_any: pl.String = pa.Field(description="Registered model and version for p_any, e.g. firms_bin_h1/3", metadata={"lineage": True})
    model_excess: pl.String = pa.Field(description="Registered model and version for p_excess", metadata={"lineage": True})
    snapshot: pl.String = pa.Field(description="Training snapshot of the p_any model", metadata={"lineage": True})
    run_id: pl.String = pa.Field(description="Dagster run that issued the forecast", metadata={"lineage": True})
    forecast_date: pl.Date = pa.Field(description="Forecast date D (Kyiv): uses data up to the end of D-1 (partition)")

    class Config:
        """
        Table identity and layout.
        """

        name = "serving.forecast"
        metadata = {"version": 1, "partition_by": ("forecast_date",)}


class ForecastEval(ParquetTable):
    """
    One row per target day T, issued forecast (date D, horizon h with D-1+h = T) and event: how it scored against T.

    Written once T's gold data exists, and again if gold T is rebuilt (late satellite data). The truth is the panel's
    own target (`y_bin_h1` / `y_excess_h1` of forecast date T), so it is defined exactly as in training. A day with no
    satellite data has no row.
    """

    forecast_date: pl.Date = pa.Field(description="Forecast date D of the scored forecast")
    horizon: pl.UInt8 = pa.Field(description="Horizon h, 1..5")
    event: pl.String = pa.Field(description="'any' (p_any vs y_bin) or 'excess' (p_excess vs y_excess)")
    model: pl.String = pa.Field(description="Registered model and version that made the forecast", metadata={"lineage": True})
    n_cells: pl.UInt32 = pa.Field(description="Cells scored (cells with a defined truth)")
    n_events: pl.UInt32 = pa.Field(description="Cells where the event happened")
    expected: pl.Float64 = pa.Field(description="Sum of the forecast probabilities: the expected number of events")
    brier: pl.Float64 = pa.Field(description="Mean squared error of the probabilities")
    pr_auc: pl.Float64 = pa.Field(nullable=True, description="Average precision; null on a day without events")
    capture_top5pct: pl.Float64 = pa.Field(nullable=True, description="Share of the events in the top 5% of cells; null without events")
    run_id: pl.String = pa.Field(description="Dagster run that scored it", metadata={"lineage": True})
    target_date: pl.Date = pa.Field(description="Kyiv day T that was forecast (partition)")

    class Config:
        """
        Table identity and layout.
        """

        name = "serving.forecast_eval"
        metadata = {"version": 1, "partition_by": ("target_date",)}


class PipelineQuality(ParquetTable):
    """
    Pipeline quality of one day, long format: one row per metric and scope (a satellite or 'all').

    Measured from the data and from Dagster, separately from model quality: completeness (satellite-days delivered,
    detections), freshness (hours from overpass to fetch, from the end of the day to gold and to the forecast),
    product mix (share of Standard Processing) and operations (runs and failures). Recomputed daily for the last week,
    so late data and late runs are counted.
    """

    metric: pl.String = pa.Field(description="Metric name, see firms_ua.quality.metrics")
    scope: pl.String = pa.Field(description="Satellite (snpp, noaa20, noaa21) or 'all'")
    value: pl.Float64 = pa.Field(nullable=True, description="Value; null when it cannot be measured that day")
    unit: pl.String = pa.Field(description="'flag' (0/1), 'count', 'share' (0..1) or 'hours'")
    run_id: pl.String = pa.Field(description="Dagster run that measured it", metadata={"lineage": True})
    day: pl.Date = pa.Field(description="The measured day (partition)")

    class Config:
        """
        Table identity and layout.
        """

        name = "serving.pipeline_quality"
        metadata = {"version": 1, "partition_by": ("day",)}
