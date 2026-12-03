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
