"""
Gold tables: the H3 r6 x Kyiv-day panel for forecasting thermal-anomaly activity.

`GridCells`, `SatelliteDayCoverage` and `CellDay` are base tables (rebuilt per partition); `Norm` is the static
pre-war norm (one partition per method version); `Features` is an immutable snapshot built on demand. A detection is
the center of a VIIRS pixel, and a day without data is missing, never zero.
"""

import pandera.polars as pa
import polars as pl

from firms_ua.datacatalog_core.parquet_table import ParquetTable
from firms_ua.silver.labels import SATELLITES

COVERAGE_STATUSES = ("ok", "quiet", "gap")
GAP_REASONS = ("log", "threshold")
HORIZONS = (1, 2, 3, 4, 5)


class GridCells(ParquetTable):
    """
    Every H3 r6 cell of Ukraine plus a buffer strip, with neighbour lists; only `is_target` cells get forecasts.
    """

    h3_r6: pl.UInt64 = pa.Field(description="H3 cell, resolution 6 (about 36 km2)")
    latitude: pl.Float64 = pa.Field(description="Cell centroid latitude")
    longitude: pl.Float64 = pa.Field(description="Cell centroid longitude")
    is_target: pl.Boolean = pa.Field(description="Centroid on Ukrainian land (border polygon clipped to land): gets targets")
    border_distance_km: pl.Float32 = pa.Field(description="Centroid distance to the border polygon (with territorial sea), 0 inside")
    ring_1: pl.List(pl.UInt64) = pa.Field(description="The 6 cells at grid distance 1")
    ring_2: pl.List(pl.UInt64) = pa.Field(description="The 12 cells at grid distance 2")
    disk_4: pl.List(pl.UInt64) = pa.Field(description="The 61 cells within grid distance 4 (about 26 km), the cell itself included")
    boundary_version: pl.String = pa.Field(description="Hash of the border and land polygons and the buffer (partition)")

    class Config:
        """
        Table identity and layout.
        """

        name = "gold.grid_cells"
        metadata = {"version": 1, "partition_by": ("boundary_version",)}


class SatelliteDayCoverage(ParquetTable):
    """
    Per satellite and Kyiv day: was it scheduled, and did it deliver (ok), see nothing (quiet) or miss the day (gap).
    """

    satellite: pl.Enum(SATELLITES) = pa.Field(description="Satellite")
    scheduled: pl.Boolean = pa.Field(description="The satellite was in operation that day (from the source catalog)")
    status: pl.Enum(COVERAGE_STATUSES) = pa.Field(
        nullable=True,
        description="ok: rows present; quiet: none, with no other satellite >= threshold; gap: missing data; null if not scheduled",
    )
    gap_reason: pl.Enum(GAP_REASONS) = pa.Field(
        nullable=True,
        description="log: a UTC day of the Kyiv day is not logged ok in bronze; threshold: no rows while another satellite has many",
    )
    n_detections: pl.UInt32 = pa.Field(description="Preferred detections of the satellite that Kyiv day (border buffer included)")
    run_id: pl.String = pa.Field(description="Dagster run that built the partition", metadata={"lineage": True})
    acq_date_kyiv: pl.Date = pa.Field(description="Calendar day in Europe/Kyiv (partition)")

    class Config:
        """
        Table identity and layout.
        """

        name = "gold.satellite_day_coverage"
        metadata = {"version": 1, "partition_by": ("acq_date_kyiv",)}


class CellDay(ParquetTable):
    """
    Preferred detections per H3 r6 cell and Kyiv day; cells with none are absent (a true zero on a covered day).
    """

    h3_r6: pl.UInt64 = pa.Field(description="H3 cell, resolution 6")
    n_detections: pl.UInt32 = pa.Field(description="Preferred detections, every type")
    n_static: pl.UInt32 = pa.Field(description="Detections with type 2 (static land source) or is_persistent_hotspot")
    n_other: pl.UInt32 = pa.Field(description="n_detections - n_static")
    n_snpp: pl.UInt32 = pa.Field(description="Detections by Suomi NPP")
    n_noaa20: pl.UInt32 = pa.Field(description="Detections by NOAA-20")
    n_noaa21: pl.UInt32 = pa.Field(description="Detections by NOAA-21")
    n_night: pl.UInt32 = pa.Field(description="Night detections")
    frp_sum: pl.Float32 = pa.Field(description="Sum of FRP, MW (grows with pixel size: a weak feature)")
    frp_max: pl.Float32 = pa.Field(description="Maximum FRP, MW")
    run_id: pl.String = pa.Field(description="Dagster run that built the partition", metadata={"lineage": True})
    acq_date_kyiv: pl.Date = pa.Field(description="Calendar day in Europe/Kyiv (partition)")

    class Config:
        """
        Table identity and layout.
        """

        name = "gold.cell_day"
        metadata = {"version": 1, "partition_by": ("acq_date_kyiv",)}


class Norm(ParquetTable):
    """
    Pre-war norm: the expected detections per observed day of a satellite, per cell and week of the year.

    Built from 2018-01-01..2022-02-23, observed days only (status ok or quiet), and shrunk towards the cell's disk_4 rate.
    NOAA-21 has no pre-war data: its rows copy NOAA-20.
    """

    satellite: pl.Enum(SATELLITES) = pa.Field(description="Satellite")
    h3_r6: pl.UInt64 = pa.Field(description="H3 cell, resolution 6 (every grid cell, buffer included)")
    week_of_year: pl.UInt8 = pa.Field(description="Week of the year 1..52: (day of year - 1) // 7 + 1, days 358..366 in week 52")
    lambda_raw: pl.Float32 = pa.Field(description="Detections per observed day in weeks w-2..w+2 (pooled mean or median of years)")
    lambda_shrunk: pl.Float32 = pa.Field(
        description="lambda_raw shrunk towards the disk_4 rate: (raw * days + k * disk) / (days + k); always > 0 (the norm used)"
    )
    n_obs_days: pl.UInt16 = pa.Field(description="Observed satellite-days behind the estimate")
    n_years: pl.UInt8 = pa.Field(description="Years with observed days in the window")
    static_cell: pl.Boolean = pa.Field(description="The cell had a static-source detection in the norm period (cell class)")
    dispersion: pl.Float32 = pa.Field(
        description="Negative-binomial alpha of the cell's class (variance = norm + alpha * norm^2; 0 = Poisson), fitted on the norm period"
    )
    run_id: pl.String = pa.Field(description="Dagster run that built the partition", metadata={"lineage": True})
    method_version: pl.String = pa.Field(description="Variant, shrinkage, period and algorithm version (partition)")

    class Config:
        """
        Table identity and layout.
        """

        name = "gold.norm"
        metadata = {"version": 1, "partition_by": ("method_version",)}


class _PanelColumns(ParquetTable):
    """
    The keys and features of a panel row (shared by the training snapshots and the daily serving features).

    Null features mean the day(s) they read had no data.
    """

    h3_r6: pl.UInt64 = pa.Field(description="H3 cell, resolution 6 (target cells only)")
    forecast_date: pl.Date = pa.Field(description="Forecast date D (Kyiv): features use days up to D-1")
    # Own history.
    y_bin_lag1: pl.Float32 = pa.Field(nullable=True, description="Any detection on D-1")
    y_bin_lag2: pl.Float32 = pa.Field(nullable=True, description="Any detection on D-2")
    y_bin_lag3: pl.Float32 = pa.Field(nullable=True, description="Any detection on D-3")
    y_bin_lag7: pl.Float32 = pa.Field(nullable=True, description="Any detection on D-7")
    y_bin_lag14: pl.Float32 = pa.Field(nullable=True, description="Any detection on D-14")
    n_other_lag1: pl.Float32 = pa.Field(nullable=True, description="Non-static detections on D-1")
    n_other_lag2: pl.Float32 = pa.Field(nullable=True, description="Non-static detections on D-2")
    n_other_lag3: pl.Float32 = pa.Field(nullable=True, description="Non-static detections on D-3")
    n_other_lag7: pl.Float32 = pa.Field(nullable=True, description="Non-static detections on D-7")
    n_other_lag14: pl.Float32 = pa.Field(nullable=True, description="Non-static detections on D-14")
    n_other_sum7: pl.Float32 = pa.Field(nullable=True, description="Non-static detections over D-7..D-1 (days with data)")
    n_other_sum28: pl.Float32 = pa.Field(nullable=True, description="Non-static detections over D-28..D-1 (days with data)")
    active_days7: pl.Float32 = pa.Field(nullable=True, description="Days with any detection over D-7..D-1")
    active_days28: pl.Float32 = pa.Field(nullable=True, description="Days with any detection over D-28..D-1")
    days_since_active: pl.Float32 = pa.Field(
        nullable=True, description="Days from the last day with any detection to D-1 (0: active on D-1); 365 when none in D-365..D-1"
    )
    # Neighbours (non-static detections only, the cell itself excluded).
    ring1_active_lag1: pl.Float32 = pa.Field(nullable=True, description="Active ring_1 cells on D-1")
    ring1_n_other_lag1: pl.Float32 = pa.Field(nullable=True, description="Non-static detections in ring_1 on D-1")
    ring1_active_sum7: pl.Float32 = pa.Field(nullable=True, description="Active ring_1 cell-days over D-7..D-1")
    ring1_n_other_sum7: pl.Float32 = pa.Field(nullable=True, description="Non-static detections in ring_1 over D-7..D-1")
    ring2_active_lag1: pl.Float32 = pa.Field(nullable=True, description="Active ring_2 cells on D-1")
    ring2_n_other_lag1: pl.Float32 = pa.Field(nullable=True, description="Non-static detections in ring_2 on D-1")
    ring2_active_sum7: pl.Float32 = pa.Field(nullable=True, description="Active ring_2 cell-days over D-7..D-1")
    ring2_n_other_sum7: pl.Float32 = pa.Field(nullable=True, description="Non-static detections in ring_2 over D-7..D-1")
    disk4_active_lag1: pl.Float32 = pa.Field(nullable=True, description="Active disk_4 cells (self excluded) on D-1")
    disk4_n_other_lag1: pl.Float32 = pa.Field(nullable=True, description="Non-static detections in disk_4 (self excluded) on D-1")
    disk4_active_sum7: pl.Float32 = pa.Field(nullable=True, description="Active disk_4 cell-days (self excluded) over D-7..D-1")
    disk4_n_other_sum7: pl.Float32 = pa.Field(nullable=True, description="Non-static detections in disk_4 (self excluded) over D-7..D-1")
    # Static sources.
    n_static_lag1: pl.Float32 = pa.Field(nullable=True, description="Static-source detections on D-1")
    n_static_mean90: pl.Float32 = pa.Field(nullable=True, description="Mean static-source detections per day over D-90..D-1")
    n_static_mean365: pl.Float32 = pa.Field(nullable=True, description="Mean static-source detections per day over D-365..D-1")
    # Coverage.
    n_sat_available_lag1: pl.Float32 = pa.Field(nullable=True, description="Satellites that delivered data on D-1")
    n_sat_available_mean7: pl.Float32 = pa.Field(nullable=True, description="Mean satellites that delivered data over D-7..D-1")
    n_sat_scheduled_h1: pl.Float32 = pa.Field(description="Satellites scheduled on target day D (known in advance)")
    n_sat_scheduled_h2: pl.Float32 = pa.Field(description="Satellites scheduled on D+1")
    n_sat_scheduled_h3: pl.Float32 = pa.Field(description="Satellites scheduled on D+2")
    n_sat_scheduled_h4: pl.Float32 = pa.Field(description="Satellites scheduled on D+3")
    n_sat_scheduled_h5: pl.Float32 = pa.Field(description="Satellites scheduled on D+4")
    # Calendar.
    day_of_week: pl.Float32 = pa.Field(description="ISO day of week of D, 1 = Monday")
    doy_sin: pl.Float32 = pa.Field(description="sin(2 pi day-of-year / 365.25) of D")
    doy_cos: pl.Float32 = pa.Field(description="cos(2 pi day-of-year / 365.25) of D")
    # Pre-war norm (gold.norm): excess = detections above the Poisson 95th percentile of the norm.
    lambda_norm_h1: pl.Float32 = pa.Field(nullable=True, description="Norm detections on D: sum over the satellites scheduled that day")
    lambda_norm_h2: pl.Float32 = pa.Field(nullable=True, description="Norm detections on D+1: sum over the satellites scheduled that day")
    lambda_norm_h3: pl.Float32 = pa.Field(nullable=True, description="Norm detections on D+2: sum over the satellites scheduled that day")
    lambda_norm_h4: pl.Float32 = pa.Field(nullable=True, description="Norm detections on D+3: sum over the satellites scheduled that day")
    lambda_norm_h5: pl.Float32 = pa.Field(nullable=True, description="Norm detections on D+4: sum over the satellites scheduled that day")
    excess_ratio_sum7: pl.Float32 = pa.Field(nullable=True, description="log((detections + 1) / (norm + 1)) over D-7..D-1 (days with data)")
    excess_ratio_sum28: pl.Float32 = pa.Field(
        nullable=True, description="log((detections + 1) / (norm + 1)) over D-28..D-1 (days with data)"
    )
    excess_days28: pl.Float32 = pa.Field(nullable=True, description="Days above the norm's 95th percentile over D-28..D-1")
    disk4_excess_sum7: pl.Float32 = pa.Field(nullable=True, description="disk_4 cell-days (self excluded) above the norm over D-7..D-1")


class Features(_PanelColumns):
    """
    One row per target cell and forecast date D: features from data up to the end of D-1, targets for days D-1+h.

    Null features mean the day(s) they read had no data; null targets mean the target day is missing or not yet complete.
    """

    # Targets: target day of horizon h is D-1+h.
    y_bin_h1: pl.Boolean = pa.Field(nullable=True, description="Any detection on D (null: missing or incomplete day)")
    y_bin_h2: pl.Boolean = pa.Field(nullable=True, description="Any detection on D+1")
    y_bin_h3: pl.Boolean = pa.Field(nullable=True, description="Any detection on D+2")
    y_bin_h4: pl.Boolean = pa.Field(nullable=True, description="Any detection on D+3")
    y_bin_h5: pl.Boolean = pa.Field(nullable=True, description="Any detection on D+4")
    y_count_h1: pl.UInt32 = pa.Field(nullable=True, description="Detections on D (exposure: n_sat_scheduled_h1)")
    y_count_h2: pl.UInt32 = pa.Field(nullable=True, description="Detections on D+1")
    y_count_h3: pl.UInt32 = pa.Field(nullable=True, description="Detections on D+2")
    y_count_h4: pl.UInt32 = pa.Field(nullable=True, description="Detections on D+3")
    y_count_h5: pl.UInt32 = pa.Field(nullable=True, description="Detections on D+4")
    y_excess_h1: pl.Boolean = pa.Field(
        nullable=True, description="Detections on D above the norm's 95th percentile (satellites with data that day; null like y_bin)"
    )
    y_excess_h2: pl.Boolean = pa.Field(nullable=True, description="Detections on D+1 above the norm's 95th percentile")
    y_excess_h3: pl.Boolean = pa.Field(nullable=True, description="Detections on D+2 above the norm's 95th percentile")
    y_excess_h4: pl.Boolean = pa.Field(nullable=True, description="Detections on D+3 above the norm's 95th percentile")
    y_excess_h5: pl.Boolean = pa.Field(nullable=True, description="Detections on D+4 above the norm's 95th percentile")
    snapshot: pl.String = pa.Field(description="Snapshot id (partition)")
    forecast_month: pl.String = pa.Field(description="YYYY-MM of forecast_date (partition)")

    class Config:
        """
        Table identity and layout.
        """

        name = "gold.features"
        metadata = {"version": 2, "partition_by": ("snapshot", "forecast_month")}


class FeaturesDaily(_PanelColumns):
    """
    The panel features of one forecast date, built each morning for serving (no targets: the days have not happened).

    Built by the same code as the snapshots (`panel.build_panel`), so training and serving rows cannot drift apart.
    """

    built_from: pl.String = pa.Field(
        description="Content hash of the gold inputs read (cell-day, coverage, norm)", metadata={"lineage": True}
    )
    run_id: pl.String = pa.Field(description="Dagster run that built the partition", metadata={"lineage": True})

    class Config:
        """
        Table identity and layout.
        """

        name = "gold.features_daily"
        metadata = {"version": 1, "partition_by": ("forecast_date",)}
