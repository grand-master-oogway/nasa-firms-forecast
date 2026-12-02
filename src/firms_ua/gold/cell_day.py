"""
Silver detections -> preferred detection counts per H3 r6 cell and Kyiv day.
"""

from datetime import date

import polars as pl

from firms_ua.datacatalog.gold import CellDay
from firms_ua.gold.grid import to_r6


def kyiv_day_rows(silver: pl.DataFrame, day: date) -> pl.DataFrame:
    """
    Keep the preferred detections of Kyiv day `day` (silver must hold UTC days `day - 1` and `day`).

    Every type stays (the target counts them all); invalid-brightness rows stay too (bad attribute, real detection).
    """
    return silver.filter((pl.col("acq_date_kyiv") == day) & pl.col("is_preferred"))


def satellite_counts(rows: pl.DataFrame) -> dict[str, int]:
    """
    Return the number of rows per satellite.
    """
    counts = rows.group_by(pl.col("satellite").cast(pl.String)).len()
    return dict(zip(counts["satellite"].to_list(), counts["len"].to_list(), strict=True))


def aggregate(rows: pl.DataFrame, day: date, run_id: str) -> pl.DataFrame:
    """
    Count the rows of one Kyiv day per r6 cell (cells without rows are absent).

    `n_static` counts SP `type == 2` (static land source) or `is_persistent_hotspot` (the rule that also works for NRT).
    """
    static = (pl.col("type") == 2).fill_null(value=False) | pl.col("is_persistent_hotspot")
    u32 = pl.UInt32
    out = (
        rows.with_columns(to_r6(rows["h3_r7"]).alias("h3_r6"))
        .group_by("h3_r6")
        .agg(
            pl.len().cast(u32).alias("n_detections"),
            static.sum().cast(u32).alias("n_static"),
            (pl.col("satellite") == "snpp").sum().cast(u32).alias("n_snpp"),
            (pl.col("satellite") == "noaa20").sum().cast(u32).alias("n_noaa20"),
            (pl.col("satellite") == "noaa21").sum().cast(u32).alias("n_noaa21"),
            (pl.col("daynight") == "night").sum().cast(u32).alias("n_night"),
            pl.col("frp").sum().cast(pl.Float32).alias("frp_sum"),
            pl.col("frp").max().cast(pl.Float32).alias("frp_max"),
        )
        .with_columns(
            (pl.col("n_detections") - pl.col("n_static")).alias("n_other"),
            pl.lit(run_id).alias("run_id"),
            pl.lit(day).alias("acq_date_kyiv"),
        )
        .sort("h3_r6")
    )
    return out.select(CellDay.column_names()).cast(dict(CellDay.polars_schema()))
