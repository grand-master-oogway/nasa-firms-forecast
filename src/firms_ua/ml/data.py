"""
Loading a gold snapshot for training and evaluation: targets, row selection and the negative subsample.

Rows come from one `gold.features` snapshot, read one forecast month at a time so the whole table (tens of millions of
rows) is never held at once. Rows with a null target for the chosen horizon are dropped, never filled.

The training subsample keeps every positive and a fixed share of negatives. The draw for a row depends only on its key
and the seed (`row_uniform`), not on the order of rows or files, so the same snapshot, seed and rate always give the
same rows. One load serves every target and horizon: a row is kept if it is positive for any of them or its draw is
below the rate, and `select_target` then keeps exactly "all positives + rate of negatives" for one target.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from enum import StrEnum
from typing import Final

import numpy as np
import polars as pl

from firms_ua.datacatalog.gold import HORIZONS, Features
from firms_ua.gold import panel
from firms_ua.storage.base import Storage

KEYS: Final = panel.KEYS
FEATURES: Final = panel.FEATURES
_U: Final = "_u"
_MASK64: Final = (1 << 64) - 1


class Target(StrEnum):
    """
    What is forecast: any detection, or detections above the pre-war norm.
    """

    BIN = "y_bin"
    EXCESS = "y_excess"


def target_column(target: Target, horizon: int) -> str:
    """
    Return the column of `target` at `horizon` (target day = forecast date + horizon - 1).
    """
    return f"{target}_h{horizon}"


ALL_TARGETS: Final = tuple(target_column(t, h) for t in Target for h in HORIZONS)


@dataclass(frozen=True, slots=True, kw_only=True)
class Subsample:
    """
    Negative subsampling of training rows.
    """

    negative_rate: float = 0.05
    seed: int = 0


def row_uniform(cells: np.ndarray, days: np.ndarray, seed: int) -> np.ndarray:
    """
    Return a uniform [0, 1) draw per row from its key (cell id, day number) and the seed: splitmix64 of the mixed key.

    Pure integer arithmetic, so the value is the same on every machine, library version and row order.
    """
    with np.errstate(over="ignore"):
        x = cells.astype(np.uint64) ^ (days.astype(np.uint64) * np.uint64(0x9E3779B97F4A7C15)) ^ np.uint64(seed & _MASK64)
        x = x + np.uint64(0x9E3779B97F4A7C15)
        x = (x ^ (x >> np.uint64(30))) * np.uint64(0xBF58476D1CE4E5B9)
        x = (x ^ (x >> np.uint64(27))) * np.uint64(0x94D049BB133111EB)
        x = x ^ (x >> np.uint64(31))
    return (x >> np.uint64(11)).astype(np.float64) / float(1 << 53)


def with_uniform(frame: pl.DataFrame, seed: int) -> pl.DataFrame:
    """
    Add the row's draw `_u` (see `row_uniform`).
    """
    days = frame["forecast_date"].cast(pl.Int32).to_numpy()
    return frame.with_columns(pl.Series(_U, row_uniform(frame["h3_r6"].to_numpy(), days, seed)))


def scan_snapshot(store: Storage, snapshot: str) -> pl.LazyFrame:
    """
    Return the rows of one snapshot (partition columns dropped).
    """
    return Features.scan_dataset(store).filter(pl.col("snapshot") == snapshot).drop("snapshot", "forecast_month")


def months_between(first: date, last: date) -> list[str]:
    """
    Return the `forecast_month` values (YYYY-MM) of `[first, last]`, in order.
    """
    out: list[str] = []
    year, month = first.year, first.month
    while (year, month) <= (last.year, last.month):
        out.append(f"{year:04d}-{month:02d}")
        year, month = (year + 1, 1) if month == 12 else (year, month + 1)  # noqa: PLR2004
    return out


def load_training(
    store: Storage,
    snapshot: str,
    first: date,
    last: date,
    sample: Subsample,
    columns: Sequence[str] = FEATURES,
    targets: Sequence[str] = ALL_TARGETS,
) -> pl.DataFrame:
    """
    Load forecast dates `[first, last]` for training: rows positive for any of `targets`, plus the sampled negatives.

    Returns:
        `KEYS`, `columns`, `targets` and `_u`.
    """
    scan = Features.scan_dataset(store).filter(pl.col("snapshot") == snapshot)
    keep = pl.any_horizontal(pl.col(t).fill_null(value=False) for t in targets) | (pl.col(_U) < sample.negative_rate)
    parts = []
    for month in months_between(first, last):
        rows = (
            scan.filter((pl.col("forecast_month") == month) & pl.col("forecast_date").is_between(first, last))
            .select(*KEYS, *columns, *targets)
            .collect()
        )
        parts.append(with_uniform(rows, sample.seed).filter(keep))
    return pl.concat(parts) if parts else pl.DataFrame()


def load_full(store: Storage, snapshot: str, first: date, last: date, columns: Sequence[str], targets: Sequence[str]) -> pl.DataFrame:
    """
    Load every row of forecast dates `[first, last]` (evaluation and calibration: no subsampling).
    """
    scan = Features.scan_dataset(store).filter(pl.col("snapshot") == snapshot)
    parts = [
        scan.filter((pl.col("forecast_month") == month) & pl.col("forecast_date").is_between(first, last))
        .select(*KEYS, *columns, *targets)
        .collect()
        for month in months_between(first, last)
    ]
    return pl.concat(parts) if parts else pl.DataFrame()


def select_target(frame: pl.DataFrame, target: str, sample: Subsample | None = None) -> pl.DataFrame:
    """
    Keep the rows with a known `target`; with `sample`, all positives and the negatives whose draw is below the rate.
    """
    rows = frame.filter(pl.col(target).is_not_null())
    if sample is not None:
        rows = rows.filter(pl.col(target) | (pl.col(_U) < sample.negative_rate))
    return rows
