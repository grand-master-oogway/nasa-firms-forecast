"""
Immutable panel snapshots: a stable id, the per-month build, quality checks and the manifest.

The id is `<YYYYMMDD of the last complete day>-<hash8>`, where the hash covers the panel configuration, the content of the
gold rows it reads and the code version. The same configuration, data and code always give the same id, so a model result
can name exactly the data it used, and a rerun after a failure (or after a base partition was rebuilt with the same data)
reuses the snapshot instead of starting a new one. A different id never overwrites an existing one.

Input content, not input file names: file names carry their write time, and the grid and the base tables are rewritten
whenever they are rebuilt, so names change while the data does not. The grid is not hashed at all: it is fully determined
by the boundary version, buffer and margin (in the configuration) and the code.
"""

import hashlib
import json
import os
from collections.abc import Mapping, Sequence
from datetime import date, timedelta
from importlib.metadata import PackageNotFoundError, version
from typing import Any, Final

import polars as pl

from firms_ua.common.sources import SP_LAST_DAY
from firms_ua.datacatalog.gold import HORIZONS, Features
from firms_ua.gold import norm, panel
from firms_ua.gold.coverage import GAP_THRESHOLD
from firms_ua.gold.grid import GRID_MARGIN_KM, RESOLUTION

MANIFEST_NAME: Final = "manifest.json"
_HASH_BATCH_ROWS: Final = 100_000


def code_version() -> str:
    """
    Return the package version plus the git commit when the environment provides it (`GIT_SHA`, set at image build).
    """
    try:
        package = version("firms-ua")
    except PackageNotFoundError:
        package = "unknown"
    return f"{package}+{os.environ.get('GIT_SHA', 'nogit')}"


def panel_config(satellites: Sequence[str], boundary_version: str, buffer_km: float, norm_method: str) -> dict[str, Any]:
    """
    Return the configuration that defines the panel's content (everything here enters the snapshot id).
    """
    return {
        "norm_method": norm_method,
        "excess_quantile": norm.EXCESS_QUANTILE,
        "excess_windows": list(panel.EXCESS_WINDOWS),
        "feature_spec_version": panel.FEATURE_SPEC_VERSION,
        "resolution": RESOLUTION,
        "day": "Europe/Kyiv calendar day",
        "satellites": sorted(satellites),
        "horizons": list(HORIZONS),
        "lags": list(panel.LAGS),
        "windows": list(panel.WINDOWS),
        "static_windows": list(panel.STATIC_WINDOWS),
        "neighbourhoods": list(panel.NEIGHBOURHOODS),
        "first_forecast_date": panel.FIRST_FORECAST_DATE.isoformat(),
        "boundary_version": boundary_version,
        "border_buffer_km": buffer_km,
        "grid_margin_km": GRID_MARGIN_KM,
        "gap_threshold": GAP_THRESHOLD,
        "static_rule": "type == 2 or is_persistent_hotspot",
        "detections": "silver is_preferred, every type",
    }


def content_hash(frame: pl.DataFrame, *, key: Sequence[str], exclude: Sequence[str] = ()) -> str:
    """
    Return a sha256 of the rows, independent of row order, column order, file layout and the run that wrote them.

    Rows are sorted by `key`, columns by name (without `exclude`, typically lineage columns such as `run_id`), and
    serialized as CSV: a stable text form, unlike `hash_rows`, which Polars does not promise to keep across versions.
    """
    columns = sorted(c for c in frame.columns if c not in exclude)
    digest = hashlib.sha256()
    for batch in frame.select(columns).sort(key).iter_slices(_HASH_BATCH_ROWS):
        digest.update(batch.write_csv(include_header=False).encode())
    digest.update(",".join(columns).encode())
    return digest.hexdigest()


def snapshot_id(config: dict[str, Any], input_hashes: Mapping[str, str], code: str, last_complete_day: date) -> str:
    """
    Return the snapshot id for this configuration, input content (`{name: content_hash}`) and code version.
    """
    digest = hashlib.sha256()
    digest.update(json.dumps(config, sort_keys=True).encode())
    for name in sorted(input_hashes):
        digest.update(f"{name}={input_hashes[name]}\n".encode())
    digest.update(code.encode())
    return f"{last_complete_day:%Y%m%d}-{digest.hexdigest()[:8]}"


def months(first: date, last: date) -> list[tuple[date, date]]:
    """
    Split `[first, last]` into calendar-month pieces, in order.
    """
    out: list[tuple[date, date]] = []
    start = first
    while start <= last:
        next_month = date(start.year + start.month // 12, start.month % 12 + 1, 1)
        end = min(last, next_month - timedelta(days=1))
        out.append((start, end))
        start = next_month
    return out


def check_month(rows: pl.DataFrame, n_targets: int, first: date, last: date, missing: set[date], last_complete: date) -> list[str]:
    """
    Check one month of panel rows; an empty list means it passed.

    - one row per target cell and forecast date, no duplicates;
    - a null target only where its target day is missing or after the last complete day.
    """
    problems: list[str] = []
    n_days = (last - first).days + 1
    if rows.height != n_targets * n_days:
        problems.append(f"{rows.height} rows, expected {n_targets} cells x {n_days} days")
    if rows.select(*panel.KEYS).is_duplicated().any():
        problems.append("duplicate (h3_r6, forecast_date)")
    for h in HORIZONS:
        target_day = pl.col("forecast_date") + timedelta(days=h - 1)
        allowed = target_day.is_in(list(missing)) | (target_day > last_complete)
        for name in (f"{kind}_h{h}" for kind in panel.TARGET_KINDS):
            bad = rows.filter(pl.col(name).is_null() & ~allowed).height
            if bad:
                problems.append(f"{name}: {bad} unexpected nulls")
            wrong = rows.filter(pl.col(name).is_not_null() & allowed).height
            if wrong:
                problems.append(f"{name}: {wrong} values on missing or incomplete days")
    return problems


def leakage_probe(inputs: panel.PanelInputs, full: pl.DataFrame, day: date) -> list[str]:
    """
    Rebuild forecast date `day` from inputs cut at `day - 1` and compare its features with the full build.

    Any difference means a feature of `day` read data from `day` or later.
    """
    cut = panel.build_panel(inputs.until(day - timedelta(days=1)), day, day).select(*panel.KEYS, *panel.FEATURES)
    expected = full.filter(pl.col("forecast_date") == day).select(*panel.KEYS, *panel.FEATURES)
    if cut.equals(expected):
        return []
    return [f"features of {day} change when days >= {day} are removed"]


def with_partitions(rows: pl.DataFrame, snapshot: str) -> pl.DataFrame:
    """
    Add the partition columns of the `Features` table.
    """
    return rows.with_columns(
        pl.lit(snapshot).alias("snapshot"), pl.col("forecast_date").dt.strftime("%Y-%m").alias("forecast_month")
    ).select(Features.column_names())


def manifest(
    snapshot: str,
    config: dict[str, Any],
    code: str,
    last_complete_day: date,
    first_forecast: date,
    last_forecast: date,
    rows: int,
    n_targets: int,
    missing_days: Sequence[date],
    input_hashes: Mapping[str, str],
) -> dict[str, Any]:
    """
    Return the manifest written next to a snapshot (written last: its presence means the snapshot is complete).
    """
    return {
        "snapshot": snapshot,
        "table": Features.table_name(),
        "table_version": Features.table_version(),
        "schema_sha256": hashlib.sha256(str(Features.polars_schema()).encode()).hexdigest(),
        "config": config,
        "code_version": code,
        "last_complete_day": last_complete_day.isoformat(),
        "first_forecast_date": first_forecast.isoformat(),
        "last_forecast_date": last_forecast.isoformat(),
        "rows": rows,
        "target_cells": n_targets,
        "missing_days": [d.isoformat() for d in sorted(missing_days)],
        "inputs_sha256": dict(sorted(input_hashes.items())),
        "products": f"sp up to {SP_LAST_DAY.isoformat()}, nrt after (silver is_preferred: sp when a satellite has it)",
    }
