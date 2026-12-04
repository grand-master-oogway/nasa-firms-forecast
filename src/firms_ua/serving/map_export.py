"""
The forecast of one day as a compact JSON document for the web map (`web/map/`).

One array per horizon instead of one object per row: 17k cells x 5 horizons x 2 targets stay under 2 MB (about 0.5 MB
gzipped), and the page needs no Parquet reader.
"""

import json
from datetime import date
from typing import Final, TypedDict

import polars as pl

DECIMALS: Final = 5  # probabilities below 0.001% are 0 on the map anyway
MAP_FORMAT: Final = 1


class MapPayload(TypedDict):
    """
    The JSON document; `p_any[h - 1][i]` is the probability for `cells[i]` on `target_dates[h - 1]`.
    """

    format: int
    forecast_date: str
    target_dates: list[str]
    snapshot: str
    models: list[str]
    cells: list[str]
    p_any: list[list[float]]
    p_excess: list[list[float]]


def map_payload(rows: pl.DataFrame) -> MapPayload:
    """
    Turn one forecast date of `serving.forecast` rows into the map document (cells as H3 hex strings, sorted).
    """
    days = rows["forecast_date"].unique()
    if days.len() != 1:
        msg = f"expected the rows of one forecast date, got {days.len()}"
        raise ValueError(msg)
    forecast_date: date = days.item()
    horizons = sorted(rows["horizon"].unique().to_list())
    cells = rows["h3_r6"].unique().sort()
    p_any: list[list[float]] = []
    p_excess: list[list[float]] = []
    target_dates: list[str] = []
    for horizon in horizons:
        part = pl.DataFrame({"h3_r6": cells}).join(rows.filter(pl.col("horizon") == horizon), on="h3_r6", how="left")
        target_dates.append(str(part["target_date"].drop_nulls().first()))
        p_any.append(part["p_any"].fill_null(0.0).round(DECIMALS).to_list())
        p_excess.append(part["p_excess"].fill_null(0.0).round(DECIMALS).to_list())
    models = sorted({*rows["model_any"].unique().to_list(), *rows["model_excess"].unique().to_list()})
    return MapPayload(
        format=MAP_FORMAT,
        forecast_date=forecast_date.isoformat(),
        target_dates=target_dates,
        snapshot=str(rows["snapshot"].first()),
        models=models,
        cells=[format(cell, "x") for cell in cells.to_list()],
        p_any=p_any,
        p_excess=p_excess,
    )


def to_json(payload: MapPayload) -> bytes:
    """
    Serialise the document without whitespace.
    """
    return json.dumps(payload, separators=(",", ":")).encode()
