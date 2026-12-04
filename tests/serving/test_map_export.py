"""
The map document built from forecast rows.
"""

import json
from datetime import date, timedelta

import polars as pl
import pytest

from firms_ua.serving.map_export import map_payload, to_json

DAY = date(2026, 12, 3)
CELLS = [0x8611AA627FFFFFF, 0x8611AA607FFFFFF]


def rows(*, day: date = DAY, drop: tuple[int, int] | None = None) -> pl.DataFrame:
    """
    Two cells x five horizons; p_any = cell index / 10 + horizon / 100, p_excess = p_any / 10.
    """
    data = [
        {
            "h3_r6": cell,
            "horizon": h,
            "target_date": day + timedelta(days=h - 1),
            "p_any": i / 10 + h / 100 + 0.0000012,
            "p_excess": (i / 10 + h / 100) / 10,
            "model_any": f"firms_bin_h{h}/1",
            "model_excess": f"firms_excess_h{h}/1",
            "snapshot": "snap",
            "forecast_date": day,
        }
        for i, cell in enumerate(CELLS)
        for h in range(1, 6)
        if (i, h) != drop
    ]
    return pl.DataFrame(data, schema_overrides={"h3_r6": pl.UInt64})


def test_payload_is_one_array_per_horizon_in_cell_order() -> None:
    """
    Cells are sorted hex strings and each horizon is one probability array in that order, rounded.
    """
    payload = map_payload(rows())
    assert payload["forecast_date"] == "2026-12-03"
    assert payload["target_dates"] == [(DAY + timedelta(days=h - 1)).isoformat() for h in range(1, 6)]
    assert payload["cells"] == sorted(format(c, "x") for c in CELLS)
    first = sorted(CELLS).index(CELLS[0])
    assert payload["p_any"][0][first] == pytest.approx(0.01)  # rounded to 5 decimals
    assert payload["p_excess"][4][1 - first] == pytest.approx(0.015)
    assert len(payload["models"]) == 10
    assert json.loads(to_json(payload)) == payload


def test_missing_cell_horizon_is_zero() -> None:
    """
    A cell without a row for a horizon gets 0, so every array has one value per cell.
    """
    payload = map_payload(rows(drop=(1, 3)))
    missing = sorted(CELLS).index(CELLS[1])
    assert payload["p_any"][2][missing] == 0.0
    assert len(payload["p_any"][2]) == 2


def test_rows_of_two_days_are_refused() -> None:
    """
    The document holds one forecast date only.
    """
    with pytest.raises(ValueError, match="one forecast date"):
        map_payload(pl.concat([rows(), rows(day=DAY + timedelta(days=1))]))
