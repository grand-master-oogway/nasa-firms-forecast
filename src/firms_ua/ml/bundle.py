"""
What gets registered and served: a fitted model, its calibrator and the features it reads, for one target column.
"""

from dataclasses import dataclass

import numpy as np
import polars as pl

from firms_ua.datacatalog.gold import HORIZONS
from firms_ua.ml.calibrate import Calibrator
from firms_ua.ml.data import Target
from firms_ua.ml.models.base import Model

CHAMPION = "champion"
_SHORT = {Target.BIN: "bin", Target.EXCESS: "excess"}


@dataclass(frozen=True, slots=True, kw_only=True)
class ForecastModel:
    """
    A model ready to serve: `predict` returns calibrated probabilities for `target` (e.g. `y_bin_h1`).
    """

    target: str
    model: Model
    calibrator: Calibrator
    features: tuple[str, ...]
    snapshot: str

    def predict(self, rows: pl.DataFrame) -> np.ndarray:
        """
        Return one calibrated probability per row.

        Raises:
            KeyError: If `rows` lacks a feature the model was trained on.
        """
        if missing := [f for f in self.features if f not in rows.columns]:
            msg = f"rows lack the features {missing[:5]}"
            raise KeyError(msg)
        return self.calibrator.apply(self.model.predict(rows))


def registered_name(target: Target, horizon: int) -> str:
    """
    Return the model registry name of a target and horizon, e.g. `firms_bin_h1`.
    """
    return f"firms_{_SHORT[target]}_h{horizon}"


def served_names() -> dict[str, str]:
    """
    Return target column -> registry name for every target and horizon the forecast serves.
    """
    return {f"{target.value}_h{h}": registered_name(target, h) for target in Target for h in HORIZONS}
