"""
The model interface: fit on panel rows with one target, return scores for panel rows.

Rows are Polars frames with the panel keys, features and (for `fit`) the target column. Scores are in [0, 1] and rank
cells; they become probabilities only after calibration (`ml/calibrate.py`), because training drops most negatives.
"""

from typing import Any, Protocol

import numpy as np
import polars as pl


class Model(Protocol):
    """
    A forecast model.
    """

    name: str

    def fit(self, rows: pl.DataFrame, target: str) -> None:
        """
        Fit on `rows` (keys, features, `target`; no null targets).
        """
        ...

    def predict(self, rows: pl.DataFrame) -> np.ndarray:
        """
        Return one score in [0, 1] per row.
        """
        ...

    def params(self) -> dict[str, Any]:
        """
        Return the hyperparameters to log.
        """
        ...
