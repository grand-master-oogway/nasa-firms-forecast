"""
Logistic regression on the panel features: log1p of counts, standardised; nulls become 0 plus a missing indicator.
"""

from collections.abc import Sequence
from typing import Any, Final

import numpy as np
import polars as pl
from sklearn.linear_model import LogisticRegression
from sklearn.preprocessing import StandardScaler

from firms_ua.ml.data import FEATURES

# Features that are not counts: no log transform.
_NOT_COUNTS: Final = frozenset({"day_of_week", "doy_sin", "doy_cos", "excess_ratio_sum7", "excess_ratio_sum28"})


def design(rows: pl.DataFrame, features: Sequence[str], with_missing: Sequence[str]) -> np.ndarray:
    """
    Return the design matrix: transformed features, then one 0/1 column per feature in `with_missing`.
    """
    values = [
        (
            pl.col(f).fill_null(0).cast(pl.Float64)
            if f in _NOT_COUNTS
            else pl.col(f).fill_null(0).cast(pl.Float64).clip(lower_bound=0).log1p()
        ).alias(f)
        for f in features
    ]
    missing = [pl.col(f).is_null().cast(pl.Float64).alias(f"{f}__missing") for f in with_missing]
    return rows.select(*values, *missing).to_numpy()


class Logistic:
    """
    L2-penalised logistic regression (scikit-learn, lbfgs).
    """

    name = "logistic"

    def __init__(self, c: float = 1.0, max_iter: int = 500, features: Sequence[str] = FEATURES) -> None:
        """
        Keep the penalty strength, iterations and features.
        """
        self.c = c
        self.max_iter = max_iter
        self.features = tuple(features)
        self._missing: tuple[str, ...] = ()
        self._scaler = StandardScaler()
        self._model = LogisticRegression(C=c, max_iter=max_iter)

    def fit(self, rows: pl.DataFrame, target: str) -> None:
        """
        Fit the scaler and the regression; missing indicators for features with nulls in training.
        """
        self._missing = tuple(f for f in self.features if rows[f].null_count() > 0)
        x = self._scaler.fit_transform(design(rows, self.features, self._missing))
        self._model.fit(x, rows[target].cast(pl.Int8).to_numpy())

    def predict(self, rows: pl.DataFrame) -> np.ndarray:
        """
        Return P(target) under the fitted (subsampled) training distribution.
        """
        return self._model.predict_proba(self._scaler.transform(design(rows, self.features, self._missing)))[:, 1]

    def params(self) -> dict[str, Any]:
        """
        Return the hyperparameters.
        """
        return {"C": self.c, "max_iter": self.max_iter, "penalty": "l2", "n_features": len(self.features)}

    def coefficients(self) -> dict[str, float]:
        """
        Return the coefficient of each design column (standardised scale).
        """
        names = [*self.features, *(f"{f}__missing" for f in self._missing)]
        return dict(zip(names, self._model.coef_[0].tolist(), strict=True))
