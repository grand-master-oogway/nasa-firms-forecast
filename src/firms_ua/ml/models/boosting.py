"""
LightGBM gradient boosting on the panel features (native null handling, no transforms).
"""

from collections.abc import Sequence
from typing import Any, Final

import lightgbm as lgb
import numpy as np
import polars as pl

from firms_ua.ml.data import FEATURES

DEFAULTS: Final[dict[str, Any]] = {
    "objective": "binary",
    "learning_rate": 0.05,
    "num_leaves": 63,
    "min_data_in_leaf": 200,
    "feature_fraction": 0.8,
    "bagging_fraction": 0.8,
    "bagging_freq": 1,
    "lambda_l2": 1.0,
    "n_estimators": 600,
    "verbose": -1,
}


def matrix(rows: pl.DataFrame, features: Sequence[str]) -> np.ndarray:
    """
    Return the features as float32 with NaN for nulls.
    """
    return rows.select(pl.col(f).cast(pl.Float32) for f in features).to_numpy()


class LightGBM:
    """
    LightGBM binary classifier with a fixed number of trees (early stopping would need validation rows in training).
    """

    name = "lightgbm"

    def __init__(self, features: Sequence[str] = FEATURES, seed: int = 0, n_jobs: int = -1, **params: Any) -> None:  # noqa: ANN401
        """
        Merge `params` over `DEFAULTS`.
        """
        self.features = tuple(features)
        self.seed = seed
        self.n_jobs = n_jobs
        self._params = {**DEFAULTS, **params}
        self._booster: lgb.Booster | None = None

    def fit(self, rows: pl.DataFrame, target: str) -> None:
        """
        Train on the rows (deterministic for a seed).
        """
        params = {k: v for k, v in self._params.items() if k != "n_estimators"}
        params |= {"seed": self.seed, "deterministic": True, "num_threads": self.n_jobs if self.n_jobs > 0 else 0}
        data = lgb.Dataset(matrix(rows, self.features), label=rows[target].cast(pl.Int8).to_numpy(), feature_name=list(self.features))
        self._booster = lgb.train(params, data, num_boost_round=int(self._params["n_estimators"]))

    def predict(self, rows: pl.DataFrame) -> np.ndarray:
        """
        Return the raw probability under the (subsampled) training distribution.

        Raises:
            RuntimeError: Before `fit`.
        """
        if self._booster is None:
            msg = "LightGBM.predict before fit"
            raise RuntimeError(msg)
        return np.asarray(self._booster.predict(matrix(rows, self.features)), dtype=np.float64)

    def params(self) -> dict[str, Any]:
        """
        Return the hyperparameters.
        """
        return {**self._params, "seed": self.seed, "n_features": len(self.features)}

    @property
    def booster(self) -> lgb.Booster:
        """
        Return the trained booster (for importance, SHAP and model logging).
        """
        if self._booster is None:
            msg = "LightGBM.booster before fit"
            raise RuntimeError(msg)
        return self._booster
