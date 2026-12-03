"""
Forecast models behind one interface (`base.Model`): baselines, logistic regression and LightGBM.
"""

from firms_ua.ml.models.base import Model
from firms_ua.ml.models.baselines import CellRate, Persistence, SeasonalRate
from firms_ua.ml.models.boosting import LightGBM
from firms_ua.ml.models.linear import Logistic

__all__ = ["CellRate", "LightGBM", "Logistic", "Model", "Persistence", "SeasonalRate", "build"]

_REGISTRY: dict[str, type[Model]] = {
    "persistence": Persistence,
    "cell_rate": CellRate,
    "seasonal_rate": SeasonalRate,
    "logistic": Logistic,
    "lightgbm": LightGBM,
}
LADDER: tuple[str, ...] = tuple(_REGISTRY)


def build(name: str, **params: object) -> Model:
    """
    Return a new model by its ladder name (`persistence` .. `lightgbm`) with optional hyperparameters.
    """
    return _REGISTRY[name](**params)
