"""
Baselines on hand-made rows; learned models fit, score in [0, 1] and are deterministic for a seed.
"""

from datetime import date, timedelta

import numpy as np
import polars as pl
import pytest

from firms_ua.ml.data import FEATURES
from firms_ua.ml.models import LADDER, build


def rows(n: int = 2000, seed: int = 0) -> pl.DataFrame:
    """
    Random panel-like rows: the target follows `y_bin_lag1` and `active_days28`.
    """
    rng = np.random.default_rng(seed)
    lag = (rng.random(n) < 0.2).astype(np.float32)
    active = rng.integers(0, 29, n).astype(np.float32)
    logit = -4 + 3 * lag + 0.1 * active
    y = rng.random(n) < 1 / (1 + np.exp(-logit))
    frame = {f: rng.random(n).astype(np.float32) for f in FEATURES}
    frame |= {"y_bin_lag1": lag, "active_days28": active, "excess_days28": (active > 20).astype(np.float32)}
    keys = {
        "h3_r6": rng.integers(1, 20, n).astype(np.uint64),
        "forecast_date": [date(2024, 1, 1) + timedelta(days=int(d)) for d in rng.integers(0, 365, n)],
    }
    return pl.DataFrame({**keys, **frame, "y_bin_h1": y, "y_excess_h3": y})


def test_persistence_and_cell_rate() -> None:
    """
    Persistence reads D-1 (or excess days), cell rate divides 28-day counts by 28; null history counts as 0.
    """
    frame = pl.DataFrame({"y_bin_lag1": [1.0, 0.0, None], "active_days28": [14.0, 0.0, None], "excess_days28": [0.0, 2.0, None]})
    persistence = build("persistence")
    persistence.fit(frame, "y_bin_h1")
    assert persistence.predict(frame).tolist() == [1.0, 0.0, 0.0]
    persistence.fit(frame, "y_excess_h1")
    assert persistence.predict(frame).tolist() == [0.0, 1.0, 0.0]
    rate = build("cell_rate")
    rate.fit(frame, "y_bin_h1")
    assert rate.predict(frame).tolist() == [0.5, 0.0, 0.0]


def test_seasonal_rate_uses_the_target_week() -> None:
    """
    Horizon 3 of a forecast on 30 Dec targets 1 Jan (week 1): its training rows say always active in week 1.
    """
    train = pl.DataFrame(
        {
            "h3_r6": [1, 1, 1, 1],
            "forecast_date": [date(2023, 12, 30), date(2023, 12, 31), date(2023, 6, 1), date(2023, 6, 2)],
            "y_excess_h3": [True, True, False, False],
        },
        schema_overrides={"h3_r6": pl.UInt64},
    )
    model = build("seasonal_rate", prior_rows=0.0)
    model.fit(train, "y_excess_h3")
    test = pl.DataFrame(
        {"h3_r6": [1, 1, 2], "forecast_date": [date(2024, 12, 30), date(2024, 6, 1), date(2024, 6, 1)]},
        schema_overrides={"h3_r6": pl.UInt64},
    )
    assert model.predict(test).tolist() == [1.0, 0.0, 0.5]


@pytest.mark.parametrize("name", ["logistic", "lightgbm"])
def test_learned_models_rank_better_than_chance_and_repeat(name: str) -> None:
    """
    Scores are in [0, 1], identical for the same seed, and higher for events.
    """
    train, test = rows(seed=1), rows(seed=2)
    params = {"n_estimators": 50, "n_jobs": 1} if name == "lightgbm" else {}
    a, b = build(name, **params), build(name, **params)
    a.fit(train, "y_bin_h1")
    b.fit(train, "y_bin_h1")
    p = a.predict(test)
    assert ((p >= 0) & (p <= 1)).all()
    assert np.array_equal(p, b.predict(test))
    y = test["y_bin_h1"].to_numpy()
    assert p[y].mean() > p[~y].mean()


def test_ladder_order() -> None:
    """
    The ladder runs from the simplest model to the most complex.
    """
    assert LADDER == ("persistence", "cell_rate", "seasonal_rate", "logistic", "lightgbm")
