"""
A registered champion loads back from MLflow and forecasts exactly what was registered.
"""

from datetime import date
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from firms_ua.ml import tracking
from firms_ua.ml.bundle import ForecastModel, registered_name, served_names
from firms_ua.ml.calibrate import fit_calibrator
from firms_ua.ml.data import Target
from firms_ua.ml.models import build


def test_registered_names() -> None:
    """
    Ten served targets, one registry name each.
    """
    names = served_names()
    assert len(names) == 10
    assert names["y_excess_h3"] == registered_name(Target.EXCESS, 3) == "firms_excess_h3"


def test_register_and_load_the_champion(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Register a calibrated persistence model as champion; loading it gives the same probabilities.
    """
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("MLFLOW_TRACKING_URI", f"sqlite:///{(tmp_path / 'mlflow.db').as_posix()}")
    rows = pl.DataFrame(
        {"y_bin_lag1": [1.0, 0.0, 0.0, 1.0], "forecast_date": [date(2026, 1, 1)] * 4, "y_bin_h1": [True, False, True, True]}
    )
    model = build("persistence")
    model.fit(rows, "y_bin_h1")
    bundle = ForecastModel(
        target="y_bin_h1",
        model=model,
        calibrator=fit_calibrator(model.predict(rows), rows["y_bin_h1"].cast(pl.Int8).to_numpy()),
        features=("y_bin_lag1",),
        snapshot="snap-test",
    )
    tracking.configure("test")
    with tracking.run("register", {}, {}):
        version = tracking.register(bundle, "firms_bin_h1", champion=True)
    loaded = tracking.load_champions({"y_bin_h1": "firms_bin_h1"})
    served, ref = loaded["y_bin_h1"]
    assert ref == f"firms_bin_h1/{version}"
    assert served.snapshot == "snap-test"
    assert np.array_equal(served.predict(rows), bundle.predict(rows))
    with pytest.raises(tracking.ChampionMissingError, match="firms_bin_h2"):
        tracking.load_champions({"y_bin_h2": "firms_bin_h2"})
