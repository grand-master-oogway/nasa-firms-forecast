"""
The only module that talks to MLflow. Training code calls these functions; models and features never import MLflow.

The tracking server comes from `MLFLOW_TRACKING_URI` (never hard-coded); without it, a local SQLite file `mlflow.db`.
Every run names its data (`data.snapshot_id`), its code (`git.sha`, `git.dirty`) and its specification (params).
"""

import json
import os
import platform
import subprocess
import tempfile
from collections.abc import Generator, Mapping
from contextlib import contextmanager
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import Any, Final

import mlflow
import mlflow.pyfunc
import polars as pl
from mlflow.exceptions import MlflowException
from mlflow.tracking import MlflowClient

from firms_ua.ml.bundle import CHAMPION, ForecastModel

EXPERIMENT: Final = "firms-ua/daily-r6"
LOCAL_URI: Final = "sqlite:///mlflow.db"
_LIBRARIES: Final = ("polars", "numpy", "scikit-learn", "lightgbm", "mlflow", "firms-ua")


def configure(experiment: str = EXPERIMENT) -> str:
    """
    Point MLflow at `MLFLOW_TRACKING_URI` (or the local SQLite file) and the experiment; return the URI.
    """
    uri = os.environ.get("MLFLOW_TRACKING_URI", LOCAL_URI)
    mlflow.set_tracking_uri(uri)
    mlflow.set_experiment(experiment)
    return uri


def git_state() -> dict[str, str]:
    """
    Return `git.sha` and `git.dirty` from `GIT_SHA` (set on the VMs) or the working copy.
    """
    if sha := os.environ.get("GIT_SHA"):
        return {"git.sha": sha, "git.dirty": "unknown"}
    try:
        sha = subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True, check=True).stdout.strip()  # noqa: S607
        dirty = subprocess.run(["git", "status", "--porcelain", "--untracked-files=no"], capture_output=True, text=True, check=True).stdout  # noqa: S607
    except OSError, subprocess.CalledProcessError:
        return {"git.sha": "unknown", "git.dirty": "unknown"}
    return {"git.sha": sha, "git.dirty": str(bool(dirty.strip())).lower()}


def environment() -> dict[str, str]:
    """
    Return the Python and key library versions.
    """
    out = {"env.python": platform.python_version()}
    for lib in _LIBRARIES:
        try:
            out[f"env.{lib}"] = version(lib)
        except PackageNotFoundError:
            out[f"env.{lib}"] = "missing"
    return out


@contextmanager
def run(name: str, tags: Mapping[str, str], params: Mapping[str, Any], *, nested: bool = False) -> Generator[str]:
    """
    Start a run with the standard tags (git, environment) plus `tags`, log `params`, and yield its id.
    """
    with mlflow.start_run(run_name=name, nested=nested) as active:
        mlflow.set_tags({**git_state(), **environment(), **tags})
        mlflow.log_params({k: _param(v) for k, v in params.items()})
        yield active.info.run_id


def _param(value: object) -> str:
    text = value if isinstance(value, str) else json.dumps(value, default=str)
    return text[:6000]


def log_metrics(values: Mapping[str, float], prefix: str = "") -> None:
    """
    Log metrics (NaN values are skipped: MLflow cannot store them).
    """
    mlflow.log_metrics({f"{prefix}{k}": v for k, v in values.items() if v == v})  # noqa: PLR0124  (NaN check)


def log_table(frame: pl.DataFrame, name: str) -> None:
    """
    Log a small table as a CSV artifact (metrics, reliability bins, importances; never data rows).
    """
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / name
        frame.write_csv(path)
        mlflow.log_artifact(str(path))


def log_dict(values: Mapping[str, Any], name: str) -> None:
    """
    Log a JSON artifact.
    """
    mlflow.log_dict(dict(values), name)


def log_figure(figure: Any, name: str) -> None:  # noqa: ANN401  (a matplotlib Figure; matplotlib stays optional here)
    """
    Log a matplotlib figure.
    """
    mlflow.log_figure(figure, name)


class _Served(mlflow.pyfunc.PythonModel):
    """
    MLflow's wrapper around a `ForecastModel`; the pipeline unwraps it and calls the model with Polars rows.
    """

    def __init__(self, bundle: ForecastModel) -> None:
        self.bundle = bundle

    # No type hint on `model_input`: MLflow would read one as an input schema and convert the input to match it.
    def predict(self, context, model_input, params=None):  # noqa: ANN001, ANN201, ARG002  (MLflow's interface)
        """
        Return calibrated probabilities for a pandas or Polars frame.
        """
        rows = model_input if isinstance(model_input, pl.DataFrame) else pl.from_pandas(model_input)
        return self.bundle.predict(rows)


def register(bundle: ForecastModel, name: str, *, champion: bool = False) -> str:
    """
    Log `bundle` in the active run, register it as a new version of `name` and return the version.

    With `champion`, the version also takes the `champion` alias that the daily forecast loads.
    """
    info = mlflow.pyfunc.log_model(name="model", python_model=_Served(bundle), registered_model_name=name)
    version = str(info.registered_model_version)
    if champion:
        MlflowClient().set_registered_model_alias(name, CHAMPION, version)
    return version


class ChampionMissingError(LookupError):
    """
    A registered model has no `champion` version.
    """


def connect() -> str:
    """
    Point MLflow at `MLFLOW_TRACKING_URI` (or the local SQLite file) without choosing an experiment; return the URI.
    """
    uri = os.environ.get("MLFLOW_TRACKING_URI", LOCAL_URI)
    mlflow.set_tracking_uri(uri)
    return uri


def load_champions(names: Mapping[str, str]) -> dict[str, tuple[ForecastModel, str]]:
    """
    Load the champion of every registry name in `names` (target -> name); return target -> (model, "name/version").

    Raises:
        ChampionMissingError: Listing the names without a champion.
    """
    client = MlflowClient()
    versions: dict[str, str] = {}
    missing = []
    for name in sorted(set(names.values())):
        try:
            versions[name] = str(client.get_model_version_by_alias(name, CHAMPION).version)
        except MlflowException:
            missing.append(name)
    if missing:
        msg = f"no '{CHAMPION}' version of {missing}: register and promote the models first (Stage 3)"
        raise ChampionMissingError(msg)
    out = {}
    for target, name in names.items():
        served = mlflow.pyfunc.load_model(f"models:/{name}/{versions[name]}").unwrap_python_model()
        out[target] = (served.bundle, f"{name}/{versions[name]}")
    return out
