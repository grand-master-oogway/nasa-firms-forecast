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
import polars as pl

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


def log_python_model(model: Any, name: str, input_example: Any = None) -> str:  # noqa: ANN401  (a picklable model bundle)
    """
    Log a pickled model bundle under `name`; return the model URI.
    """
    info = mlflow.sklearn.log_model(model, name=name, input_example=input_example, serialization_format="cloudpickle")
    return info.model_uri
