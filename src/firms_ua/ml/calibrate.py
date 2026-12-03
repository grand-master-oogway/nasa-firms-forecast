"""
Calibration: turn model scores into probabilities on the full (unsampled) distribution.

Training keeps every positive and 5% of negatives, so raw scores are far too high. A calibrator fitted on full rows
maps them back: isotonic regression when there are enough positives, Platt scaling (a logistic fit on the log-odds of
the score) below `MIN_ISOTONIC_POSITIVES`, where isotonic steps would follow noise.

For fold metrics the calibrator is cross-fitted by month inside the validation window (each month calibrated on the
others), so the Brier score of a fold never uses a calibrator that saw the same rows.
"""

from dataclasses import dataclass, field
from enum import StrEnum
from typing import Final

import numpy as np
from sklearn.isotonic import IsotonicRegression
from sklearn.linear_model import LogisticRegression

MIN_ISOTONIC_POSITIVES: Final = 1000
_EPS: Final = 1e-6


class Method(StrEnum):
    """
    Calibration method.
    """

    ISOTONIC = "isotonic"
    PLATT = "platt"
    CONSTANT = "constant"


def _logit(p: np.ndarray) -> np.ndarray:
    q = np.clip(p, _EPS, 1 - _EPS)
    return np.log(q / (1 - q)).reshape(-1, 1)


@dataclass(slots=True)
class Calibrator:
    """
    A fitted score -> probability map.
    """

    method: Method
    isotonic: IsotonicRegression | None = field(default=None)
    platt: LogisticRegression | None = field(default=None)
    constant: float | None = field(default=None)

    def apply(self, scores: np.ndarray) -> np.ndarray:
        """
        Return calibrated probabilities.
        """
        if self.isotonic is not None:
            return np.clip(self.isotonic.predict(scores), 0.0, 1.0)
        if self.platt is not None:
            return self.platt.predict_proba(_logit(scores))[:, 1]
        if self.constant is not None:
            return np.full(scores.shape, self.constant, dtype=np.float64)
        msg = "calibrator is not fitted"
        raise RuntimeError(msg)


def fit_calibrator(scores: np.ndarray, y: np.ndarray, method: Method | None = None) -> Calibrator:
    """
    Fit a calibrator on full rows; the method defaults to isotonic with enough positives, Platt otherwise.

    Rows of one class only (no events at all) give a constant calibrator at their observed rate.
    """
    if np.unique(y).size < 2:  # noqa: PLR2004
        return Calibrator(method=Method.CONSTANT, constant=float(y.mean()) if y.size else 0.0)
    chosen = method or (Method.ISOTONIC if int(y.sum()) >= MIN_ISOTONIC_POSITIVES else Method.PLATT)
    if chosen is Method.ISOTONIC:
        iso = IsotonicRegression(y_min=0.0, y_max=1.0, out_of_bounds="clip")
        iso.fit(scores, y)
        return Calibrator(method=chosen, isotonic=iso)
    platt = LogisticRegression(C=1e6)
    platt.fit(_logit(scores), y.astype(int))
    return Calibrator(method=chosen, platt=platt)


def cross_fit(scores: np.ndarray, y: np.ndarray, groups: np.ndarray) -> np.ndarray:
    """
    Return out-of-group calibrated probabilities: each group (month) is calibrated on all the other groups.

    With a single group there is nothing to hold out; it is calibrated on itself (an optimistic Brier score).
    """
    out = np.empty_like(scores, dtype=np.float64)
    labels = np.unique(groups)
    if labels.size < 2:  # noqa: PLR2004
        return fit_calibrator(scores, y).apply(scores)
    for label in labels:
        held = groups == label
        out[held] = fit_calibrator(scores[~held], y[~held]).apply(scores[held])
    return out
