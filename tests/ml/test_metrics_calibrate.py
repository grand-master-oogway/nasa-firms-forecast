"""
Metrics against hand-computed values, and calibration that never sees the month it calibrates.
"""

import numpy as np
import pytest

from firms_ua.ml import calibrate, metrics


def test_precision_at_top_per_day() -> None:
    """
    Two days of 100 rows: the top 1% is one row each; it is an event on day 1 only.
    """
    days = np.repeat(np.array([1, 2]), 100)
    p = np.tile(np.linspace(0, 1, 100), 2)
    y = np.zeros(200, dtype=np.int8)
    y[99] = 1  # day 1's highest score
    y[150] = 1  # day 2, not at the top
    assert metrics.precision_at_top(days, y, p) == pytest.approx(0.5)


def test_evaluate_perfect_and_constant_forecasts() -> None:
    """
    A perfect ranking has PR-AUC 1 and Brier 0; a constant 0.25 at a 25% base rate has Brier 0.1875.
    """
    y = np.array([0, 0, 0, 1], dtype=np.int8)
    perfect = metrics.evaluate(np.zeros(4), y, np.array([0.0, 0.0, 0.0, 1.0]))
    assert perfect["pr_auc"] == pytest.approx(1.0)
    assert perfect["brier"] == pytest.approx(0.0, abs=1e-9)
    constant = metrics.evaluate(np.zeros(4), y, np.full(4, 0.25))
    assert constant["brier"] == pytest.approx(0.1875)
    assert constant["base_rate"] == 0.25


def test_reliability_bins_are_quantiles() -> None:
    """
    Ten quantile bins of 100 rows; the lowest bin observes no events, the highest only events.
    """
    p = np.linspace(0, 1, 1000)
    table = metrics.reliability((p > 0.5).astype(np.int8), p, bins=10)
    assert table["n"].to_list() == [100] * 10
    assert table["observed"].to_list()[0] == 0.0
    assert table["observed"].to_list()[-1] == 1.0


def test_calibration_method_follows_the_number_of_positives() -> None:
    """
    Platt below 1000 positives, isotonic above.
    """
    rng = np.random.default_rng(0)
    scores = rng.random(5000)
    few = (rng.random(5000) < 0.01).astype(np.int8)
    many = (rng.random(5000) < scores).astype(np.int8)
    assert calibrate.fit_calibrator(scores, few).method is calibrate.Method.PLATT
    assert calibrate.fit_calibrator(scores, many).method is calibrate.Method.ISOTONIC


def test_cross_fit_never_calibrates_a_month_on_itself() -> None:
    """
    Months A and B have events at high scores, month C at low scores: C, calibrated on A and B, gets it backwards.
    """
    scores = np.tile(np.linspace(0.1, 0.9, 50), 3)
    high = (np.linspace(0.1, 0.9, 50) > 0.5).astype(np.int8)
    y = np.concatenate([high, high, 1 - high])
    groups = np.repeat(np.array(["A", "B", "C"]), 50)
    out = calibrate.cross_fit(scores, y, groups)
    c = out[100:]
    assert c[high == 1].mean() > c[high == 0].mean()


def test_one_class_gives_a_constant() -> None:
    """
    A window without events calibrates to its observed rate, 0.
    """
    cal = calibrate.fit_calibrator(np.array([0.1, 0.5]), np.array([0, 0]))
    assert cal.method is calibrate.Method.CONSTANT
    assert cal.apply(np.array([0.9])).tolist() == [0.0]


def test_ranking_metrics_use_raw_scores() -> None:
    """
    Per-month calibration maps month A's scores below month B's: on the pooled rows only the raw scores keep the ranking.
    """
    scores = np.tile([0.0, 1.0], 100)
    y = np.tile([0, 1], 100).astype(np.int8)
    p = np.where(np.arange(200) < 100, scores * 0.1, 0.5 + scores * 0.1)  # month B's 0 above month A's 1
    days = np.zeros(200)
    assert metrics.evaluate(days, y, p)["roc_auc"] < 1.0
    ranked = metrics.evaluate(days, y, p, scores=scores)
    assert ranked["roc_auc"] == pytest.approx(1.0)
    assert ranked["brier"] == pytest.approx(metrics.evaluate(days, y, p)["brier"])


def test_capture_lift_and_brier_skill() -> None:
    """
    One day of 100 rows with 4 events, 2 of them in the top 5%: capture 50%; lift and skill against the base rate.
    """
    days = np.zeros(100)
    p = np.linspace(1, 0, 100)
    y = np.zeros(100, dtype=np.int8)
    y[[0, 3, 50, 90]] = 1
    values = metrics.evaluate(days, y, np.full(100, 0.04), scores=p)
    assert values["capture_top5pct"] == pytest.approx(0.5)
    assert values["capture_top1pct"] == pytest.approx(0.25)
    assert values["pr_auc_lift"] == pytest.approx(values["pr_auc"] / 0.04)
    assert values["brier_skill"] == pytest.approx(0.0)  # forecasting the base rate is the reference
