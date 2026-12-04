"""
Drift and health rules.
"""

from datetime import UTC, date, datetime, timedelta

import polars as pl

from firms_ua.monitoring import drift

TODAY = date(2026, 12, 20)


def evals(n_events: int, expected: float, capture: float, days: int = 7) -> pl.DataFrame:
    """
    One h1 'any' row per day for the last `days` days.
    """
    return pl.DataFrame(
        {
            "target_date": [TODAY - timedelta(days=i) for i in range(days)],
            "horizon": [1] * days,
            "event": ["any"] * days,
            "n_events": [n_events] * days,
            "expected": [expected] * days,
            "capture_top5pct": [capture] * days,
        }
    )


def test_calibration_flags_only_outside_the_band() -> None:
    """
    3x more events than expected is flagged, 1.5x is not, and a tiny expected count is ignored.
    """
    assert [f.key for f in drift.calibration(evals(6, 2.0, 0.5), TODAY)] == ["calibration-any"]
    assert drift.calibration(evals(3, 2.0, 0.5), TODAY) == []
    assert drift.calibration(evals(3, 0.5, 0.5, days=7), TODAY) == []  # 3.5 expected in total: noise


def test_ranking_flags_low_pooled_capture() -> None:
    """
    10% capture over 14 days of 5 events is flagged; 40% is not; too few events are ignored.
    """
    assert [f.key for f in drift.ranking(evals(5, 5.0, 0.1, days=14), TODAY)] == ["ranking-any"]
    assert drift.ranking(evals(5, 5.0, 0.4, days=14), TODAY) == []
    assert drift.ranking(evals(1, 1.0, 0.0, days=14), TODAY) == []


def test_missing_forecast_after_the_deadline_only() -> None:
    """
    Before 09:00 UTC or with today's forecast issued nothing is flagged.
    """
    issued = {TODAY - timedelta(days=1)}
    assert drift.missing_forecast(issued, datetime(2026, 12, 20, 8, 59, tzinfo=UTC)) == []
    assert drift.missing_forecast(issued | {TODAY}, datetime(2026, 12, 20, 10, tzinfo=UTC)) == []
    (finding,) = drift.missing_forecast(issued, datetime(2026, 12, 20, 10, tzinfo=UTC))
    assert "2026-12-19" in finding.text


def test_retraining_due_after_90_days() -> None:
    """
    The snapshot id's date sets the age.
    """
    assert drift.retraining_due("20261202-a9606692", date(2027, 3, 1)) == []
    assert [f.key for f in drift.retraining_due("20261202-a9606692", date(2027, 3, 3))] == ["retraining-due"]
    assert drift.retraining_due(None, TODAY) == []
