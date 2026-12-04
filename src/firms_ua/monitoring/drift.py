"""
Rules that turn the daily forecast evaluation and the pipeline's state into alert findings (plain sentences).
"""

from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Final

import polars as pl

CALIBRATION_DAYS: Final = 7
CALIBRATION_BAND: Final = (0.5, 2.0)  # observed / expected events
MIN_EXPECTED: Final = 5.0  # below this the ratio is noise
CAPTURE_DAYS: Final = 14
MIN_CAPTURE: Final = 0.25  # backtest: about 0.5 for h1
MIN_EVENTS: Final = 20
RETRAIN_AFTER: Final = timedelta(days=90)


@dataclass(frozen=True, slots=True, kw_only=True)
class Finding:
    """
    One alert: a stable key (sent at most once per day) and the sentence for the e-mail.
    """

    key: str
    text: str


def calibration(evals: pl.DataFrame, today: date, *, horizon: int = 1) -> list[Finding]:
    """
    Flag an event whose observed / expected count over the last days leaves the band (forecasts too high or too low).
    """
    first = today - timedelta(days=CALIBRATION_DAYS)
    recent = evals.filter(pl.col("horizon") == horizon, pl.col("target_date").is_between(first, today))
    findings = []
    for row in recent.group_by("event").agg(pl.col("n_events").sum(), pl.col("expected").sum()).sort("event").iter_rows(named=True):
        if row["expected"] < MIN_EXPECTED:
            continue
        ratio = row["n_events"] / row["expected"]
        low, high = CALIBRATION_BAND
        if not low <= ratio <= high:
            findings.append(
                Finding(
                    key=f"calibration-{row['event']}",
                    text=(
                        f"Calibration drift ({row['event']}, h{horizon}, {CALIBRATION_DAYS} days to {today}): "
                        f"{row['n_events']} events observed vs {row['expected']:.1f} expected (ratio {ratio:.2f}, "
                        f"allowed {low}-{high})."
                    ),
                )
            )
    return findings


def ranking(evals: pl.DataFrame, today: date, *, horizon: int = 1) -> list[Finding]:
    """
    Flag an event whose pooled top-5% capture over the last days falls below the floor (the ranking degraded).
    """
    first = today - timedelta(days=CAPTURE_DAYS)
    recent = evals.filter(pl.col("horizon") == horizon, pl.col("target_date").is_between(first, today), pl.col("n_events") > 0)
    findings = []
    pooled = recent.group_by("event").agg(
        pl.col("n_events").sum().alias("events"), (pl.col("capture_top5pct") * pl.col("n_events")).sum().alias("captured")
    )
    for row in pooled.sort("event").iter_rows(named=True):
        if row["events"] < MIN_EVENTS:
            continue
        share = row["captured"] / row["events"]
        if share < MIN_CAPTURE:
            findings.append(
                Finding(
                    key=f"ranking-{row['event']}",
                    text=(
                        f"Ranking drift ({row['event']}, h{horizon}, {CAPTURE_DAYS} days to {today}): the top 5% of cells "
                        f"held {share:.0%} of {row['events']} events (floor {MIN_CAPTURE:.0%}; backtest about 50%)."
                    ),
                )
            )
    return findings


def missing_forecast(issued: set[date], now: datetime, *, deadline_hour: int = 9) -> list[Finding]:
    """
    Flag today's forecast when it is not issued by `deadline_hour` UTC.
    """
    today = now.date()
    if now.hour < deadline_hour or today in issued:
        return []
    last = max(issued).isoformat() if issued else "never"
    return [
        Finding(
            key="missing-forecast",
            text=f"No forecast for {today} by {deadline_hour:02d}:00 UTC (last issued: {last}). Check ingestion, gold and serving runs.",
        )
    ]


def retraining_due(snapshot: str | None, today: date) -> list[Finding]:
    """
    Flag the champions when their training snapshot (id `YYYYMMDD-hash`) is older than the retraining interval.
    """
    if not snapshot:
        return []
    built = datetime.strptime(snapshot.split("-", 1)[0], "%Y%m%d").date()  # noqa: DTZ007  (a calendar date, no time)
    if today - built <= RETRAIN_AFTER:
        return []
    return [
        Finding(
            key="retraining-due",
            text=(
                f"The champion models were trained on snapshot {snapshot} ({(today - built).days} days old). "
                "Retraining is due: see docs/monitoring.md."
            ),
        )
    ]
