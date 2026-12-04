"""
Monitoring: score each target day's forecasts once its gold data exists, and e-mail failures and drift.

- `serving_forecast_eval[T]`: builds the panel of forecast date T (its `y_*_h1` targets are what happened on T, defined
  as in training) and scores every forecast issued for T (dates T-4..T) into `serving.forecast_eval`. Runs when gold T
  is built and again when it is rebuilt (late satellite data), for the last few days only.
- `run_failure_alert`: one e-mail per failed run.
- `health_alert`: every 30 minutes, e-mails new findings (forecast not issued by 09:00 UTC, calibration or ranking
  drift, retraining due), each at most once per day.

Without `FIRMS_ALERT_SMTP_SECRET` the sensors only log what they would have sent.
"""

import json
import logging
from datetime import UTC, date, datetime, timedelta
from typing import Final

import dagster as dg
import polars as pl

from firms_ua.common.settings import Settings
from firms_ua.datacatalog.serving import Forecast, ForecastEval
from firms_ua.gold import panel
from firms_ua.monitoring import alerts, drift
from firms_ua.monitoring.evaluate import score_target_day
from firms_ua.orchestration.gold_assets import Stores, gold_cell_day, gold_norm, gold_satellite_day_coverage
from firms_ua.orchestration.resources import FirmsPipeline
from firms_ua.orchestration.serving_assets import FIRST_FORECAST, observed_on, panel_inputs

LOG = logging.getLogger(__name__)
_GROUP: Final = "monitoring"
EVAL_LOOKBACK: Final = timedelta(days=3)
HEALTH_INTERVAL_S: Final = 1800
DAGSTER_UI: Final = "http://localhost:3000"  # through `gcloud compute start-iap-tunnel ... 3000`

eval_partitions: Final = dg.DailyPartitionsDefinition(start_date=FIRST_FORECAST.isoformat(), timezone="UTC")

# Score a recent day when its gold exists, and again when gold is rebuilt; a failed day is not retried on its own.
SCORE_RECENT: Final = (
    dg.AutomationCondition.in_latest_time_window(lookback_delta=EVAL_LOOKBACK)
    & ((dg.AutomationCondition.missing() & ~dg.AutomationCondition.execution_failed()) | dg.AutomationCondition.any_deps_updated())
    & ~dg.AutomationCondition.any_deps_missing()
    & ~dg.AutomationCondition.any_deps_in_progress()
    & ~dg.AutomationCondition.in_progress()
).with_label("score recent days")


@dg.asset(
    partitions_def=eval_partitions,
    deps=[gold_cell_day, gold_satellite_day_coverage, gold_norm],
    automation_condition=SCORE_RECENT,
    group_name=_GROUP,
    kinds={"python", "parquet"},
    description="How the forecasts issued for target day T scored against VIIRS detections on T (Brier, PR-AUC, top-5% capture).",
)
def serving_forecast_eval(context: dg.AssetExecutionContext, pipeline: FirmsPipeline) -> dg.MaterializeResult:
    """
    Replace the evaluation partition of target day T.
    """
    target = date.fromisoformat(context.partition_key)
    stores = Stores(pipeline)
    serving = pipeline.storage(stores.settings, "serving", impersonate=stores.settings.serving_service_account)
    forecasts = Forecast.scan_dataset(serving).filter(pl.col("target_date") == target).collect()
    if forecasts.is_empty():
        return dg.MaterializeResult(metadata={"target_date": target.isoformat(), "rows": 0, "note": "no forecast for this day"})
    inputs = panel_inputs(stores, target)
    if not observed_on(inputs, target):
        return dg.MaterializeResult(metadata={"target_date": target.isoformat(), "rows": 0, "note": "no satellite data on this day"})
    truth = panel.build_panel(inputs, target, target)
    scores = score_target_day(forecasts, truth).with_columns(
        pl.lit(context.run.run_id).alias("run_id"), pl.lit(target).alias("target_date")
    )
    ForecastEval.replace_partition(scores.select(ForecastEval.column_names()), serving, datetime.now(UTC), {"target_date": target})
    first = scores.filter(pl.col("horizon") == 1)
    return dg.MaterializeResult(
        metadata={
            "target_date": target.isoformat(),
            "rows": scores.height,
            **{
                f"{r['event']}_h1": f"{r['n_events']} events, {r['expected']:.1f} expected, Brier {r['brier']:.5f}"
                for r in first.iter_rows(named=True)
            },
        }
    )


def _config(settings: Settings) -> alerts.AlertConfig | None:
    try:
        raw = settings.alert_smtp_json()
        return alerts.parse_config(raw) if raw else None
    except (RuntimeError, ValueError) as err:  # no secret version yet, or malformed: log instead of failing the sensor
        LOG.warning("alert settings unusable: %s", err)
        return None


def notify(settings: Settings, subject: str, body: str) -> bool:
    """
    Send one alert e-mail; without alert settings only log it. Return whether it was sent.
    """
    config = _config(settings)
    if config is None:
        LOG.warning("alerts not configured; would send: %s", subject)
        return False
    alerts.send(config, alerts.compose(config, subject, body))
    return True


def failure_body(job: str, run_id: str, tags: dict[str, str], message: str) -> str:
    """
    Return the e-mail text for a failed run.
    """
    partition = tags.get("dagster/partition") or tags.get("dagster/asset_partition_range_start") or "-"
    return (
        f"Job:       {job}\nRun:       {run_id}\nPartition: {partition}\n\n{message}\n\n"
        f"Details: {DAGSTER_UI}/runs/{run_id} (open the IAP tunnel to the Dagster VM first)\n"
    )


@dg.run_failure_sensor(default_status=dg.DefaultSensorStatus.RUNNING, minimum_interval_seconds=60)
def run_failure_alert(context: dg.RunFailureSensorContext) -> None:
    """
    E-mail every failed run with its job, partition and failure message.
    """
    run = context.dagster_run
    message = context.failure_event.message or "(no message)"
    notify(Settings(), f"run failed: {run.job_name}", failure_body(run.job_name, run.run_id, dict(run.tags), message))


def _cursor(raw: str | None, today: date) -> set[str]:
    data = json.loads(raw) if raw else {}
    return set(data.get("sent", [])) if data.get("date") == today.isoformat() else set()


def health_findings(settings: Settings, pipeline: FirmsPipeline, now: datetime) -> list[drift.Finding]:
    """
    Evaluate every health rule against the serving bucket.
    """
    serving = pipeline.storage(settings, "serving", impersonate=settings.serving_service_account)
    if not Forecast.has_files(serving):
        return drift.missing_forecast(set(), now)
    issued = {d for d in Forecast.scan_dataset(serving).select("forecast_date").unique().collect()["forecast_date"].to_list()}
    findings = drift.missing_forecast(issued, now)
    today = now.date()
    if ForecastEval.has_files(serving):
        evals = ForecastEval.scan_dataset(serving).filter(pl.col("target_date") >= today - timedelta(days=drift.CAPTURE_DAYS)).collect()
        findings += drift.calibration(evals, today) + drift.ranking(evals, today)
    if issued:
        latest = Forecast.scan_dataset(serving).filter(pl.col("forecast_date") == max(issued)).select("snapshot").head(1).collect()
        findings += drift.retraining_due(latest["snapshot"].item() if latest.height else None, today)
    return findings


@dg.sensor(default_status=dg.DefaultSensorStatus.RUNNING, minimum_interval_seconds=HEALTH_INTERVAL_S)
def health_alert(context: dg.SensorEvaluationContext) -> dg.SkipReason:
    """
    E-mail new health findings (each key at most once per UTC day).
    """
    now = datetime.now(UTC)
    settings = Settings()
    findings = health_findings(settings, FirmsPipeline(), now)
    sent = _cursor(context.cursor, now.date())
    new = [f for f in findings if f.key not in sent]
    if new:
        body = "\n\n".join(f.text for f in new) + "\n\nData: BigQuery dev_serving.forecast_eval; runbook: docs/monitoring.md\n"
        notify(settings, f"{len(new)} health finding(s) on {now.date()}", body)
        sent |= {f.key for f in new}
    context.update_cursor(json.dumps({"date": now.date().isoformat(), "sent": sorted(sent)}))
    return dg.SkipReason(f"{len(findings)} finding(s), {len(new)} new")


monitoring_automation: Final = dg.AutomationConditionSensorDefinition(
    "monitoring_automation",
    target=dg.AssetSelection.assets(serving_forecast_eval),
    default_status=dg.DefaultSensorStatus.RUNNING,
    minimum_interval_seconds=300,
)
