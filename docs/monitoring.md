# Monitoring, alerts and retraining

## What is watched

| What | Where | When |
|---|---|---|
| Every failed run (ingestion, silver, gold, forecast, evaluation) | sensor `run_failure_alert` | within a minute: one e-mail per run |
| Today's forecast issued by 09:00 UTC | sensor `health_alert` | every 30 min, once per day |
| Calibration: observed / expected events, h1, last 7 days, outside 0.5-2 (if at least 5 expected) | `health_alert` | once per day per event |
| Ranking: share of events in the top 5% of cells, h1, last 14 days, below 25% (backtest: about 50%; needs 20 events) | `health_alert` | once per day per event |
| Retraining due: champion snapshot older than 90 days | `health_alert` | once per day |

The forecast quality comes from `serving.forecast_eval` (BigQuery `dev_serving.forecast_eval`). The asset
`serving_forecast_eval[T]` scores every forecast issued for target day T (forecast dates T-4..T, horizons 1-5)
against what VIIRS detected on T. The truth is the panel's own target, the same definition as in training. It runs
when gold T is built (about 06:30 UTC on T+1) and again when gold T is rebuilt with late data, for the last three days
(`monitoring_automation`). Days without satellite data are not scored.

Useful queries:

```sql
-- calibration and skill per week, horizon 1
SELECT DATE_TRUNC(target_date, WEEK) AS week, event, SUM(n_events) AS events, ROUND(SUM(expected), 1) AS expected,
       ROUND(AVG(brier), 6) AS brier, ROUND(SUM(capture_top5pct * n_events) / NULLIF(SUM(n_events), 0), 2) AS capture_top5
FROM dev_serving.forecast_eval WHERE horizon = 1 GROUP BY 1, 2 ORDER BY 1, 2;
```

## E-mail settings (once)

Alerts go out through SMTP with a Gmail **app password** (Google Account > Security > 2-Step Verification must be on >
App passwords). The settings are one JSON value in Secret Manager secret `firms-ua-dev-alert-smtp` (Terraform creates
the empty secret and lets the Dagster VM read it; the value never enters the repository, state or logs). In your own
terminal (not in a chat), write `alert-smtp.json`:

```json
{"host": "smtp.gmail.com", "port": 465, "user": "<you>@gmail.com", "password": "<16-letter app password>", "to": ["<you>@gmail.com"]}
```

then

```
gcloud secrets versions add firms-ua-dev-alert-smtp --data-file=alert-smtp.json --project nasa-firms
del alert-smtp.json        (cmd)    /    rm alert-smtp.json   (bash)
```

Until the secret has a value the sensors only log what they would send. A new value is used at the next alert.

## When an alert arrives

- **Run failed**: open the Dagster UI through the tunnel
  (`gcloud compute start-iap-tunnel firms-ua-dev-dagster 3000 --local-host-port=localhost:3000 --zone europe-west1-b`),
  read the run, fix, re-launch the partition. A run that died with the VM keeps its pool slot: see the memory note on
  `free_concurrency_slots_for_run`.
- **No forecast by 09:00**: usually ingestion or gold is late (FIRMS delay, a failed run). The forecast is issued as soon
  as gold has the previous day; a day older than the latest window is issued only by hand (`firms_serving_job`).
- **Calibration drift**: the probabilities no longer match reality (e.g. fewer satellites after the S-NPP end, an
  unusual season). Short spells are expected around season changes; if it lasts two weeks, retrain.
- **Ranking drift**: the models no longer find where detections happen; retrain, and check gold for a data problem first.

## Retraining

1. Build a new snapshot: launch `firms_gold_snapshot_job` in Dagster (no runs of other jobs meanwhile; about an hour).
2. Run `deploy/train/stage3.sh <snapshot>` on the training VM (see `deploy/train/README.md`; it stops the VM at the end).
   `final --promote` registers new versions of `firms_{bin,excess}_h{1..5}` and moves the `champion` alias only when a
   version beats every baseline on the new hold-out.
3. Record the results under `docs/results/<snapshot>/` and compare them with the previous snapshot and with the last
   weeks of `forecast_eval`.
4. The next morning's forecast uses the new champions automatically; issued forecasts are never rewritten.
