# monitoring

Pure functions behind the monitoring assets and sensors (`orchestration/monitoring.py`).

- `evaluate.py`: `score_target_day` scores every forecast issued for one target day against the panel's own targets
  (Brier, expected vs observed events, PR-AUC, top-5% capture) into `serving.forecast_eval` rows.
- `drift.py`: rules that turn evaluations and pipeline state into findings: calibration (observed / expected events
  over 7 days outside 0.5-2), ranking (top-5% capture over 14 days below 25%), forecast not issued by 09:00 UTC,
  retraining due (champion snapshot older than 90 days).
- `alerts.py`: SMTP settings from one Secret Manager JSON secret, message composition and sending over TLS.

Runbook: `docs/monitoring.md`.
