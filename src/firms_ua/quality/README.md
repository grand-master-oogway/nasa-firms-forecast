# quality

Pipeline quality, measured separately from model quality.

- `metrics.py`: pure functions that turn one day of gold coverage, silver detections and Dagster's records into rows of
  `serving.pipeline_quality` (completeness, NRT latency, SP share, gold and forecast readiness, runs); the metric
  table is in its docstring.
- `report.py`: the service-level objectives (satellite-days delivered >= 98%, NRT fetched within 24 h on >= 95%,
  gold within 12 h on >= 95%, forecast by 09:00 UTC on >= 95%, run success >= 99%) and the Markdown report.

The Dagster asset is `orchestration/quality.py` (`ops_pipeline_quality`, daily at 10:30 UTC for the last week); the
report: `firms-ua quality-report --first 2026-06-01 --last 2026-12-31`.
