# Pipeline quality

The thesis evaluates the pipeline itself, separately from the forecasting models. The asset `ops_pipeline_quality`
measures every day into `serving.pipeline_quality` (BigQuery `dev_serving.pipeline_quality`), and
`firms-ua quality-report` turns a period into a Markdown report with the objectives below.

## What is measured, per day

| Dimension | Metrics | From |
|---|---|---|
| Completeness | `satellite_scheduled`, `satellite_delivered` (ok or quiet), `detections`, per satellite | gold coverage (Kyiv day) |
| Freshness | `nrt_latency_median_h`, `nrt_latency_p95_h`: acquisition to our first fetch, NRT detections, per satellite | silver `acq_time`, `fetched_at` (UTC day) |
| Product mix | `sp_share`: Standard Processing among the preferred detections (NRT is replaced by SP months later) | silver |
| Timeliness | `gold_ready_h` (end of the Kyiv day to gold), `forecast_ready_h` and `forecast_by_deadline` (next day's forecast by 09:00 UTC) | Dagster's first materializations |
| Operations | `runs_total`, `runs_failed` (runs created that UTC day) | Dagster |

`quality_schedule` recomputes the last 7 days at 10:30 UTC every day. Timeliness and runs exist only since the
pipeline ran in Dagster; earlier days have nulls there. The definitions are in `src/firms_ua/quality/metrics.py`.

## Objectives

| Objective | Target |
|---|---|
| Scheduled satellite-days delivered | >= 98% |
| Satellite-days whose NRT p95 acquisition-to-fetch time is <= 32 h | >= 95% |
| Days whose gold is ready <= 12 h after the end of the Kyiv day | >= 95% |
| Days whose forecast is issued by 09:00 UTC (since 2026-12-03) | >= 95% |
| Dagster runs that succeed | >= 99% |

Timeliness objectives count only days each stage handled live (`OPERATIONAL_SINCE` in `quality/report.py`): daily
ingestion from 2026-11-12, gold automation from 2026-12-02, the forecast from 2026-12-03. Earlier days were built by
one-off backfills, so their delays describe the backfill, not the pipeline. The NRT limit of 32 h follows from the
design: one fetch a day at 06:00 UTC, so a night overpass at about 00:30 UTC waits about 29.5 h. Fetching every few
hours (FIRMS publishes NRT about 3 h after the overpass) would cut it; the forecast does not need it.

## Use

```
firms-ua quality-report --first 2026-06-01 --last 2026-12-31 --out docs/quality/2026-12.md
```

The history from 2017 is filled once by a run of `firms_quality_job` over the whole range (one run, month by month).

Not covered yet: reproducibility (a rebuilt snapshot month and a re-trained fold give identical results), which is a
one-off experiment rather than a daily metric.
