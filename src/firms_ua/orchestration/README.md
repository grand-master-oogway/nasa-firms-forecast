# orchestration

Dagster definitions: FIRMS API -> raw -> bronze -> silver. They are thin wrappers: the logic lives in `ingestion/`, `silver/`,
`common/sources.py` and `planning.py` (pure, no Dagster imports).

## What is here

| File | Content |
|---|---|
| `partitions.py` | `ingest_partitions`: one UTC day (from 2017-01-01) x one satellite (`noaa20`, `noaa21`, `snpp`); `silver_partitions`: one UTC day |
| `planning.py` | partitions -> request windows; ranges of days the schedule still has to fetch |
| `resources.py` | `FirmsPipeline`: settings, storages, throttled fetcher; MAP_KEY read at run time, never in run config |
| `assets.py` | `firms_raw` (fetch), `firms_bronze` (build Parquet, automation-driven) and its blocking `days_complete` check |
| `silver_assets.py` | `firms_h3_activity` and `firms_silver` (blocking and warning asset checks); they impersonate `FIRMS_SILVER_SERVICE_ACCOUNT` when set |
| `gold_assets.py` | `gold_grid_cells`, `gold_satellite_day_coverage`, `gold_cell_day` (Kyiv-day partitions) and `gold_features` (snapshots); they impersonate `FIRMS_GOLD_SERVICE_ACCOUNT` when set |
| `serving_assets.py` | `gold_features_daily` and `serving_forecast`, one partition per forecast date D (available from 00:00 UTC on D, reading gold D-1); issued once by `serving_automation` (stopped by default), re-issued only by hand (`firms_serving_job`); the forecast impersonates `FIRMS_SERVING_SERVICE_ACCOUNT` and loads the `champion` models from `MLFLOW_TRACKING_URI` |
| `monitoring.py` | `serving_forecast_eval` (one partition per target day T, scored when gold T is built or rebuilt, last 3 days, `monitoring_automation`), `run_failure_alert` (e-mail per failed run) and `health_alert` (every 30 min: forecast missing by 09:00 UTC, drift, retraining due); e-mail settings from `FIRMS_ALERT_SMTP_SECRET`, see `docs/monitoring.md` |
| `schedules.py` | `firms_ingest_job` (raw only), `ingest_schedule` (daily 06:00 UTC, every unmaterialized raw partition) the `ingestion_automation` sensor (builds bronze after raw), `firms_silver_job` and the `silver_automation` sensor |
| `definitions.py` | the code location |

## How a run works

- A run gets a set of partitions. Both assets use a single-run backfill policy, so a backfill over the whole history is one run that
  receives all its partitions at once.
- `firms_raw` leaves out days the ingestion log already covers (in any window, from any run), then plans 5-day windows on a fixed grid
  for the rest (SP up to 2026-07-31, NRT after; days a satellite does not cover are skipped). So each day is fetched once and bronze
  gets no duplicates. It fails the run if any request failed, runs in the `firms_api` pool (limit 1), and waits for the MAP_KEY budget
  before each request. `force: true` in run config refetches (manual repair only).
- `firms_bronze` builds Parquet from the raw objects that hold the run's days. Its `days_complete` check passes only if every
  `(source, day)` is logged `ok` for both raw and bronze (a logged zero-row day counts as done).
- The ingestion log in the raw bucket is the record of what was fetched. Dagster's own metadata (SQLite in `DAGSTER_HOME`) only holds
  run history and partition status.
- Partitions a satellite does not cover (NOAA-20 before 2018-04-01, NOAA-21 before 2023-03-01, S-NPP after its last day) still
  materialize, with zero windows.

## Run locally

```
$env:DAGSTER_HOME = "$PWD\.dagster"      # any empty folder; ignored by git
$env:FIRMS_STORAGE_ROOT = "./data"
dagster dev -m firms_ua.orchestration.definitions
```

Nothing is launched by hand. `ingest_schedule` (on by default, daily 06:00 UTC) requests every raw partition not materialized yet: its
first tick is the whole history, later ticks the new day plus any day whose run failed. `firms_bronze` has an automation condition
(eager, for every partition, not only the latest day), and the `ingestion_automation` sensor (on by default, checks every minute)
builds bronze for each raw partition just materialized. A manual `firms_raw` materialization from the UI also works.

## Silver

- `firms_h3_activity` and `firms_silver` read bronze day D (all satellites, `MultiToSingleDimensionPartitionMapping`).
  `firms_silver` also reads the activity of D-365..D-1 (hotspot flag) and the last hour of bronze D-1 (pass ids).
- Automation (`silver_automation`, on by default): a day is rebuilt when anything it reads changes. Missing upstream
  partitions do not block, because (day, satellite) partitions a satellite does not cover are never materialized; a day
  built before all satellites arrived is rebuilt when they do.
- History is not built automatically. Backfill from the UI with `firms_silver_job`, **one year per run, in date order**,
  starting at 2017-01-01 (each run processes 31 days at a time). Each run builds activity before silver, so day D's
  hotspot flag sees D-365..D-1 as long as the earlier years were built first. 2017 is the first year of the series,
  so its flags have a partial window.
- A day that fails a blocking check is not written (its previous version stays) and the run fails, listing the days.
- On the VM the assets act as the `silver` service account (bronze read, silver write/delete); Terraform lets the VM's
  ingestion account impersonate it (`roles/iam.serviceAccountTokenCreator`).

## One-time pre-war backfill (2017-01-01 .. 2022-02-23)

The series started on 2022-02-24 and was later extended back to 2017-01-01 (pre-war reference years and a full hotspot window
for 2022). Window keys do not change (the grid stays anchored at 2022-02-24), so nothing already fetched is fetched again.

1. Re-probe (`firms-ua probe`) and compare the SNPP_SP and NOAA20_SP first days with `common/sources.py`.
2. Pilot locally (`FIRMS_STORAGE_ROOT=./data`): materialize `firms_raw` for 2021-07 (S-NPP, NOAA-20) and 2017-07 (S-NPP), run
   `firms-ua profile-bronze --start 2017-07-01 --end 2021-07-31` (new `version` labels? value ranges?), then `firms_silver_job`
   over the same days; every blocking check must pass.
3. Before deploying, **stop `silver_automation`**; otherwise pre-war bronze starts many small silver runs in no useful order.
4. Deploy. The next `ingest_schedule` tick (or a manual launch) requests S-NPP 2017-01-01..2022-02-23 and NOAA-20
   2018-04-01..2022-02-23 (about 6,600 transactions, two budget periods); bronze follows and `days_complete` must pass.
5. Run `profile-bronze` over 2017-01-01..2022-02-23 and compare it with the post-war profile.
6. Backfill `firms_silver_job` one year per run, in date order: 2017, 2018, 2019, 2020, 2021, 2022-01-01..2022-02-23, then
   2022-02-24..2023-02-23 (rebuilds the 2022 hotspot flags with a full year of history).
7. Start `silver_automation` again and check that its first ticks do not request the backfilled days again.

## Gold

- Partition key = a **Kyiv** calendar day, on a UTC calendar (Dagster cannot map partitions across time zones). Kyiv
  day D reads silver UTC days D-1 and D (`TimeWindowPartitionMapping(start_offset=-1)`); the partition appears when
  UTC day D ends, so an incomplete day is never built. Both silver days must exist (`silver_complete`), or the day is
  not written and the run fails.
- `gold_satellite_day_coverage` also reads the bronze entries of the ingestion log (raw bucket): a satellite whose UTC
  day is not logged ok is a `gap`; a day with every scheduled satellite in gap is missing (null in the panel).
- `gold_cell_day` blocking checks: `silver_complete`, `unique_keys`, `reconciliation` (counts add up to the preferred
  silver rows of the Kyiv day), `cells_in_grid`.
- `gold_norm` (in `firms_gold_snapshot_job`) builds the pre-war norm once per method version
  (`norm/v1/method_version=<version>/`); a later run with the same version reuses it (`force: true` rebuilds). See
  `docs/norm.md`.
- `gold_features` is built by hand (`firms_gold_snapshot_job`, run config `first_forecast_date`, `last_complete_day`,
  both optional). It reads the norm of `norm.DEFAULT_METHOD` and writes
  `features/v2/snapshot=<id>/forecast_month=<YYYY-MM>/` and `manifest.json` last; the same
  inputs give the same id and an existing snapshot is reused, never rewritten. Each month is checked (complete grid,
  null targets only on missing or incomplete days) and probed for leakage before it is written.
- On the VM the assets act as the `gold` service account: silver and raw read, gold create, delete only in the base
  tables' folders (`features/` stays create-only).

### One-time gold build (after the silver history is complete and `silver_automation` is on)

1. Materialize `gold_grid_cells` (once; again only when the border, land file or buffer changes).
2. Backfill `firms_gold_job` over 2017-01-02 .. yesterday (one run per year is fine; days are independent).
   2017-01-01 has no UTC day before it and is left out.
3. Start `gold_automation` (stopped by default); from then on a Kyiv day is rebuilt whenever its silver days change.
4. Launch `firms_gold_snapshot_job` and note the snapshot id from the run metadata.
