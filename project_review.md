# Project plan and status

Living document: update the status column and "Open decisions" at the end of every session.
Last updated: 2026-12-03.

## Goal
E2E pipeline: NASA FIRMS VIIRS detections over Ukraine (2017-01-01 to present) -> Parquet medallion (raw/bronze/silver/gold) in GCS -> BigQuery queries -> Dagster orchestration -> MLflow model comparison. IaC: Terraform. CI/CD: GitHub Actions.

## Decisions made
| Topic | Decision |
|---|---|
| Cloud | GCP, project `nasa-firms`, region `europe-west1`; repo `grand-master-oogway/nasa-firms-forecast` |
| Processing engine | Polars for all transforms (writes Parquet) |
| Query engine | BigQuery over BigLake external tables (read-only, no copies); DuckDB only for ad-hoc work on the laptop |
| Orchestrator | Dagster |
| Compute | one Compute Engine VM (`e2-medium`, 4 GB) for Dagster + MLflow, systemd, no Docker; a Spot `n2-highmem-16` VM for training, created stopped |
| Python | 3.14, local venv at `venv/`; type checker `ty` |
| Data | VIIRS only; S-NPP from 2017-01-01 (historical, delivery ended), NOAA-20 from 2018-04-01, NOAA-21 from 2023-03-01; 2017-01-01..2022-02-23 is the pre-war reference |
| SP / NRT | SP up to 2026-07-31, NRT after (fixed on purpose); silver prefers SP per satellite and day |
| Boundary | geoBoundaries UKR ADM0 (includes territorial sea); silver keeps a 30 km buffer; gold targets are cells with the centroid on land |
| Forecast unit and target | H3 r6 cell x Kyiv day, horizons 1..5; `y_bin`, `y_count`, `y_excess` (above the pre-war norm) |
| Key | `FIRMS_MAP_KEY` in `.env` locally, Secret Manager on the VM |

## Open decisions
- Whether to clip the silver boundary to land.
- Pre-2022 conflict zone: the norm is contaminated near the 2014-2022 front line; needs a source polygon.
- External sources (weather, front line, OSM, ACLED/UCDP).

## Status
| # | Phase | Status | Where |
|---|---|---|---|
| 1 | Foundation (pyproject, ruff, pytest, settings) | done | `pyproject.toml`, `src/firms_ua/common/settings.py` |
| 2a | Raw layer: unchanged API CSV bytes, one object per request (`raw/firms/source=/start_date=/day_range=/requested_at=.csv`), never overwritten; written by `fetch` | done | `src/firms_ua/raw/` |
| 2b | Bronze: raw CSV -> all-string Parquet via Polars, Hive-partitioned by `source`/`acq_date` (a 5-day response becomes 5 daily files), versioned (`bronze/firms_viirs/v1/...`), nullable `type` (SP only), lineage columns `day_range`/`requested_at`/`start_date`; zero-row responses write no bronze file (to be recorded in the ingestion log); layout declared in `datacatalog` (pandera). API only fetches the Ukraine bbox, the boundary filter happens in silver | done | `src/firms_ua/{firms_api,bronze,raw,common}/`, `src/firms_ua/datacatalog_core/`, `src/firms_ua/datacatalog/`, `src/logger/` |
| 2c | Storage backend: `Storage` interface with `LocalStorage` (tmp file + hard link, never overwrites) and `GcsStorage` (`if_generation_match=0`, ADC); `FIRMS_STORAGE_ROOT` = `./data` or `gs://firms-ua-dev` (layer appended). Verified live against the dev buckets | done | `src/firms_ua/storage/` |
| 2d | Ingestion log: table `raw.ingestion_log` (one small file per entry: stage raw/bronze, status ok/failed, http status, rows, bytes, redacted error) in the raw bucket; `fetch`/`build-bronze` skip finished work from the log, log failures and continue, exit code 1 if any failed; zero-row responses are logged ok with rows=0 | done | `src/firms_ua/ingestion/`, `src/firms_ua/datacatalog/ingestion_log.py` |
| 2e | `probe` (availability, NRT retention, request cost, S-NPP gap; findings in `docs/probe_findings.md`) and `smoke` (key, FIRMS and bucket access of the current identity) commands; MAP_KEY can come from Secret Manager (`FIRMS_MAP_KEY_SECRET`) | done | `src/firms_ua/{ops,cli}/`, `src/firms_ua/common/secrets.py` |
| 2f | Deploy: no Docker. Merge to `main` builds a wheel and installs it with `deploy/vm/setup.sh` over IAP (keyless, Workload Identity Federation). A deploy restarts Dagster and kills running runs | done | `.github/workflows/deploy.yml`, `deploy/vm/`, `docs/deploy.md` |
| 2g | Pilots. (1) 2025-07 (NOAA-20, NOAA-21, S-NPP SP) on the VM into the real buckets, verified 2026-11-10: 63,372 bronze rows, raw == bronze for all 21 requests, anchors 643/861/528 reproduced, 0 duplicates, ingestion log 21 raw ok + 21 bronze ok, rerun skips everything. (2) Pre-war pilot, local `./data`, 2017-07 (S-NPP) and 2021-07 (S-NPP, NOAA-20): raw == bronze = 42,401 rows (S-NPP 2017-07 25,355; S-NPP 2021-07 8,339; NOAA-20 2021-07 8,707), 21 raw ok + 21 bronze ok; silver 62 days, 37,003 rows, all `detection_id` unique, 35,464 inside Ukraine, 0 invalid-brightness, 0 persistent hotspots (no history locally). Known source gap: S-NPP has no detections on 2025-07-06 (13 on 07-07) | done | verified 2026-11-10 (1), 2026-12-03 (2) |
| 3 | Silver: typed detections, H3 r9/r7, border distance, passes, persistent hotspots, preferred product, quality checks; zero brightness is flagged, not failed | done | `src/firms_ua/silver/` |
| 3b | History extended back to 2017-01-01 (window grid still anchored at 2022-02-24) | done | `common/sources.py`, runbook in `orchestration/README.md` |
| 4 | Gold: grid, satellite coverage, cell-day counts, feature snapshots with leakage probe; first snapshot `20261201-09a7617e` (58 months, 29,515,150 rows, built before the norm; `20261201-873c4ead` is partial, no manifest). Gold is not finished; to be updated | in progress | `src/firms_ua/gold/`, `docs/gold_panel_memory.md` |
| 4b | Pre-war norm, excess features, `y_excess`; leave-one-year-out check passes the 1.6 gate (pooled, k = 30); norm OOM on the VM fixed. Snapshot with these features still to come | in progress | `docs/norm.md` |
| 5 | Query layer: BigQuery external tables over bronze, silver, gold (replaces the planned DuckDB layer) | done | `infra/modules/bigquery/`, `docs/bigquery.md` |
| 6 | Dagster: assets, blocking checks, daily 06:00 UTC ingest, automation sensors (`gold_automation` is stopped by default) | done | `src/firms_ua/orchestration/` |
| 7a | ML package: rolling-origin folds with 4-day purge, baselines, logistic, LightGBM, calibration, metrics, `firms-ua backtest` (PR #21) | code done, no results recorded | `src/firms_ua/ml/` |
| 7b | MLflow server on the Dagster VM (daily backup, artifacts in GCS) and Spot training VM | PR #23 open | `deploy/vm/setup.sh`, `infra/modules/train_vm/` |
| 8 | Terraform GCP: buckets, service accounts, Secret Manager, VPC + NAT, VM, BigQuery; state in `gs://nasa-firms-tfstate`; CI applies after merge to `main` | applied | `infra/` |
| 9 | CI (ruff via pre-commit, `ty`, pytest: 257 passed locally 2026-12-03), Terraform plan/apply, deploy | done | `.github/workflows/` |
| 10 | Docs / thesis metrics | in progress | `docs/` |

## Next steps (in order)
1. Merge PR #23 once no snapshot job is running; check `mlflow-server`, the IAP tunnel, artifact upload and the backup unit.
2. Finish gold: build the snapshot with the norm features and record its id here.
3. Run `firms-ua backtest` on the training VM, stop the VM afterwards, record results.
4. War-period sanity check of `y_excess` by oblast (BigQuery).
5. Pipeline quality metrics (completeness, freshness, reproducibility, correctness) for the thesis.

## Layout
```
src/firms_ua/
  common/     settings, secrets, errors, windows, sources
  storage/    Storage interface, local, gcs, open_storage
  firms_api/  FIRMS client and models
  raw/        raw layer store
  bronze/     raw -> bronze builder
  silver/     typed, flagged detections per UTC day
  gold/       grid, coverage, cell-day, norm, feature snapshots
  ml/         splits, models, calibration, backtest, MLflow tracking
  ingestion/  ingestion log + runner
  orchestration/  Dagster assets, schedules, sensors
  ops/        probe, smoke, bronze profile
  cli/        main + one module per command
  datacatalog_core/  ParquetTable base class   datacatalog/  table definitions
src/logger/   console-only logging config
tests/        mirrors the packages
deploy/vm/    VM setup script
infra/        modules/{storage,iam,secrets,network,vm,train_vm,bigquery,github_oidc,deploy_access}, envs/dev
docs/         deploy, bigquery, norm, gold_panel_memory, probe_findings, dagster_notes
data/         local lake mirror (gitignored)
```

## Run it
```
venv\Scripts\python -m pytest -q
venv\Scripts\python -m ruff check src tests; venv\Scripts\python -m ruff format --check src tests
venv\Scripts\ty check
venv\Scripts\firms-ua fetch|build-bronze|ingest --source VIIRS_NOAA20_NRT --date 2026-11-03 [--end ...] [--force]
```

## Rules to keep (details live in the project skills)
- Raw (original CSV bytes) and bronze (string Parquet) are immutable; silver rebuilds whole partitions; gold feature snapshots are immutable and referenced by MLflow.
- Never log or commit the MAP_KEY (it is in the URL path; use `redact`).
- Never run `terraform apply`/`destroy` by hand without explicit confirmation. Merging to `main` applies Terraform automatically: review the plan on the PR.
- Describe outputs as thermal-anomaly activity, never as strikes.
