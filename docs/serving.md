# Daily forecast

Every morning the pipeline issues a forecast for the next five Kyiv days, per H3 r6 target cell:

| Column | Meaning |
|---|---|
| `p_any` | calibrated probability of any VIIRS detection in the cell on the target day |
| `p_excess` | calibrated probability of more detections than the pre-war norm's 95th percentile (`docs/norm.md`) |

A detection is a thermal anomaly at the centre of a ~375 m pixel. The probabilities are not chances of strikes, shelling
or of a fire being present (clouds and overpass gaps hide fires).

## Flow

```
gold_cell_day[D-1], gold_satellite_day_coverage[D-1], gold_norm
        └─> gold_features_daily[D]      panel.build_panel(D, D): the snapshot code, no targets
                └─> serving_forecast[D]  champion models (MLflow) -> serving.forecast, latest/forecast.parquet
```

- **Timing.** Kyiv day D-1 is complete in gold at about 06:30 UTC on D (after the 06:00 ingestion and silver). The
  forecast of D follows within minutes, so h = 1 covers the rest of D and h = 2..5 the next four days.
- **Issued once.** `serving_automation` builds only the newest partition, once, and never rebuilds it, even if gold D-1
  later changes (SP replacing NRT) or a new champion is promoted. `serving.forecast` is therefore the record of what
  was forecast, which the evaluation (Stage 6) compares with what happened. A failed day stays failed (the alert)
  until someone launches `firms_serving_job` for it.
- **No data, no forecast.** If no satellite delivered data on D-1, `gold_features_daily` fails and nothing is issued.
- **Models.** The `champion` alias of `firms_bin_h1..5` and `firms_excess_h1..5` in the MLflow registry. Each
  registered version holds the fitted model, its calibrator and its feature list (`ml/bundle.py`). Without champions
  the forecast step fails, which is why `serving_automation` starts stopped.
- **Same code as training.** Daily features come from `panel.build_panel`, the function that builds the training
  snapshots; a test checks that a day's served features equal its snapshot features.
- **Access.** The forecast step acts as the `serving` service account (reads gold, writes the serving bucket); models
  come through the MLflow server, which alone touches the artifacts bucket.

## Where

- `gs://firms-ua-dev-serving/forecast/v1/forecast_date=<D>/`: one partition per issued day (BigQuery:
  `dev_serving.forecast`).
- `gs://firms-ua-dev-serving/latest/forecast.parquet` and `latest/forecast.json`: the newest issued day; the JSON is
  the web map's compact copy (`serving/map_export.py`). A backfilled older day never replaces them.
- The web map (`web/map/`, Cloud Run behind IAP): `terraform output map_url`.
- `gs://firms-ua-dev-gold/features_daily/v1/forecast_date=<D>/`: the features each forecast used (`built_from` hashes
  the gold inputs read).

Monitoring of the forecasts (daily scoring, drift alerts, retraining): `docs/monitoring.md`.
