# serving

The daily forecast, as pure functions; the Dagster assets that run it are in `orchestration/serving_assets.py`.

- `forecast.py`: `forecast_rows` applies the champion model of every target (`y_bin_h1..5` → `p_any`,
  `y_excess_h1..5` → `p_excess`) to one day's `gold.features_daily` rows and returns `serving.forecast` rows
  (cell x horizon, with the model versions and the training snapshot); `check_forecast` is the blocking check.
- `map_export.py`: `map_payload` turns one day's forecast into the compact JSON the web map reads (`web/map/`):
  sorted H3 hex cells and one probability array per horizon.

Models come from the MLflow registry (`ml/tracking.load_champions`, alias `champion`), so this code never reads model
files directly. The probabilities are calibrated chances of a VIIRS thermal-anomaly detection (or of more detections
than the pre-war norm) in a ~36 km² cell on a day; they are not chances of strikes or shelling.
