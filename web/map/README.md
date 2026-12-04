# map

The newest forecast as an interactive map: one H3 r6 cell per hexagon, coloured by the calibrated probability of a
VIIRS detection (or of more detections than the cell's pre-war norm) on a chosen day +1..+5.

| File | What it is |
|---|---|
| `server.py` | stdlib HTTP server: the page, `/api/forecast` (the gzipped `latest/forecast.json` of the serving bucket, cached 5 min), `/healthz` |
| `static/` | `index.html`, `app.js` (MapLibre 5 + deck.gl 9 + h3-js from unpkg, pinned with integrity hashes), `style.css` |
| `Dockerfile`, `requirements.txt` | the Cloud Run image (Python 3.14 slim + `google-cloud-storage`) |

The JSON is written by `serving_forecast` (`src/firms_ua/serving/map_export.py`): one probability array per horizon,
aligned with a sorted list of cells. Colours are a one-hue sequential ramp on log-spaced breaks (0.1%, 0.3%, 1%, 3%,
10%, 30%), because most cells are far below 1%.

Local preview with a downloaded forecast:

```
gcloud storage cp gs://firms-ua-dev-serving/latest/forecast.json .
FORECAST_FILE=forecast.json PORT=8765 python web/map/server.py     # http://localhost:8765
```

Deployed by `.github/workflows/map.yml` on every change under `web/map/`; access through IAP (see `infra/README.md`).
The page states what the numbers are: thermal-anomaly detections at pixel centres, not fires on the ground and not
strikes.
