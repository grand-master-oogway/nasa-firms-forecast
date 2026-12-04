# web

Browser front ends of the pipeline's outputs.

- `map/`: the daily forecast map (deck.gl H3 layer over a MapLibre basemap) and its small server, deployed to Cloud
  Run behind IAP (`infra/modules/map`, `.github/workflows/map.yml`).
