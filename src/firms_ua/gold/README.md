# gold

Pure transforms from silver to the forecasting panel: H3 resolution 6 cells x Kyiv calendar days. No I/O here; the
Dagster assets in `orchestration/gold_assets.py` read and write the tables defined in `datacatalog/gold.py`.

| Module | Content |
|---|---|
| `land.py` | the border clipped to land (`boundary/`): a cell is a forecast target when its centroid is on land |
| `grid.py` | `gold.grid_cells`: every r6 cell within the silver buffer (+ 5 km margin), target flag, `ring_1`, `ring_2`, `disk_4`; `to_r6` |
| `coverage.py` | `gold.satellite_day_coverage`: scheduled satellites, ok / quiet / gap per Kyiv day; daily availability and missing days |
| `cell_day.py` | `gold.cell_day`: preferred detections per cell and Kyiv day (static / other, per satellite, night, FRP) |
| `norm.py` | `gold.norm`: pre-war detections per observed day per satellite, cell and week (pooled or median, shrunk to `disk_4`); cell class and cross-fitted negative-binomial dispersion; excess thresholds |
| `norm_check.py` | leave-one-year-out check of the norm: observed vs expected excess by year, month and cell class (`firms-ua norm-check`) |
| `panel.py` | `gold.features` rows: lags, rolling windows, neighbours, static sources, coverage, norm and excess, calendar; targets `y_bin`, `y_count`, `y_excess` for h = 1..5 |
| `snapshot.py` | snapshot id, monthly checks, leakage probe, manifest |

## Rules the code keeps

- A Kyiv day D reads silver UTC days D-1 and D (the night pass after 21:00/22:00 UTC belongs to the next Kyiv day).
- Only `is_preferred` silver rows count; every `type` stays in the target. `n_static` = `type == 2` or
  `is_persistent_hotspot`; neighbour features use `n_other` only, so a working plant does not light up its neighbours.
- A day is missing (null, never zero) when every scheduled satellite is in gap. Gap = no successful bronze log entry for
  one of the two UTC days, or no rows while another satellite has 50 or more (`GAP_THRESHOLD`).
- Features of forecast date D read days <= D-1 only; the satellite schedule of target days is the one input known in
  advance. `snapshot.leakage_probe` rebuilds a date from inputs cut at D-1 and must give the same features.
- A snapshot is never overwritten: same configuration, input content and code give the same id, anything else a new one.
  The id hashes the rows read (`content_hash`: sorted, lineage columns dropped), not file names, so rebuilding the grid
  or a base partition with the same data keeps it, and a rerun after a failure resumes the same snapshot.
- The norm reads observed days only (status ok or quiet) of 2018-01-01..2022-02-23; gap days leave both the count and
  the denominator. NOAA-21 copies NOAA-20. Excess compares the detections of the satellites with data that day with
  the 95th percentile of a negative binomial with the sum of their norms as mean (dispersion per cell class);
  `lambda_norm_h*` uses the scheduled satellites instead.
  See `docs/norm.md`.
- Detections are thermal anomalies at pixel centers, not fires located exactly and not strikes. "Excess" means more
  thermal anomalies than the pre-war norm, nothing more.
