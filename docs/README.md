# docs

Project notes that do not belong in code.

- `dagster_notes.md`: nuances and open design decisions for the Dagster orchestration, to settle before writing assets.
- `probe_findings.md`: what FIRMS actually serves (availability, NRT retention, request cost, the S-NPP gap), measured on 2026-11-10.
- `deploy.md`: how code reaches the VM (GitHub Actions over IAP), what is installed there, and how to run commands on it.
- `bigquery.md`: querying bronze and silver from BigQuery (tables, example queries, cost, caveats).
- `norm.md`: the pre-war norm and the excess target: method, choices, the leave-one-year-out check and its results.
- `serving.md`: the daily forecast: what `p_any` / `p_excess` mean, the flow from gold to `serving.forecast`, timing, issue-once rule, where the files are.
- `gold_panel_memory.md`: why the first gold snapshot ran out of memory on the VM and how the panel build was batched to fix it.
- `silver_findings.json`: `firms-ua profile-bronze` over bronze 2022-02-24 .. 2026-11-24 (versions per source, UTC overpass hours,
  value quantiles, H3 r9 cells by active days per year); sets silver's label table, value ranges and hotspot threshold.
