# Pre-war norm and the excess target

`gold.norm` holds the number of detections a satellite normally records in a cell on an observed day of a given week,
learned from the pre-war years. The panel uses it in two ways: as features (`lambda_norm_h*`, `excess_*`,
`disk4_excess_sum7`) and as a second target, `y_excess_h*`, which marks a day with *more thermal anomalies than the
pre-war norm*. It does not mark strikes or shelling: a thermal anomaly is the center of a hot ~375 m pixel, and an
unusual one can be a field fire in an unusual week, a fire at an industrial site, or a war-related fire.

Code: `src/firms_ua/gold/norm.py` (norm and Poisson thresholds), `panel.py` (features and target),
`norm_check.py` (the check below), asset `gold_norm`.

## Method

For satellite *s*, cell *c* and week *w*:

| Step | Definition |
|---|---|
| Period | 2018-01-01 .. 2022-02-23 (NOAA-20 from 2018-04-01). |
| Week | `(day of year - 1) // 7 + 1`, 1..52; days 358..366 fall in week 52. The same week always covers the same calendar days (ISO weeks do not). |
| Window | weeks *w*-2 .. *w*+2, wrapping 52 → 1 (5 weeks, ~35 days a year). |
| Observed day | coverage status `ok` or `quiet` for *s*. Gap days are left out of the count **and** the denominator. |
| Raw rate | `pooled`: detections / observed days over all years. `median`: the same per year (years with ≥ 14 observed days), then the median. |
| Prior | mean raw rate of the grid cells in `disk_4` (the cell included) + 0.5 detection spread over the disk. |
| Norm | `(raw · days + k · prior) / (days + k)`, `k` in pseudo-days. Always > 0. |
| Cell class | `static` if the cell had a static-source detection in the period, else `other`. |
| Dispersion | negative-binomial alpha per class (variance = λ + α λ²), by moments, cross-fitted by year. |
| NOAA-21 | no pre-war data; copies NOAA-20. |

The count is `n_detections` (every type, static sources included). A plant that flares every day gets a high norm, so
its routine output is not an excess, but a fire well above its routine is.

**Excess on day *t*.** Let *A(t)* be the satellites with status ok or quiet on *t*. Then
`n = Σ_{s∈A} n_s(c, t)`, `λ = Σ_{s∈A} norm(s, c, week(t))`, and the day is an excess when `n > q95(NB(λ, α))` (Poisson when α = 0).
A satellite in gap contributes neither detections nor norm. If no satellite has data, the target is null, like `y_bin`.
The feature `lambda_norm_h*` instead sums the norms of the satellites *scheduled* on the target day (known in advance).

Two consequences to keep in mind when reading results:

- For small λ (below 0.0513 under a Poisson) the percentile is 0, so in quiet cells any detection is an excess and `y_excess = y_bin`. The two
  targets differ in cells with regular activity (fields that burn every spring, industrial sites).
- With a discrete count, `P(N > q95)` is at most 5% and usually much less (Poisson: λ = 0.5 → 1.4%; λ = 0.01 → 1.0%).
  The expected excess rate is therefore computed exactly per cell-day, never assumed to be 5%.

## Leave-one-year-out check

For each year *Y* in 2018..2021, the norm is rebuilt without *Y* and *Y*'s observed target cell-days are scored:
observed excess days against the expected number `Σ P(N > q95(λ))`. A ratio near 1 means the norm describes the year;
above 1 means the norm understates the tail. Fire counts come in bursts (overdispersion), so a ratio above 1 is
expected under a Poisson even with a correct mean, which is why the thresholds are negative binomial. Gate: ratio ≤ 1.6
(the plan's 8% against 5%), overall, per year and per cell class.

Run (read-only):

```
FIRMS_STORAGE_ROOT=gs://firms-ua-dev FIRMS_GCP_PROJECT=<project> firms-ua norm-check --out docs/norm_check.csv
```

### Results

Run on 2026-12-03 over 23,442 grid cells (17,210 targets) and 25.1 M observed target cell-days. Full table:
`docs/norm_check.csv`. Ratio = observed / expected excess days.

**Final method (algorithm 3: negative binomial, cross-fitted dispersion per cell class):**

| Variant | 2018 | 2019 | 2020 | 2021 | All | `other` cells | `static` cells |
|---|---|---|---|---|---|---|---|
| **pooled, k = 30** | 0.85 | 1.23 | 0.90 | 0.42 | **0.83** | 0.82 | **1.55** |
| pooled, k = 10 | 0.88 | 1.27 | 0.95 | 0.43 | 0.86 | 0.86 | 1.62 |
| median, k = 30 | 1.77 | 2.40 | 1.75 | 0.74 | 1.59 | 1.58 | 1.99 |
| median, k = 10 | 2.00 | 2.69 | 1.99 | 0.81 | 1.79 | 1.78 | 2.12 |

By month (pooled, k = 30): 0.44 (Feb, Jun, Dec) .. 1.07 (Apr); spring and autumn burning do not stand out.

**Choice: pooled, k = 30** (`DEFAULT_METHOD`, version `pooled-k30-20180101-20220223-a3`): the only setting within the
gate (≤ 1.6) for every year, month and cell class. The median fails: with four yearly rates, most sparse cells get a
median of 0, so the norm understates activity.

How the static cells got there (pooled, k = 10, ratio for `static` cells):

| Threshold | `static` | `other` |
|---|---|---|
| Poisson (algorithm 1) | 3.68 | 0.96 |
| Negative binomial, dispersion fitted in-sample (algorithm 2) | 1.76 | 0.90 |
| Negative binomial, dispersion cross-fitted by year (algorithm 3) | 1.62 | 0.86 |

Industrial sites vary far more than a Poisson count allows, both from day to day and from year to year (a plant runs
harder one year). An in-sample dispersion sees only the first; cross-fitting (each year scored against a norm built
without it) sees both, which is what the norm meets on war-period data.

Findings to keep in mind:

- **Ratios below 1 for `other` cells** (0.82): the norm slightly overstates how often a quiet cell exceeds it, so
  `y_excess` is conservative there. Shrinkage towards the neighbourhood and the half-detection floor raise small norms.
- **Year-to-year spread is large** (0.42 in 2021 to 1.23 in 2019). 2021 had about half the excess days of the other
  years. A norm is an average year, so a single year can sit well above or below it.

## Open points

- `grid_cells.pre2022_conflict_zone` (cells where the 2014–2022 front line already contaminates the norm) is deferred
  until a source polygon is chosen; Donbas results should be read with that in mind.
- War-period sanity check (y_excess rate by oblast, 2022–2026) needs an oblast lookup; do it in BigQuery on snapshot v2.
