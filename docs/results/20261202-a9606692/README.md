# Snapshot 20261202-a9606692: backtest, tuning, hold-out

Run on 2026-12-03 on the training VM (Spot, 16 vCPU) with wheel `e47acd3`, `deploy/train/stage3.sh`; 1 h 28 min end to end.

## Setup

- Data: gold feature snapshot `20261202-a9606692` (feature spec v2), 29,532,360 cell-days, H3 r6 cells inside Ukraine,
  forecast dates 2022-03-24 .. 2026-12-02.
- Targets: `y_bin_h{1..5}` (any VIIRS detection in the cell on day D−1+h) and `y_excess_h{1..5}` (more detections than the
  pre-war Poisson q95 for the satellites available that day). Detections are thermal anomalies, not strikes or fires on
  the ground.
- Models: persistence, cell rate, seasonal rate (baselines), logistic regression, LightGBM. Training subsamples
  negatives; every model is calibrated (isotonic) before probability metrics.
- Validation: 8 rolling-origin folds of 3 months (validation 2024-06 .. 2026-05), 4-day purge; hold-out
  2026-06-01 .. 2026-12-02, never used for training, tuning or model choice.
- Metrics: PR-AUC and ranking metrics on raw scores; Brier on calibrated probabilities.
  `lift` = PR-AUC / base rate (a random forecast scores the base rate), `capture top 5%` = share of all events that fall
  in each day's top 5% of cells, `Brier skill` = 1 − Brier / Brier of always forecasting the base rate.

## Backtest (mean over 8 folds)

| target | model | PR-AUC (± sd) | lift | capture top 5% | Brier skill | ROC-AUC |
|---|---|---|---|---|---|---|
| y_bin_h1 | LightGBM tuned | **0.225** (0.083) | 115 | 0.52 | 0.127 | 0.887 |
| | LightGBM default | 0.217 | 105 | 0.52 | 0.121 | 0.883 |
| | logistic | 0.205 | 98 | 0.51 | 0.104 | 0.878 |
| | cell rate | 0.150 | 72 | 0.44 | 0.077 | 0.762 |
| | persistence | 0.059 | 25 | 0.27 | 0.045 | 0.607 |
| y_bin_h5 | LightGBM tuned | **0.169** (0.069) | 60 | 0.44 | 0.083 | 0.872 |
| | cell rate | 0.128 | 38 | 0.38 | 0.060 | 0.727 |
| y_excess_h1 | LightGBM tuned | **0.145** (0.095) | 39 | 0.46 | 0.077 | 0.870 |
| | cell rate | 0.081 | 20 | 0.36 | 0.036 | 0.723 |
| y_excess_h5 | LightGBM tuned | **0.093** (0.069) | 19 | 0.38 | 0.038 | 0.855 |
| | cell rate | 0.066 | 12 | 0.31 | 0.017 | 0.691 |

Every target and horizon is in `backtest_default.md`. LightGBM is best on every target; logistic regression is a close
second; cell rate is the strongest baseline. The fold-to-fold spread (sd) is about a third of the mean, mostly from
season: summer folds have far more detections.

## Tuning

Optuna, 40 seeded TPE trials, on `y_bin_h1` over the last 2 folds. Mean PR-AUC over all targets and 8 folds:
default 0.1418, tuned **0.1476** (+4%), so the final models use `best_params.json`.

## Hold-out (2026-06-01 .. 2026-12-02) and promotion

| model | PR-AUC | best baseline (cell rate) | base rate | capture top 5% | Brier skill | champion |
|---|---|---|---|---|---|---|
| firms_bin_h1 | **0.293** | 0.188 | 1.37% | 0.50 | 0.168 | v1 |
| firms_bin_h2 | **0.245** | 0.176 | 1.37% | 0.47 | 0.138 | v1 |
| firms_bin_h3 | **0.227** | 0.169 | 1.38% | 0.46 | 0.125 | v1 |
| firms_bin_h4 | **0.220** | 0.164 | 1.38% | 0.45 | 0.122 | v1 |
| firms_bin_h5 | **0.216** | 0.159 | 1.39% | 0.45 | 0.117 | v1 |
| firms_excess_h1 | **0.243** | 0.138 | 1.24% | 0.48 | 0.136 | v1 |
| firms_excess_h2 | **0.193** | 0.127 | 1.25% | 0.45 | 0.107 | v1 |
| firms_excess_h3 | **0.173** | 0.121 | 1.25% | 0.44 | 0.096 | v1 |
| firms_excess_h4 | **0.167** | 0.116 | 1.26% | 0.43 | 0.091 | v1 |
| firms_excess_h5 | **0.161** | 0.111 | 1.26% | 0.43 | 0.089 | v1 |

Rule: a model is promoted (alias `champion`) only if its hold-out PR-AUC beats every baseline and its Brier score is no
worse than theirs. All ten passed; the reasons are in each `final-*` run's `promotion.json`.

## Caveats

- The hold-out is busier than the backtest (base rate 1.37% vs about 0.8%): it covers a fire season and a more active
  2026. Absolute PR-AUC rises with the base rate, so compare against the baselines, not across periods.
- Suomi NPP stopped delivering on 2026-11-01; only the last month of the hold-out has two satellites instead of three.
  Calibration after that date needs watching (forecast monitoring).
- `y_excess` and `y_bin` overlap heavily: in near-zero cells the pre-war q95 is 0, so any detection is an excess.
  They differ mainly in cells with regular pre-war activity (fields, industrial sites).
- Neighbouring cells are scored independently: a forecast one cell off counts as a miss.
