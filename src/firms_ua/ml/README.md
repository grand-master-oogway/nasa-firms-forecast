# ml

Training and evaluation of the daily forecast models on a `gold.features` snapshot. Needs the `ml` extra
(`pip install -e .[ml]`). Experiments are tracked in MLflow; the data never leaves the gold bucket.

| Module | Content |
|---|---|
| `data.py` | targets (`y_bin`, `y_excess` x horizon), month-by-month loading, the deterministic negative subsample (`row_uniform`) |
| `split.py` | rolling-origin folds with the 4-day purge, development period, hold-out (`final_split`) |
| `models/` | one interface (`fit`, `predict`, `params`): `persistence`, `cell_rate`, `seasonal_rate`, `logistic`, `lightgbm` |
| `calibrate.py` | isotonic / Platt calibration on full rows; cross-fitting by month for fold metrics |
| `metrics.py` | PR-AUC, Brier, log loss, ROC-AUC, precision in the top 1% per day, reliability table |
| `tracking.py` | the only module that calls MLflow (`MLFLOW_TRACKING_URI`, standard tags and params) |
| `train.py` | the backtest: every model x target x horizon x fold, parent run per (model, target) with fold runs |

Rules the code keeps:

- Splits are by forecast date only. Training rows end at the cut-off T; T+1..T+4 are purged (targets of T reach T+4);
  validation starts at T+5. The hold-out (from 2026-06-01) is not used for tuning.
- Rows with a null target are dropped, never filled.
- Training keeps all positives and 5% of negatives (`Subsample`); scores are calibrated on full, unsampled rows before
  any probability metric is computed.
- Run with `firms-ua backtest --snapshot <id>`; the tracking server comes from `MLFLOW_TRACKING_URI`.
