# tests/ml

Tests of `firms_ua.ml`: time splits (purge, no overlap), the deterministic negative subsample, baselines and models,
calibration (no month calibrated on itself), metrics against hand-computed values, and a small end-to-end backtest on a
synthetic snapshot written to local storage with a throw-away SQLite MLflow store. They need the `ml` extra.
