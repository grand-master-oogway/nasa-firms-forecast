# Results

One folder per gold snapshot that models were trained on. Each holds the outputs of `deploy/train/stage3.sh`, copied from
the training VM; MLflow (`firms-ua/daily-r6`) holds the same numbers per run, plus models, reliability bins and
feature importance.

| File | What it is |
|---|---|
| `README.md` | summary: setup, backtest, tuning, hold-out, promotion, caveats |
| `backtest_default.csv`, `.md` | every model × target × fold with default parameters (`firms-ua backtest`, `backtest-report`) |
| `backtest_tuned.csv` | LightGBM with the tuned parameters, same folds |
| `best_params.json` | parameters chosen by `firms-ua tune` and used for the final models |
