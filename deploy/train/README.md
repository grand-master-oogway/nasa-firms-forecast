# deploy/train

Scripts run on the training VM (`infra/modules/train_vm`), copied there by hand with the wheel.

- `stage3.sh <snapshot>`: the Stage 3 experiment in one go: the 8-fold backtest of every model, LightGBM tuning, a
  backtest of the tuned LightGBM, then `final --promote` with whichever LightGBM parameters scored better. It stops the
  VM when it ends (success or failure) and after `MAX_HOURS` (default 6) at the latest. Results go to MLflow; copies of
  the CSV / markdown / final table stay in `~/stage3/`.
