#!/bin/bash
# Stage 3 on the training VM: backtest -> tune -> backtest with tuned LightGBM -> final (register, promote) -> report.
#
#   GIT_SHA=<commit> nohup bash stage3.sh <snapshot> > stage3.log 2>&1 &
#
# Stops the VM at the end (also after a failure), and in any case after MAX_HOURS: a forgotten VM never keeps running.
# Every result is logged to MLflow; the files in ~/stage3/ are copies for the docs.
set -uo pipefail
snapshot=$1
max_hours=${MAX_HOURS:-6}
out=$HOME/stage3
mkdir -p "$out"
cd "$out"

sudo shutdown -h "+$((max_hours * 60))" "stage3 time cap"
trap 'echo "stage3 finished with status $?; stopping the VM"; sudo shutdown -c 2>/dev/null; sudo poweroff' EXIT
set -e
: "${GIT_SHA:?set GIT_SHA to the commit of the installed wheel}"
export GIT_SHA

step() { echo; echo "=== $(date -u +%H:%M:%S) $*"; }

step "backtest, all models, 8 folds"
firms-ua backtest --snapshot "$snapshot" --out backtest_default.csv
firms-ua backtest-report --csv backtest_default.csv --snapshot "$snapshot" --out backtest_default.md

step "tune LightGBM on y_bin_h1 (last 2 folds, 40 trials)"
firms-ua tune --snapshot "$snapshot" --target y_bin_h1 --trials 40 --out best_params.json

step "backtest, tuned LightGBM, 8 folds"
firms-ua backtest --snapshot "$snapshot" --models lightgbm --lightgbm-params best_params.json --out backtest_tuned.csv

step "choose LightGBM parameters (mean PR-AUC over every target and fold)"
params=$(/opt/firms-ua/venv/bin/python - <<'PY'
import polars as pl
default = pl.read_csv("backtest_default.csv").filter(pl.col("model") == "lightgbm")["pr_auc"].mean()
tuned = pl.read_csv("backtest_tuned.csv")["pr_auc"].mean()
print(f"default {default:.4f} tuned {tuned:.4f}", file=__import__("sys").stderr)
print("best_params.json" if tuned > default else "")
PY
)
echo "final parameters: ${params:-LightGBM defaults}"

step "final models: fit, hold-out, register, promote by the rule"
firms-ua final --snapshot "$snapshot" ${params:+--params "$params"} --promote | tee final.txt

step "done"
