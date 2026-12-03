"""
Training commands, logged to MLflow.

`backtest` runs the model ladder on the rolling-origin folds, `tune` searches LightGBM parameters, `final` fits, scores
on the hold-out and registers, and `backtest-report` writes markdown tables.

Needs the `ml` extra (`pip install -e .[ml]`); the ML libraries are imported only when the command runs, so the CLI
keeps working on machines without them (the Dagster VM).
"""

import argparse
import json
from pathlib import Path

from firms_ua.common.settings import Settings
from firms_ua.storage.factory import open_storage


def run(args: argparse.Namespace, settings: Settings) -> int:
    """
    Run the backtest and print the mean metrics per target and model.
    """
    import polars as pl  # noqa: PLC0415

    from firms_ua.ml.data import Subsample, Target  # noqa: PLC0415
    from firms_ua.ml.split import rolling_folds  # noqa: PLC0415
    from firms_ua.ml.train import Backtest, run_backtest, summarize  # noqa: PLC0415

    folds = [f for f in rolling_folds() if not args.folds or f.name in args.folds]
    spec = Backtest(
        snapshot=args.snapshot,
        models=args.models,
        targets=[Target(t) for t in args.targets],
        horizons=args.horizons,
        folds=folds,
        sample=Subsample(negative_rate=args.negative_rate, seed=args.seed),
        model_params={"lightgbm": json.loads(Path(args.lightgbm_params).read_text(encoding="utf-8"))} if args.lightgbm_params else {},
    )
    gold = open_storage(settings.storage_root, "gold", settings.gcp_project)
    table = run_backtest(gold, spec)
    if args.out:
        table.write_csv(args.out)
    with pl.Config(tbl_rows=200, tbl_cols=20):
        print(summarize(table))  # noqa: T201
    return 0


def register(sub: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """
    Add the command to the parser.
    """
    parser = sub.add_parser("backtest", help="run the model ladder on the rolling-origin folds of a snapshot (needs the ml extra)")
    parser.add_argument("--snapshot", required=True, help="gold.features snapshot id")
    parser.add_argument("--models", nargs="+", default=["persistence", "cell_rate", "seasonal_rate", "logistic", "lightgbm"])
    parser.add_argument("--targets", nargs="+", default=["y_bin", "y_excess"], choices=["y_bin", "y_excess"])
    parser.add_argument("--horizons", nargs="+", type=int, default=[1, 2, 3, 4, 5])
    parser.add_argument("--folds", nargs="*", help="fold names (f0..f7); default all")
    parser.add_argument("--negative-rate", type=float, default=0.05)
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument("--out", help="CSV of per-fold metrics")
    parser.add_argument("--lightgbm-params", help="JSON file of LightGBM parameters (e.g. from `tune`)")
    parser.set_defaults(run=run)
    register_more(sub)


def run_final_cmd(args: argparse.Namespace, settings: Settings) -> int:
    """
    Fit, score on the hold-out and register one model per target and horizon; print the verdicts.
    """
    import polars as pl  # noqa: PLC0415

    from firms_ua.ml.data import Subsample, Target  # noqa: PLC0415
    from firms_ua.ml.final import FinalSpec, run_final  # noqa: PLC0415

    params = json.loads(Path(args.params).read_text(encoding="utf-8")) if args.params else {}
    spec = FinalSpec(
        snapshot=args.snapshot,
        model=args.model,
        params=params,
        targets=[Target(t) for t in args.targets],
        horizons=args.horizons,
        sample=Subsample(negative_rate=args.negative_rate, seed=args.seed),
        promote=args.promote,
    )
    table = run_final(open_storage(settings.storage_root, "gold", settings.gcp_project), spec)
    with pl.Config(tbl_rows=20, tbl_cols=20, fmt_str_lengths=120):
        print(table)  # noqa: T201
    return 0


def run_tune_cmd(args: argparse.Namespace, settings: Settings) -> int:
    """
    Search LightGBM parameters on the last folds and write the best ones as JSON.
    """
    from firms_ua.ml.tune import TuneSpec, run_tuning  # noqa: PLC0415

    best = run_tuning(
        open_storage(settings.storage_root, "gold", settings.gcp_project),
        TuneSpec(snapshot=args.snapshot, target=args.target, trials=args.trials, seed=args.seed),
    )
    Path(args.out).write_text(json.dumps(best, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(best, indent=2))  # noqa: T201
    return 0


def run_report_cmd(args: argparse.Namespace, settings: Settings) -> int:  # noqa: ARG001  (same signature as every command)
    """
    Write the markdown report of a backtest CSV.
    """
    import polars as pl  # noqa: PLC0415

    from firms_ua.ml.report import backtest_report  # noqa: PLC0415

    Path(args.out).write_text(backtest_report(pl.read_csv(args.csv), args.snapshot), encoding="utf-8")
    return 0


def register_more(sub: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """
    Add `final`, `tune` and `backtest-report`.
    """
    final = sub.add_parser("final", help="fit, score on the hold-out and register the final models (needs the ml extra)")
    final.add_argument("--snapshot", required=True)
    final.add_argument("--model", default="lightgbm")
    final.add_argument("--params", help="JSON file of model parameters (e.g. from `tune`)")
    final.add_argument("--targets", nargs="+", default=["y_bin", "y_excess"], choices=["y_bin", "y_excess"])
    final.add_argument("--horizons", nargs="+", type=int, default=[1, 2, 3, 4, 5])
    final.add_argument("--negative-rate", type=float, default=0.05)
    final.add_argument("--seed", type=int, default=0)
    final.add_argument("--promote", action="store_true", help="give the champion alias to versions that pass the promotion rule")
    final.set_defaults(run=run_final_cmd)

    tune = sub.add_parser("tune", help="Optuna search of LightGBM parameters on the last folds (needs the ml extra)")
    tune.add_argument("--snapshot", required=True)
    tune.add_argument("--target", default="y_bin_h1")
    tune.add_argument("--trials", type=int, default=40)
    tune.add_argument("--seed", type=int, default=0)
    tune.add_argument("--out", default="best_params.json")
    tune.set_defaults(run=run_tune_cmd)

    report = sub.add_parser("backtest-report", help="markdown tables from a backtest CSV")
    report.add_argument("--csv", required=True)
    report.add_argument("--snapshot", required=True)
    report.add_argument("--out", required=True)
    report.set_defaults(run=run_report_cmd)
