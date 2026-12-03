"""
The `backtest` command: run the model ladder on the rolling-origin folds of a snapshot and log it to MLflow.

Needs the `ml` extra (`pip install -e .[ml]`); the ML libraries are imported only when the command runs, so the CLI
keeps working on machines without them (the Dagster VM).
"""

import argparse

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
    parser.set_defaults(run=run)
