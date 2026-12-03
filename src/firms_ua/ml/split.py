"""
Time splits by forecast date (Kyiv days): rolling-origin folds over the development period, a purge gap, a hold-out.

A training row of forecast date D has targets up to D + 4 (horizon 5). So after the last training date T, the days
T+1..T+4 are purged: no row there is used, and validation starts at T+5. The same gap separates the development period
from the hold-out. The hold-out is used once, for the final check, never for tuning.
"""

from dataclasses import dataclass
from datetime import date, timedelta
from typing import Final

from firms_ua.datacatalog.gold import HORIZONS
from firms_ua.gold.panel import FIRST_FORECAST_DATE

PURGE_DAYS: Final = max(HORIZONS) - 1
DEV_FIRST: Final = FIRST_FORECAST_DATE
HOLDOUT_FIRST: Final = date(2026, 6, 1)
DEV_LAST: Final = HOLDOUT_FIRST - timedelta(days=PURGE_DAYS + 1)
FIRST_CUTOFF: Final = date(2024, 5, 31)
N_FOLDS: Final = 8
FOLD_MONTHS: Final = 3


@dataclass(frozen=True, slots=True, kw_only=True)
class Fold:
    """
    One rolling-origin fold: train on `[train_first, train_last]`, validate on `[valid_first, valid_last]`.
    """

    name: str
    train_first: date
    train_last: date
    valid_first: date
    valid_last: date


def month_end(year: int, month: int) -> date:
    """
    Return the last day of a month.
    """
    nxt = date(year + month // 12, month % 12 + 1, 1)
    return nxt - timedelta(days=1)


def add_months(day: date, months: int) -> date:
    """
    Return the month end `months` after the month of `day` (`day` is a month end).
    """
    index = day.year * 12 + day.month - 1 + months
    return month_end(index // 12, index % 12 + 1)


def rolling_folds(
    first_cutoff: date = FIRST_CUTOFF, n_folds: int = N_FOLDS, months: int = FOLD_MONTHS, last: date = DEV_LAST
) -> list[Fold]:
    """
    Return expanding-window folds with cut-offs every `months` months from `first_cutoff`.

    Each validation window starts `PURGE_DAYS + 1` days after its cut-off, runs `months` months and is clipped at `last`.
    """
    folds = []
    for i in range(n_folds):
        cutoff = add_months(first_cutoff, i * months)
        valid_first = cutoff + timedelta(days=PURGE_DAYS + 1)
        valid_last = min(add_months(cutoff, months) + timedelta(days=PURGE_DAYS), last)
        if valid_first > last:
            break
        folds.append(Fold(name=f"f{i}", train_first=DEV_FIRST, train_last=cutoff, valid_first=valid_first, valid_last=valid_last))
    return folds


def final_split(cutoff: date | None = None) -> tuple[Fold, Fold]:
    """
    Return the final model's split: (train + calibration window, hold-out).

    The model trains up to the last fold's cut-off; the calibration window runs from the purge to `DEV_LAST`. The
    hold-out starts at `HOLDOUT_FIRST` and has no end (`date.max`): it takes what the snapshot has.
    """
    last_cutoff = cutoff or rolling_folds()[-1].train_last
    calibration = Fold(
        name="final",
        train_first=DEV_FIRST,
        train_last=last_cutoff,
        valid_first=last_cutoff + timedelta(days=PURGE_DAYS + 1),
        valid_last=DEV_LAST,
    )
    holdout = Fold(name="holdout", train_first=DEV_FIRST, train_last=DEV_LAST, valid_first=HOLDOUT_FIRST, valid_last=date.max)
    return calibration, holdout


def overlaps(fold: Fold) -> bool:
    """
    Return whether training targets could reach the validation window (true would be a leak).
    """
    return fold.train_last + timedelta(days=PURGE_DAYS) >= fold.valid_first
