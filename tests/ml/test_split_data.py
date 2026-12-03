"""
Time splits and the training subsample.
"""

from datetime import date, timedelta

import numpy as np
import polars as pl

from firms_ua.ml import data, split


def test_folds_are_purged_contiguous_and_inside_development() -> None:
    """
    Eight quarterly folds, each validated 5 days after its cut-off, back to back, ending at the development end.
    """
    folds = split.rolling_folds()
    assert len(folds) == split.N_FOLDS
    assert folds[0].train_last == date(2024, 5, 31)
    assert folds[0].valid_first == date(2024, 6, 5)
    for fold in folds:
        assert not split.overlaps(fold)
        assert fold.valid_first - fold.train_last == timedelta(days=split.PURGE_DAYS + 1)
        assert fold.valid_last <= split.DEV_LAST
    for a, b in zip(folds, folds[1:], strict=False):
        assert b.valid_first == a.valid_last + timedelta(days=1)
    assert folds[-1].valid_last == split.DEV_LAST


def test_holdout_is_purged_from_development() -> None:
    """
    The final model trains to the last cut-off, and the hold-out starts after the purge.
    """
    calibration, holdout = split.final_split()
    assert calibration.train_last == split.rolling_folds()[-1].train_last
    assert holdout.valid_first - calibration.valid_last == timedelta(days=split.PURGE_DAYS + 1)


def test_row_uniform_is_deterministic_order_free_and_uniform() -> None:
    """
    The draw depends on the key and seed only, not on row order, and is uniform.
    """
    cells = np.arange(1, 200_001, dtype=np.uint64) * np.uint64(7919)
    days = np.arange(200_000) % 1500
    u = data.row_uniform(cells, days, seed=3)
    assert ((u >= 0) & (u < 1)).all()
    assert abs(u.mean() - 0.5) < 0.01
    order = np.random.default_rng(0).permutation(cells.size)
    assert np.array_equal(data.row_uniform(cells[order], days[order], seed=3), u[order])
    assert not np.array_equal(data.row_uniform(cells, days, seed=4), u)


def test_select_target_keeps_all_positives_and_sampled_negatives() -> None:
    """
    Positives stay, negatives stay only below the rate, null targets go.
    """
    frame = pl.DataFrame(
        {
            "y_bin_h1": [True, False, False, None, False, True],
            "y_bin_h2": [False, True, False, False, False, False],
            "_u": [0.9, 0.9, 0.01, 0.01, 0.5, 0.0],
        }
    )
    sample = data.Subsample(negative_rate=0.05)
    out = data.select_target(frame, "y_bin_h1", sample)
    assert out["_u"].to_list() == [0.9, 0.01, 0.0]  # positives, plus the negative drawn below 5%; null target dropped
    assert data.select_target(frame, "y_bin_h1").height == 5


def test_months_between() -> None:
    """
    Month partitions across a year boundary.
    """
    assert data.months_between(date(2025, 11, 20), date(2026, 2, 1)) == ["2025-11", "2025-12", "2026-01", "2026-02"]
