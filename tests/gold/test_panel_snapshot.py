"""
Panel features and targets (zeros vs nulls, neighbours, leakage), snapshot ids and monthly checks.
"""

from datetime import date, timedelta

import h3.api.basic_int as h3
import polars as pl
import pytest
from gold_factory import CENTER, availability, cell_days, grid_frame, inputs

from firms_ua.common.errors import DataError
from firms_ua.datacatalog.gold import Features
from firms_ua.gold import panel, snapshot

D = date(2024, 7, 10)  # forecast made on the morning of 10 July from data up to 9 July
FIRST, LAST = D - timedelta(days=400), D + timedelta(days=10)
NEIGHBOUR = sorted(h3.grid_ring(CENTER, 1))[0]
FAR = sorted(h3.grid_ring(CENTER, 3))[0]  # in disk_4, not in ring_1 / ring_2


def row(frame: pl.DataFrame, cell: int = CENTER, day: date = D) -> dict[str, object]:
    """
    The panel row of a cell and forecast date.
    """
    return frame.filter((pl.col("h3_r6") == cell) & (pl.col("forecast_date") == day)).row(0, named=True)


@pytest.fixture
def worked_example() -> pl.DataFrame:
    """
    The plan's example: 7, 0, missing, 2, 31 detections on 10..14 July; activity on 9 July and 3 July.
    """
    grid = grid_frame([CENTER, NEIGHBOUR], buffer=[FAR])
    counts = {
        (CENTER, D): 7,
        (CENTER, D + timedelta(days=3)): 2,
        (CENTER, D + timedelta(days=4)): 31,
        (CENTER, D - timedelta(days=1)): (5, 2),  # 3 other, 2 static
        (CENTER, D - timedelta(days=7)): 1,
        (NEIGHBOUR, D - timedelta(days=1)): (4, 4),  # static only: invisible to neighbour features
        (FAR, D - timedelta(days=1)): 6,
        (CENTER, D + timedelta(days=2)): 99,  # on the missing day: ignored
    }
    avail = availability(FIRST, LAST, missing=[D + timedelta(days=2), D - timedelta(days=2)])
    return panel.build_panel(inputs(grid, cell_days(counts), avail), D, D + timedelta(days=1))


def test_targets_of_the_worked_example(worked_example: pl.DataFrame) -> None:
    """
    y_bin for h = 1..5 is 1, 0, null, 1, 1; y_count follows the counts.
    """
    r = row(worked_example)
    assert [r[f"y_bin_h{h}"] for h in range(1, 6)] == [True, False, None, True, True]
    assert [r[f"y_count_h{h}"] for h in range(1, 6)] == [7, 0, None, 2, 31]


def test_own_history_lags_and_windows(worked_example: pl.DataFrame) -> None:
    """
    Lag 1 is D-1; the missing day D-2 is a null lag; windows skip it; days since activity counts to D-1.
    """
    r = row(worked_example)
    assert (r["y_bin_lag1"], r["n_other_lag1"]) == (1.0, 3.0)
    assert (r["y_bin_lag2"], r["n_other_lag2"]) == (None, None)
    assert (r["y_bin_lag3"], r["y_bin_lag7"]) == (0.0, 1.0)
    assert (r["n_other_sum7"], r["active_days7"]) == (4.0, 2.0)
    assert r["days_since_active"] == 0.0
    nxt = row(worked_example, day=D + timedelta(days=1))
    assert nxt["days_since_active"] == 0.0  # active on D (= its D-1)
    assert row(worked_example, cell=NEIGHBOUR)["y_bin_lag1"] == 1.0  # static detections still count in its own target
    assert r["n_static_lag1"] == 2.0


def test_neighbours_use_non_static_detections_only(worked_example: pl.DataFrame) -> None:
    """
    The static-only neighbour adds nothing; the buffer cell 3 rings away counts in disk_4 only.
    """
    r = row(worked_example)
    assert (r["ring1_active_lag1"], r["ring1_n_other_lag1"]) == (0.0, 0.0)
    assert (r["ring2_active_lag1"], r["disk4_active_lag1"], r["disk4_n_other_lag1"]) == (0.0, 1.0, 6.0)
    # The neighbour sees the center (3 other detections) in its ring_1; the center is not its own neighbour in disk_4.
    n = row(worked_example, cell=NEIGHBOUR)
    assert (n["ring1_active_lag1"], n["ring1_n_other_lag1"]) == (1.0, 3.0)


def test_day_features(worked_example: pl.DataFrame) -> None:
    """
    Coverage of D-1 and the schedule of target days; calendar of D (a Wednesday).
    """
    r = row(worked_example)
    assert r["n_sat_available_lag1"] == 3.0
    assert [r[f"n_sat_scheduled_h{h}"] for h in range(1, 6)] == [3.0] * 5
    assert r["day_of_week"] == 3.0


def test_only_target_cells_get_rows(worked_example: pl.DataFrame) -> None:
    """
    Buffer cells appear as neighbours, never as rows; the frame matches the table's columns.
    """
    assert set(worked_example["h3_r6"].to_list()) == {CENTER, NEIGHBOUR}
    Features.check(snapshot.with_partitions(worked_example, "s"))


def test_features_of_d_do_not_change_when_later_days_change() -> None:
    """
    Perturbing any day >= D leaves the features of D unchanged (targets may change).
    """
    grid = grid_frame([CENTER, NEIGHBOUR], buffer=[FAR])
    base = {(CENTER, D - timedelta(days=3)): 2, (NEIGHBOUR, D - timedelta(days=1)): 1}
    later = {**base, (CENTER, D): 9, (FAR, D): 5, (NEIGHBOUR, D + timedelta(days=1)): 3}
    avail = availability(FIRST, LAST)
    a = panel.build_panel(inputs(grid, cell_days(base), avail), D, D)
    b = panel.build_panel(inputs(grid, cell_days(later), availability(FIRST, LAST, missing=[D + timedelta(days=3)])), D, D)
    assert a.select(*panel.KEYS, *panel.FEATURES).equals(b.select(*panel.KEYS, *panel.FEATURES))
    assert not a.select(panel.TARGETS).equals(b.select(panel.TARGETS))
    full = inputs(grid, cell_days(later), avail)
    assert snapshot.leakage_probe(full, panel.build_panel(full, D, D), D) == []


def test_days_without_coverage_are_null_targets() -> None:
    """
    Target days after the last coverage day are null, not zero.
    """
    grid = grid_frame([CENTER])
    out = panel.build_panel(inputs(grid, cell_days({}), availability(FIRST, D)), D, D)
    r = row(out)
    assert [r[f"y_bin_h{h}"] for h in range(1, 6)] == [False, None, None, None, None]
    assert r["days_since_active"] == panel.DAYS_SINCE_CAP


def test_require_contiguous() -> None:
    """
    A coverage day that was never built fails the build.
    """
    avail = availability(FIRST, LAST).filter(pl.col("acq_date_kyiv") != D)
    with pytest.raises(DataError, match="lacks 1 days"):
        panel.require_contiguous(avail, FIRST, LAST)
    panel.require_contiguous(avail, FIRST, D - timedelta(days=1))


def test_snapshot_id_is_stable_and_sensitive() -> None:
    """
    Same inputs give the same id; a config, input content or code change gives another.
    """
    cfg = snapshot.panel_config(["noaa20", "snpp"], "v1", 30.0, "pooled-test")
    hashes = {"cell_day": "aa", "satellite_day_coverage": "bb"}
    first = snapshot.snapshot_id(cfg, hashes, "0.1.0+abc", D)
    assert first == snapshot.snapshot_id(cfg, dict(reversed(hashes.items())), "0.1.0+abc", D)
    assert first.startswith("20240710-")
    assert first != snapshot.snapshot_id({**cfg, "gap_threshold": 40}, hashes, "0.1.0+abc", D)
    assert first != snapshot.snapshot_id(cfg, {**hashes, "cell_day": "ab"}, "0.1.0+abc", D)
    assert first != snapshot.snapshot_id(cfg, hashes, "0.1.0+def", D)


def test_content_hash_ignores_layout_and_lineage() -> None:
    """
    Row order, column order and the run that wrote the rows do not change the hash; a changed count does.
    """
    rows = cell_days({(CENTER, D): 3, (NEIGHBOUR, D): 1, (CENTER, D + timedelta(days=1)): 2})
    key = ["acq_date_kyiv", "h3_r6"]
    base = snapshot.content_hash(rows, key=key, exclude=["run_id"])
    shuffled = rows.reverse().select(reversed(rows.columns)).with_columns(pl.lit("another run").alias("run_id"))
    assert snapshot.content_hash(shuffled, key=key, exclude=["run_id"]) == base
    changed = rows.with_columns(pl.when(pl.col("h3_r6") == NEIGHBOUR).then(2).otherwise(pl.col("n_other")).alias("n_other"))
    assert snapshot.content_hash(changed, key=key, exclude=["run_id"]) != base


def test_months_split() -> None:
    """
    A range splits into calendar months, December included.
    """
    assert snapshot.months(date(2024, 11, 20), date(2025, 1, 3)) == [
        (date(2024, 11, 20), date(2024, 11, 30)),
        (date(2024, 12, 1), date(2024, 12, 31)),
        (date(2025, 1, 1), date(2025, 1, 3)),
    ]


def test_check_month(worked_example: pl.DataFrame) -> None:
    """
    The example passes; a lost row and a null target on a covered day are reported.
    """
    missing = {D + timedelta(days=2), D - timedelta(days=2)}
    last = D + timedelta(days=1)
    assert snapshot.check_month(worked_example, 2, D, last, missing, LAST) == []
    broken = worked_example.slice(1).with_columns(pl.lit(None, dtype=pl.Boolean).alias("y_bin_h1"))
    problems = snapshot.check_month(broken, 2, D, last, missing, LAST)
    assert any("rows, expected" in p for p in problems)
    assert any("y_bin_h1" in p for p in problems)


def test_month_and_single_day_builds_agree_with_old_activity() -> None:
    """
    Activity that only a month build's longer frame can see must not make it differ from the probe's one-day build.
    """
    grid = grid_frame([CENTER])
    full = inputs(grid, cell_days({(CENTER, D - timedelta(days=380)): 1}), availability(FIRST, LAST))
    month = panel.build_panel(full, D - timedelta(days=30), D)
    assert snapshot.leakage_probe(full, month, D) == []
    assert row(month, day=D - timedelta(days=30))["days_since_active"] == 349.0
    assert row(month)["days_since_active"] == panel.DAYS_SINCE_CAP


def test_batch_size_does_not_change_the_panel() -> None:
    """
    Cells built in different batches still see each other as neighbours, and their rows are the same as in one batch.
    """
    targets = sorted(h3.grid_disk(CENTER, 2))
    grid = grid_frame(targets, buffer=[FAR])
    counts = {
        (targets[0], D - timedelta(days=1)): (5, 2),
        (targets[3], D - timedelta(days=2)): 3,
        (targets[-1], D + timedelta(days=1)): 4,
        (FAR, D - timedelta(days=1)): 6,
        (CENTER, D - timedelta(days=30)): 1,
    }
    full = inputs(grid, cell_days(counts), availability(FIRST, LAST, missing=[D - timedelta(days=3)]))
    one_batch = panel.build_panel(full, D - timedelta(days=5), D + timedelta(days=1))
    for batch_cells in (1, 4):
        assert panel.build_panel(full, D - timedelta(days=5), D + timedelta(days=1), batch_cells=batch_cells).equals(one_batch)
