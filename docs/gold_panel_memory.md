# Gold panel: the out-of-memory failure and its fix

The first gold feature snapshot (2026-12-02) could not be built on the Dagster VM: the `gold_features` step was killed by the
Linux OOM killer. This note records why, what changed (PR #17) and how it was verified.

## Symptom

- `firms_gold_snapshot_job` started `gold_features`; four minutes later the kernel killed the step process
  (`Out of memory: Killed process ... anon-rss:2248780kB`), before the first month was written.
- The VM is an `e2-medium` with 4 GB and no swap. The Dagster webserver, daemon and code servers already use about 1 GB.
- Under the memory pressure the daemon also crashed (`RuntimeError: release unlocked lock`) and the UI stopped answering.
  The run stayed in `STARTED` until it was terminated by hand.

## Cause

`panel.build_panel` builds the panel one forecast month at a time. For each month it made one **dense** frame: every
target cell x every day from the start of the longest lookback to the end of the longest horizon.

| Factor | Value |
|---|---|
| Target cells (H3 r6, `is_target`) | 17,210 |
| Days per month frame (365-day lookback + ~31 days + 5-day horizon) | ~400 |
| Rows in the dense frame | ~6.9 million |
| Columns after features (lags, rolling sums, neighbour counts, targets) | ~60 |

Polars computes every feature column over the whole frame (`.over("h3_r6")` window expressions) before the frame is cut
down to the month's ~31 days, and keeps intermediate copies while it does. One month peaked at **2.4 GB**.

The input was not the problem: `cell_day` is sparse (about 145 active cell-days per day, 291k rows since 2021-03), so
loading its whole history costs tens of MB.

## Fix

Every feature of a cell depends only on that cell's own history and on the counts of its neighbours. So the dense frame does
not have to hold all cells at once:

1. **Batches of target cells.** `build_panel` splits the sorted target cells into batches of `BATCH_CELLS` (1,024) and runs the
   dense frame -> features -> cut to the month pipeline per batch, then concatenates the month's rows. Peak memory now
   scales with the batch (~1,000 cells x ~400 days), not with the grid. Day-level features (coverage, satellite schedule,
   calendar) are computed once per month and joined to each batch.
2. **Neighbours from the target side.** Neighbour counts used to be computed for the whole grid by exploding each *active*
   cell's neighbour lists. Now each batch explodes its *own targets'* lists (`ring_1`, `ring_2`, `disk_4`) and joins them with
   the active cell-days. H3 rings are symmetric (b is in a's ring if and only if a is in b's), so the counts are the same,
   and a batch never computes counts for cells outside it. Only grid cells count as neighbours (buffer cells included), as
   before.

`batch_cells` is a keyword argument of `build_panel`; it changes memory use only, never the result.

## Verification

- **Same output.** A benchmark at production size (17,210 targets from an H3 disk, ~145 random active cell-days per day,
  2021-03 .. 2026-12) built July 2024 with the old and the new code: the two frames are identical (`DataFrame.equals`,
  530,131 rows x 52 columns).
- **Memory and time** for that month:

  | | Peak RSS | Time |
  |---|---|---|
  | Before | 2,449 MB | 6.9 s |
  | After | 941 MB (whole process, including building the test data) | 2.2 s |

- **Test.** `tests/gold/test_panel_snapshot.py::test_batch_size_does_not_change_the_panel` builds the same panel with
  batch sizes 1, 4 and "all cells" and requires identical frames, including cells whose neighbours fall into another batch.
- **Production run.** Snapshot `20261201-09a7617e` was built on the VM in 37 minutes: 58 forecast months (2022-03 .. 2026-12),
  29,515,150 rows, `panel_complete` and `no_leakage` passed, no OOM.

## Notes

- If the grid grows (a finer H3 resolution, a larger buffer) or features are added, lower `BATCH_CELLS` rather than resizing
  the VM: memory per batch is roughly `batch_cells x 400 days x columns x 8 bytes` plus Polars' intermediate copies.
- Any deploy restarts `dagster-daemon`, and runs live inside that service: a deploy during a snapshot build kills it
  (this happened once while the fix was rolled out, see `deploy.md`). Start long runs after the deploy of a merge has
  finished.
- The snapshot id used to be computed from the input *file names*, which change when a base partition or the grid is
  rebuilt, so the rerun after the deploy got a new id and rewrote every month, leaving the partial snapshot
  `20261201-873c4ead` (no `manifest.json`) behind. The id now hashes the input *content* (`snapshot.content_hash`), so a
  rerun reuses the snapshot and skips the months already written. Still filter by `snapshot` when reading `features`.
