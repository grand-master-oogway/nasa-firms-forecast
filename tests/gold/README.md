# tests/gold

Unit tests of the pure gold transforms (`src/firms_ua/gold/`): grid and land file, coverage classes, Kyiv-day
aggregation, panel features and targets (including the leakage probe and the plan's worked example), snapshot ids.
`gold_factory.py` builds small inputs inline: real H3 r6 cells around Kyiv, coverage and cell-day rows. End-to-end runs
of the gold assets are in `tests/orchestration/test_gold_assets.py`.
