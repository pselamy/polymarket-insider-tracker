# Useful fixture receipt — 2026-12-17

- Command: `.venv/bin/python -m pytest tests/ingestor/test_useful_*.py -q`
- Result: **29 passed**
- Scope: matrix exact cover; sibling payload merge; readiness gates; clocks; market counts; tape peers; lifetime/wash/λ/funding producers; fingerprint-once
- Complexipy: Useful modules ≤5 (spot check via `.venv/bin/complexipy … --max-complexity-allowed 5`)
- Disposable DB spot-check: latch script present (`scripts/useful_fp_wash_spotcheck.py`); live scratch run deferred until disposable DB available
