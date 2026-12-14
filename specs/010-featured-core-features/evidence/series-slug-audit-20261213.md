# T046 / CV-023 — FE `series_slug` vs Gamma (2026-12-13)

**Question:** Is `category_concentration` 0% because we drop Gamma `seriesSlug`, or because Gamma has none?

**Method:** Distinct FE `b.v14` `fully_enriched` `(condition_id, trade_ts)` joined to as-of `markets` row; inspect stored `raw_market_json`.

## Pass 1 (top-level only — incorrect disposition)

| Check | n |
| --- | ---: |
| FE market stamps | 723 |
| `markets.series_slug` non-null | **0** |
| `raw_market_json` has key `seriesSlug` (top-level) | **0** |
| `raw_market_json.category` nonempty | **0** |

Early disposition treated this as “Gamma has none.” **Superseded below.**

## Pass 2 (nested Gamma paths)

Gamma markets commonly nest series under `events[0]`:

| Nested path | FE markets with nonempty value (scratch sample) |
| --- | ---: |
| `events[0].seriesSlug` | **305 / 341** |
| `events[0].series[0].slug` | present on a subset of the same cohort |
| top-level `seriesSlug` | **0** |

**Root cause:** warm copied only top-level `seriesSlug` / `series_slug` (`workers.py`). Nested series was present in stored raw JSON and never extracted → `markets.series_slug` stayed null → `category_concentration` stayed `category_key_missing`.

## Fix landed

1. **`gamma_series_slug`** — top-level, then `events[0].seriesSlug`, then `events[0].series[0].slug` (`gamma_market_fields.py`; warm uses it).
2. **Scratch backfill** — `scripts/backfill_series_slug_from_raw.py` **in-place** UPDATEs rows whose own `raw_market_json` already had nested series (so as-of-at-`trade_ts` joins see it). `--append` is tip-only and does **not** fix historical Core.
3. **Core rebuild** after in-place backfill.

## Live proof (featuring_audit_scratch, 2026-12-13)

| Metric | Before | After in-place + rebuild |
| --- | ---: | ---: |
| FE as-of rows with nested series still null in DB | 821 | **0** |
| `markets_with_series_slug_pct` (fill receipt) | 0.0 | **91.0** |
| `category_concentration` fill% | 0.0 | **56.7** (remainder: no series key or sparse prior share) |
| Receipt | — | [`core-field-fill-presoak-20261213-20261213T212413Z.json`](./core-field-fill-presoak-20261213-20261213T212413Z.json) |

## Disposition

**Ingestion extraction bug (nested path), not “Gamma empty.”** CV-023 step 1 closed by nested extract + in-place backfill. Step 2 (knowability/tag fallback for true one-offs with no series) remains deferred.
