# Soak5 ≥$5k critical field analysis (2026-12-04)

**Cohort:** featuring-audit 1h window `19:12:16Z–20:12:15Z`, `notional≥5000`, `feature_version=b.v9`, **n=177**.  
**Method:** `build_core_producer_result` recompute from current arms/dimensions (not stored `live_as_of`).  
**Artifacts:** `/tmp/soak5_ge5k_critical.json`, canvas `soak5-ge5k-critical`.

## Overall verdict

Pipeline collection + POA clocks + most `b.v9` honesty are working. **Do not** treat stored tip `live_as_of` as analysis-ready. On recompute, one **wiring consistency** bug and a few value/honesty residuals remain.

## Critical

### 1. Trade `miss` + `proxy_funding` `hit` → Core still emits funder (11 rows)

`core_snapshot_build._wallet_funding_result` sets:

- `funding_lookup_status` from **trade** when present (including `"miss"`)
- `funding_payload` from **latest** `proxy_funding` row

So Core can echo `funding_lookup_status=miss` while `first_funder` / deposits / ratio come from a later wallet-level **hit**. Observed 11/177; samples share funder `0xc417fd8e…`. Honesty stamps those funder fields `ok` because values are non-null.

**Impact:** Primary studies that filter `funding_lookup_status=miss` can still ingest funder features. Status and payload disagree.

### 2. Stored `live_as_of` is stale vs arms (analysis process)

All 329 `b.v9` rows are `live_as_of` only. Tip freeze precedes arm completion → fund/hydrate echo mismatches on stored payloads. Rematerialize/`fully_enriched` (or recompute) required before field critique of stored rows.

## Warning

| Finding | n / note |
| --- | --- |
| Funding `hit` with empty inbound (no block/tx) stamped clock `ok` | 1 (`8ae0e6b3…`) — should not be sparse-`ok` |
| `funding_to_notional_ratio` &gt; 100 | 5; max ≈ **1.63e8** (tiny deposit) |
| `event_concentration` `ok`+null | 54; unlike category, missing event key still `ok`. Among fills, p50=0 |

## Expected / OK on recompute

- Identity / route / category: explained reasons (no fake-`ok`)
- Clocks: **46/177** `first_funded_at` (26%); POA path live
- Lifetime: **53/177** matches hydrate hits; wins≤resolved; markets≤trades
- BUY proxy + payoff≈1/prob; vol 1h≤24h; same-side 5m≤30m≤2h
- Cluster: 0 exact → 0 cluster id; inexact → `exact_funding_required`
- `price_before_24h`: **12/177 (6.8%)** non-zero after 48h lookback (still sparse)
- Size ratios on this ≥$5k set: median p50≈0.95; vol share max≈2.3 (no absurd &gt;10)

## Smells counter (recompute)

| Smell | Count |
| --- | --- |
| `funder_without_hit` | 11 |
| `funding_ratio_gt_100` | 5 |
| `fund_hit_clock_null_ok` | 1 |

## Follow-ups

1. **FIXED (`b.v10`):** status/payload binding — trade arm status gates whether `proxy_funding` / wallet hydrate payloads attach (`_funding_arm_binds_payload` / `_hydrate_arm_binds_payload`). Trade `miss` no longer emits a later wallet-level hit funder.
2. **FIXED (`b.v11`):** Empty Transfer `hit` without inbound evidence → `funding_hit_no_evidence` (not clock `ok`).
3. **FIXED (`b.v11`):** `event_concentration` emits `event_key_missing` when subject event id absent (mirrors category).
4. **FIXED (`b.v13`):** `fully_enriched` now materializes after the full enrichment arm pass (receipt freezes immutable `live_as_of` only). Confirm on next soak that featured `b.v13` rows have `fully_enriched` Core matching completed funding/hydrate arms.
