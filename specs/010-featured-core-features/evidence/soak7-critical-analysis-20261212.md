# Soak7 critical field analysis (2026-12-12)

**Cohort:** featuring-audit ~2h `20:28:58Z`→`22:33:37Z`, eligible + `receipt∈{ok,partial}`, stored **`fully_enriched` / `b.v14`**, **n=312** (175 ≥$5k, 137 in $3k–$5k).  
**Method:** critique stored post-arm Core only (S-016 passed); do **not** use tip `live_as_of` for arm fields.  
**Machine receipt:** [`soak7-critical-analysis-20261212T223934Z.json`](./soak7-critical-analysis-20261212T223934Z.json)  
**Companion soak summary:** [`soak7-2h-20261212.md`](./soak7-2h-20261212.md)

## Overall verdict

Soak7 is a **real honesty / wiring upgrade** vs soak6: 100% tape fingerprints, 100% eligible enrichment, prior-print nulls are named (`prior_print_absent`), funding miss/partial reasons are granular, `proposal_pending` can be true, and formula invariants hold (0 mismatches on drift / size-vs-vol / ratio / max-profit / lifetime mono / arm echo / live↔FE tape drift).

Be critical anyway: green checklist items do **not** make Core analysis-dense. The remaining problems are (1) **stale arm-reuse** still poisoning a minority of FE rows (`lifetime_is_first_trade` null+`ok`, protocol funders), (2) **`price_before_24h` still ~3%** because fingerprinted history before the soak is only a short Dec-11 quick run, not a full day of tape, and (3) **`size_vs_volume_24h` extremes** got *worse* after FP coverage (35 rows >10, max ≈1021) — thin markets and/or weak-FP under-counting are now visible instead of empty.

---

## Critical

### 1. Stale hydrate reuse still stamps `lifetime_is_first_trade` null + `ok` (32/113 hits)

| Hydrate hit outcome | n |
| --- | ---: |
| `lifetime_is_first_trade=False` | 81 |
| `lifetime_is_first_trade=True` | **0** |
| `lifetime_is_first_trade=null` + `ok` | **32** |
| `lifetime_trades` filled on hits | 113/113 |

New `wallets` rows written during the soak: **0 hit+null**. The 32 bad FE rows all reuse Dec 3–5 wallet dims that predate the Fix-2 write path. `_stamp_lifetime` still treats hydrate `hit` as enough for `ok` even when the flag is missing.

**Impact:** Same honesty class as soak6 S-020 for ~28% of hydrate hits. Logged as **S-027** (force upgrade / refuse reuse when hit lacks the flag). Also: **zero `True` first-trade wallets** in this cohort — either none were truly first fills ≥$3k, or first-trade wallets stay `partial`/unenriched. Worth watching next soak.

### 2. Stale funding reuse still emits Polymarket protocol funders (8 FE rows)

| Funding hit detail | n |
| --- | ---: |
| funding `hit` | 15 |
| with `first_funder` | 8 |
| of which protocol (`0xc417…` / `0x4d97…`) | **7** |
| `funding_hit_no_evidence` (hit+null funder) | 7 |
| `first_funding_exact=true` | **0** |

New `proxy_funding` rows during soak: **283 written, 0 protocol first_funders**. The 8 FE protocol appearances are all **pre-soak dim reuse** (Dec 4–5 `known_at`). Filter works on new scans; reuse bypasses it.

**Impact:** Any study using `first_funder` / cluster inputs on reused dims still sees settlement/CTF payouts as “funding.” Logged as **S-028**. External funding surface is now *honestly sparse*: only **1** non-protocol first_funder in the whole FE cohort (`0x1184…`).

### 3. `price_before_24h` still nearly empty (9/312 = 2.9%) — different root cause than soak6

| Lag | non-null | null reason |
| --- | ---: | --- |
| `price_before_1m` | **310 (99.4%)** | `prior_print_absent`×2 |
| `price_before_1h` | 141 (45.2%) | `prior_print_absent`×171 |
| `price_before_24h` | **9 (2.9%)** | `prior_print_absent`×303 |
| `price_drift_1h` | 141 (45.2%) | follows 1h |

Fingerprint reality:

| Scope | with FP / n | rate |
| --- | ---: | ---: |
| Soak tape | 273,700 / 273,700 | **100%** |
| Pre-mark 24h in scratch | only Dec-11 quick-run **4,383** fingerprinted rows; **0** trades in the immediately preceding 24h window besides that island | — |
| FE tokens with FP prior ≥24h earlier | **9 / 312** | matches fill exactly |

Soak6’s root cause (FP island on featured-only legs) is **fixed**. Soak7’s remaining emptiness is **insufficient aged fingerprinted history** in this scratch DB: Fix-1 only landed recently, so a 2h soak cannot invent 24h of priors. Honesty is correct (`prior_print_absent`, not fake `ok`).

**Impact:** Long-horizon price features still unusable for primary studies until scratch accumulates ≥24h of continuous fingerprinted tape (or historical weak-FP backfill).

---

## Warning

| Finding | n / note |
| --- | --- |
| **`size_vs_volume_24h` extremes** | **35 > 10**, **12 > 100**, max ≈ **1021**; p50≈0.22. Volume now fills 99% (vs soak6 ~60%), so thin markets / weak-FP under-counts are *visible*. 17 rows have `volume_24h_rebuilt < $100`. |
| **`funding_to_notional_ratio` > 100** | **3 / 8** non-null; max ≈ **372** (similar to soak6). Tiny recent external deposit vs large trade. |
| **`secs_funding_to_first_bet` 100% negative** | **6 / 6** populated (min ≈ −350 days). Expected while `first_funding_exact=false` and lookback funding ≠ true genesis. |
| **`lifetime_is_first_trade` null+`ok`** | **32** — S-027 reuse (Critical #1) |
| **Protocol funders on FE** | **7 first / 8 last** — S-028 reuse (Critical #2) |
| **`event_concentration` ok+null** | **37** — sparse `ok` when event key present but no prior archive fills (contracted) |
| **`avg_entry_price` ok+null** | **33** — **all SELLs** (inventory path); not a bug |
| Burst fields ok+null (`burst_id` / originator / secs) | **10** — sparse burst contract |
| Volume / size-ratio ok+null | **3** — empty-window sparse |
| **`secs_to_deadline` negative** | **144 / 312 (46%)** — contracted (`end_date − trade_ts`); noisier than soak6’s 23% |
| Hydrate `partial` still dominant | **171 / 312 (55%)** — pages=25 helps some wallets; heavy wallets still truncate |
| Funding `miss` dominant after protocol filter | **256 / 312 (82%)** — expected if most “funding” was CTF/settlement payouts; external funding evidence is now rare |
| Top wallets inflate cohort | 1 wallet alone = **20 / 312** rows; 187 unique txs / 146 wallets / 80 markets |
| `could_outcome_be_knowable=true` | **312 / 312** — featuring gate (`private_edge_possible`), not classifier stuck-on |
| `is_burst_originator=False` | **302 / 302** non-null — featured legs are rarely the first print in the burst |

---

## Expected / OK on this surface

- **S-016:** 312/312 both snapshots; arm echo 0 mismatches; live↔FE tape drift **0** on all checked keys  
- **S-017 / S-018 / S-021 / S-022 / S-023 / S-024 / S-025:** confirmed as in soak summary  
- **Formula invariants:** 0 violations (drift, size-vs-vol identity, funding ratio, max-profit, wins≤resolved≤trades, markets≤trades, vol 1h≤24h, same-side mono)  
- **BUY proxy:** 48/48 SELLs → `buy_side_exposure_proxy`  
- **Bind honesty:** 0 funder-without-hit; 0 lifetime-without-hydrate-hit  
- **Category / identity / route:** still explained `*_not_produced` / `category_key_missing` (deferred population)  
- **Cluster fields:** still gated (`exact_funding_required` / miss / partial) — 0 exact edges  
- **`proposal_pending`:** 3 True / 309 False — wiring fixed; rarity is market-state, not a stuck False  

---

## Field fill scoreboard (selected)

| Field | fill% | Dominant null / note |
| --- | ---: | --- |
| `price_before_1m` | 99.4 | honesty OK |
| `volume_24h_rebuilt` | 99.0 | extremes in ratio |
| `price_before_1h` / drift | 45.2 | `prior_print_absent` |
| `lifetime_trades` (hits only) | 36.2 overall / 100 on hits | hydrate partial 55% |
| `lifetime_is_first_trade` | 26.0 | **32 hit null+ok (S-027)** |
| `funding_source` | 17.9 | miss→`funding_lookup_miss` |
| `first_funder` | 2.6 | mostly protocol reuse |
| `price_before_24h` | 2.9 | aged FP history thin |
| `category_concentration` | 0 | `category_key_missing` |
| `owner_address` / `wallet_type` / `wallet_created_at` | 0 | `identity_not_produced` |
| `funding_route` / cluster ids | 0 | not produced / exact gated |

---

## Smells counter (stored FE, n=312)

| Smell | Count |
| --- | ---: |
| `price_before_24h` prior_print_absent | 303 |
| funding miss (`funding_lookup_miss`) | 256 |
| hydrate partial | 171 |
| `price_before_1h` / drift prior_print_absent | 171 |
| `secs_to_deadline` negative | 144 |
| `size_vs_volume_24h` > 10 | 35 |
| `lifetime_is_first_trade` hit null+`ok` | 32 |
| `event_concentration` ok+null | 37 |
| `avg_entry_price` ok+null (SELL) | 33 |
| protocol funder on FE | 7–8 |
| `funding_ratio_gt_100` | 3 |
| funder_without_hit / formula / live↔FE drift | **0** |

---

## Follow-ups (priority)

1. **S-027 — FIXED (confirm next run):** outer hydrate reuse refuses `hit` + null `lifetime_is_first_trade`. Confirm 0 FE hit+null+`ok` after re-enrich/soak.  
2. **S-028 — FIXED (confirm next run):** outer + inner funding reuse refuse protocol funders. Confirm 0 FE protocol `first_funder`/`last_funder` after re-enrich/soak.  
3. **Accumulate ≥24h continuous fingerprinted tape** (or weak-FP backfill) before treating `price_before_24h` as a primary feature.  
4. **Investigate `size_vs_volume_24h` >10 / >100** on thin markets after FP coverage — decide whether weak-FP collisions, match-once volume, or genuine thin books explain max≈1021.  
5. Deferred unchanged: D-001 external-funding rarity after protocol filter, D-002 creation/exact/cluster, D-006 identity/route/category population.

---

## What is *not* wrong (avoid false fires)

- `could_outcome_be_knowable=true` on all 312 — featuring gate, not stuck classifier.  
- `avg_entry_price` null on SELLs with `ok` — inventory contract.  
- Burst / same-side zeros with `ok` — §5/§6 sparse contract.  
- Negative `secs_funding_to_first_bet` under inexact lookback funding — expected until genesis/exact.  
- Funding hit-rate collapse vs soak6 — intentional after excluding CTF/settlement payouts; do not read as RPC regression.  
- Live≠FE funding/hydrate on tip rows — tip immutability.  
- Enrichment 100% — S-023 fixed; do not re-open “40% not_attempted” from soak6.
