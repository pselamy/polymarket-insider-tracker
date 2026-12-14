# Soak6 critical field analysis (2026-12-05)

**Cohort:** featuring-audit 1h `16:57:28Z`→`17:57:41Z`, eligible + `receipt∈{ok,partial}`, stored **`fully_enriched` / `b.v13`**, **n=238** (134 ≥$5k, 104 in $3k–$5k).  
**Method:** critique stored post-arm Core (S-016 passed); do **not** use tip `live_as_of` for arm fields.  
**Machine receipt:** [`soak6-critical-analysis-20261205T175741Z.json`](./soak6-critical-analysis-20261205T175741Z.json)  
**Companion soak summary:** [`soak6-1h-20261205.md`](./soak6-1h-20261205.md)

## Overall verdict

Wiring that soak5 lacked is healthy: **both** snapshots, arm echo match, no trade-miss→funder leak, hydrate hit⇒lifetime counts, clocks honest on empty hits.  
What looks “broken” on fill rates is mostly **two systemic gaps**: (1) **fingerprint coverage ~0.16%** of tape so lag price-before beyond the featured micro-cluster is definitionally empty; (2) several fields still stamp **`ok`+null** where the producer never supplied a value (`lifetime_is_first_trade`, `funding_source` on miss, `price_before_*` on b.v13 — latter fixed in `b.v14`).

Be critical: a green S-016 does **not** mean Core is analysis-dense.

---

## Critical

### 1. `price_before_24h` = **0/238** — root cause is fingerprint gating, not “young markets”

| Lag | non-null | status on null (b.v13) |
| --- | ---: | --- |
| `price_before_1m` | 126 (52.9%) | `ok` |
| `price_before_1h` | 34 (14.3%) | `ok` |
| `price_before_24h` | **0 (0%)** | `ok` |
| `price_drift_1h` | 34 (14.3%) | follows 1h |

Scratch **does** have older same-token prints: 93/238 tokens have a print at/before `trade_ts−24h` inside the 48h lookback. But the producer loads priors with:

`condition_id` match ∧ `fill_fingerprint IS NOT NULL` ∧ `< trade_ts` ∧ `≥ trade_ts−48h`.

Under that filter: **`cond_fp_has_24h_prior = 0`**, **`token_fp_has_24h_prior = 0`**.

Fingerprint reality this soak:

| Scope | with FP | n | rate |
| --- | ---: | ---: | ---: |
| All trades `observed_at≥mark` | 315 | 200,525 | **0.16%** |
| Eligible | 238 | 399 | 59.6% (enriched legs) |
| Age buckets (7d window) | — | — | **~99–99.9% null FP** |

So lag prices only see **other fingerprinted (mostly featured) fills** on the same condition. That yields some 1m/1h hits when featured activity clusters, and **never** a 24h prior. Soak5’s ~6.8% `price_before_24h` on recompute was already sparse; soak6 stored Core is worse because the featured-only FP island has almost no 24h depth.

**Impact:** Any study using `price_before_24h` / long drift on featured Core is empty. Status `ok` on b.v13 lied about sparseness (**S-017 → fixed `b.v14` `prior_print_absent`**). Underlying coverage still needs FP backfill or an honest weak-print path.

### 2. `lifetime_is_first_trade` never populated (89/89 hydrate hits = null + `ok`)

Hydrate `hit` correctly fills `lifetime_trades` / markets / wins (89/89).  
`lifetime_is_first_trade` is **null for every wallet row** in scratch (`wallets.lifetime_is_first_trade` all NULL; hydrate payload has no key). Core still stamps **`ok`** because `_stamp_lifetime` treats hydrate `hit` as sufficient for `ok` even when the value is null.

**Impact:** Fake analysis-safe null. Producer computes the flag in the hydrate walk but it is not landing on the wallet dimension / Core input.

### 3. `funding_source` null + `ok` on every funding `miss` (163)

`_STATUS_ECHO` forces `funding_source` → `ok` always. Miss arms bind no payload → value null + ok.

**Impact:** Same honesty class as S-018; should follow funding arm reason (or `funding_lookup_*`).

---

## Warning

| Finding | n / note |
| --- | --- |
| **S-017** `price_before_*` / drift `ok`+null | 238/204/112 by lag — **fixed in code `b.v14`**; stored soak still b.v13 |
| **S-018** funding `hit` + null funder/`ok` | 3 — clocks already `funding_hit_no_evidence`; **fixed `b.v14`** |
| `funding_to_notional_ratio` > 100 | **6**; max ≈ **360** (soak5 max was ~1e8 — better, still extreme) |
| `size_vs_volume_24h` > 10 | **2**; max ≈ 20.9 on ≥$5k non-null set (p50≈0.12) |
| `event_concentration` `ok`+null | **81** — event key present, but no prior archive-wallet fills / total≤0 → sparse `ok` per contract (not `event_key_missing`). Category correctly `category_key_missing` 238/238 |
| Funding `partial` → Core reason `funding_lookup_pending` | **6** — no `funding_lookup_partial` code; honesty conflates partial with pending |
| Eligible never enriched | **161/399 (40%)** `receipt=not_attempted` — capacity/queue; Core critique cohort is the 238 that finished |
| Top first funders | `0xc417…` **37**, `0x4d97…` **22** of 66 funder fills — heavy reuse / bridge-like counterparties (cluster still gated) |
| `secs_to_deadline` negative | 55/238 (23%); 12 with `is_deadline_contract=false` — contracted, still noisy for filters |

---

## Expected / OK on this surface

- **S-016:** 238/238 both `live_as_of`+`fully_enriched`; live still tip-frozen; FE arm echo 238/238  
- **Bind honesty:** 0 `funder_without_hit`; 0 hydrate-miss lifetime leaks  
- Funding hits: 66/69 clocks+funder; 3 empty hits correctly `funding_hit_no_evidence` on clocks  
- Hydrate hits: lifetime trades/markets 89/89; wins≤resolved; markets≤trades (0 violations)  
- Vol 1h≤24h; same-side 5m≤30m≤2h (0 violations)  
- BUY proxy: 33 SELLs → `buy_side_exposure_proxy` (no SELL with proxy `ok`+value)  
- Payoff ≈ 1/prob (0 violations >2%)  
- Cluster: 0 exact → 0 cluster ids; inexact → `exact_funding_required`  
- Identity / route: explained `*_not_produced`  
- Trade regime `unknown` vs markets `private_edge_possible` → Core `could_outcome_be_knowable=true` on **238/238** — known S-011 markets-as-of path (not a new bug; do not join trade.regime for this field)  
- $3k–$5k band fill similar to ≥$5k for funder/lifetime (no band-skew surprise)

---

## Smells counter (stored FE)

| Smell | Count |
| --- | ---: |
| `price_before_24h` ok+null | 238 |
| `price_before_1h` / drift ok+null | 204 |
| `funding_source` ok+null | 163 |
| burst sparse ok+null | 154 |
| `price_before_1m` ok+null | 112 |
| volume / size-ratio ok+null (empty window) | ~94–102 |
| `lifetime_is_first_trade` ok+null | 89 |
| `event_concentration` ok+null | 81 |
| `avg_entry_price` ok+null (mostly SELL) | 25 |
| `funding_ratio_gt_100` | 6 |
| hit funder ok+null (S-018) | 3 |
| `size_vs_volume_24h` > 10 | 2 |
| funder_without_hit / vol mono / wins>resolved | **0** |

---

## Follow-ups (priority)

1. **Fingerprint coverage for prior prints** — without FP on ordinary tape (or an explicit weak-print / null-FP prior path), `price_before_24h` stays empty even after `prior_print_absent`. Decide: backfill FP, or allow non-FP priors with a named reason / sensitivity label.  
2. **Persist + honesty for `lifetime_is_first_trade`** — write hydrate walk flag onto `wallets`; do not stamp `ok` on hit+null.  
3. **`funding_source` honesty** — stop `_STATUS_ECHO` always-`ok`; follow arm / miss reasons.  
4. **`funding_lookup_partial` reason** — stop mapping partial → pending.  
5. Already shipped **`b.v14`**: S-017 `prior_print_absent`, S-018 hit+null funder details. Rematerialize before re-critiquing stored rows.  
6. Deferred unchanged: D-001 inbound_0, D-002 creation/exact, enrichment drain for the 40% not_attempted eligibles.

---

## What is *not* wrong (avoid false fires)

- Live≠FE funding/hydrate status on all 238 — **expected** tip immutability.  
- `could_outcome_be_knowable=true` while `trades.info_knowability_regime=unknown` — markets dimension is `private_edge_possible`.  
- Burst / same-side zeros with `ok` — §5/§6 sparse contract.  
- Category concentration all `category_key_missing` — deferred population (D-006).  
- Truncation down vs prior miss-mix — RPC=24 working; miss/inbound_0 still structural.
