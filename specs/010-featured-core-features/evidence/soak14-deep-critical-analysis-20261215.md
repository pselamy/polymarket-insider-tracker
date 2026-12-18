# Soak14 deep critical analysis (field-by-field)

**Cohort:** eligible + `receipt∈{ok,partial}` + `fully_enriched` / **`b.v19`**, observed `2026-12-14T22:09:56Z`→`2026-12-15T00:09:56Z`, **n=43**.  
**Machine census:** [`soak14-field-census-20261215.json`](./soak14-field-census-20261215.json)  
**Post-run receipt:** [`soak14-s023-post-run-20261215T000956Z.json`](./soak14-s023-post-run-20261215T000956Z.json)  
**Start note:** [`soak14-start-20261214.md`](./soak14-start-20261214.md)

**Process scope:** `b.v19` genesis sidecars (`funding_exactness_reason`, `creation_in_window`, `first_funding_usdc`), Alchemy primary RPC, D-002 checksum creation, D-001 lookback **250k**, RPC **64**, selective heavy **200/120**, hydrate clock at arm entry, T050 route harden. Durable stopper SIGTERM at planned wall.

---

## Executive verdict

**Capacity collapsed; D-002 creation proved on dims; Core still does not echo creation/genesis; external funding coverage still zero.**

| Open item | Live soak14? | Evidence |
| --- | --- | --- |
| **Stopper reliability** | **YES** | SIGTERM at exact wall `00:09:56Z` |
| **`ok`+null honesty** (category/event/volume_1h/burst/avg_entry/`size_vs_volume`) | **YES** on completed FE | All **0** `ok`+null; named sparse reasons fire |
| **`size_vs_market_median_24h` retired** | **YES** | **0/43** FE rows contain the key |
| **S-023 under Alchemy+D-001+D-002** | **FAIL** | `not_attempted` **347/390 (89%)**; enrichment cliff ~**18m** in |
| **D-002 creation write (dims)** | **YES** | New `proxy_funding` **29/29** `wallet_created_at`; FE wallets latest-dim **43/43** created |
| **Core `wallet_created_at` echo** | **NO** | FE **0/43** filled; all `identity_not_produced` despite dim created |
| **b.v19 genesis Core echo** | **NO** | Dim has `exactness_reason` / `funding_capital_kind` on **43/43**; Core fields **0** |
| **External funding / exact / route** | **NO** | New dims **0** hit; FE funding **0** hit; exact **0**; route **0** |
| **T047 hydrate** | **WEAK** (tiny n) | New-dim trunc **10/11**; FE hydrate hit share **55%**; `skipped_budget` **13/43** |

Three analysis risks that remain:

1. **Serial enrichment + expensive arms** — p50 ~**248s**/item; 43 completes vs 596 enqueues → S-023 cliff.  
2. **Core bind gap** — creation + capital-kind + exactness live on `proxy_funding` but not on FE Core.  
3. **External USDC still absent** in-window (`no_usdc_in_window` **29/29** new dims) — coverage not unlocked by Alchemy/lookback alone.

---

## Were the targeted defects fixed?

### 1. S-023 enrichment completion — **FAIL (mid-window cliff)**

| Metric | Value |
| --- | ---: |
| eligible | 390 |
| `ok`+`partial` | **43** |
| `not_attempted` | **347** |
| enrichment completed in wall | **43** |
| pending after wall | **553** |
| item duration p50 / p90 | **248s / 251s** |

First NA at **`22:28:08Z`** (~18 minutes after mark). Last ok/partial at **`22:27:38Z`**. After that the window is almost entirely `not_attempted` through wall — not late-stop residue like soak13’s single NA.

**Root source:** one enrichment claim loop + Alchemy creation binsearch + 250k Transfer lookback. Throughput cannot match eligible arrival.

### 2. D-002 creation / Alchemy — **dim PASS; Core FAIL**

| Surface | Result |
| --- | --- |
| New `proxy_funding` (`known_at` in window) | **29/29** `wallet_created_at` |
| Exactness on those dims | **23** `creation_outside_lookback`, **6** `no_inbound` |
| Capital kind | **29× `no_usdc_in_window`** |
| FE Core `wallet_created_at` | **0/43** (`identity_not_produced`) |
| FE Core genesis sidecars | **0/43** despite latest dim **43/43** having exactness + capital-kind |

Creation writer works. Analysis still cannot use Core identity/genesis fields until materialize/bind passes `wallet_created_at` and Transfer payload sidecars into `wallet_funding_core` inputs on the FE path.

### 3. Named sparse-null honesty (`b.v16`–`b.v18`) — **PASS on completed FE**

On n=43 FE:

| Smell | Count |
| --- | ---: |
| category/event `ok`+null | **0** |
| `volume_1h` / burst / avg_entry `ok`+null | **0** |
| `size_vs_volume_24h` `ok`+null | **0** (soak13 had 2) |
| S-017 / S-018 / S-027 | **0** |
| Named sparse fired | `prior_print_absent` 43, `volume_window_empty` 8, `inventory_flat` 5, `burst_not_formed` 1, `archive_priors_absent` 1 |

**Caveat:** cohort is the early ~18m survivors only — honesty is proved on that slice, not on the NA majority.

### 4. Funding coverage / route / exact — **still fail**

| Signal | Result |
| --- | --- |
| New-dim funding hit | **0 / 29** |
| New-dim inbound_count=0 | **29 / 29** |
| FE funding hit | **0 / 43** |
| `first_funding_exact=true` | **0** |
| `funding_route` | **0** |
| `first_funding_usdc` | **0** |

Lookback + Alchemy did not produce external USDC hits in this window. Exact stays gated on in-window creation (**23/29** dims are `creation_outside_lookback` — expected for older proxies vs 250k).

### 5. Stopper — **PASS**

Mark-relative stopper sent SIGTERM at planned end. Health port down after stop.

---

## Field-by-field critical read (FE n=43)

### §2 single-trade

| Field | fill% | Critique |
| --- | ---: | --- |
| BUY payoff trio | ~84 | SELL → `buy_side_exposure_proxy`. Honest. |
| `size_vs_volume_24h` | 100 | No `ok`+null leftover; 1 extreme >100. |
| `secs_to_deadline` | 100 | **12/43** negative (at/past end); stratify with `is_deadline_contract`. |
| `size_vs_market_median_24h` | — | **Absent** (retired). |

### §3 market context

| Field | fill% | Critique |
| --- | ---: | --- |
| `price_before_24h` | **0** | All `prior_print_absent` on this tiny early cohort (underpowered vs soak13). |
| `volume_1h_rebuilt` | mid | Empty → `volume_window_empty` (honest). |
| `category` / `event` concentration | high | Named sparse, not `ok`+null. |
| `could_outcome_be_knowable` | 100 | Still featuring-tautological (docs ban as primary FE feature). |

### §4–5 wallet / funding / in-market

| Field | fill% | Critique |
| --- | ---: | --- |
| `lifetime_*` | **37.2** | Matches hydrate hit **16**; partial **13** + skipped_budget **13** honest. |
| `avg_entry_price` / burst | high | `inventory_flat` / `burst_not_formed` named. |
| `first_funder` family | **0** | Miss-honest; no external hits. |
| Identity trio | **0** | **Dim created but Core `identity_not_produced`** — bind bug, not RPC. |
| `funding_exactness_reason` / `creation_in_window` / `funding_capital_kind` | **0** | Same bind gap vs populated dims. |
| Cluster / fanout | 0 | Exact-gated; no exact. |

---

## Fail deep-dives and decisions

### Fail A — S-023 capacity cliff (347/390 `not_attempted`)

**Root cause:** Enrichment is a **single** `enrichment_loop` → `claim_next_pending` (one in-flight item). Each item now costs ~**2–4 minutes** (Alchemy creation binsearch + 250k `eth_getLogs`). Eligible arrive faster → queue grows → after ~18m almost all new eligibles stay `not_attempted` through wall.

| Option | What it does | Pros | Cons | Verdict |
| --- | --- | --- | --- | --- |
| **A1. N parallel enrichment claim loops** | Run N concurrent claim/process workers with safe claim locking | Matches root cause; keeps D-001/D-002 semantics; scales with Alchemy | Needs careful claim exclusivity + RPC budget accounting; Alchemy rate limits | **Primary** |
| **A2. Defer creation under insert pressure** | Skip/postpone `resolve_wallet_created_at` when `pending insert_time ≥ k` (Wave-0 pattern) | Protects S-023 without dropping Transfer scan; cheap to ship | Delays identity/exact until backfill; must not fake `ok` | **Secondary (with A1)** |
| **A3. Defer / shorten lookback under pressure** | Use short lookback when queue deep; rescan later | Cuts p50 latency fast | Weakens D-001 prove; dual semantics need pin/strata | Optional later; not first |
| **A4. Longer planned wall (3–4h)** | Ops-only | No code | Does not fix rate mismatch; still loses most eligibles in first hour | Reject as sole fix |
| **A5. Raise RPC cap / hydrate pages** | More work per attempt | — | Makes items *slower*; already rejected for T047/S-023 | **Reject** |
| **A6. Lower featuring cutoff** | Fewer eligibles | Improves completion % | Changes cohort; hides capacity bug | Reject as capacity fix |
| **A7. Async creation backfill arm** | Split creation off live enrichment critical path | Clean S-023 vs genesis tradeoff | New arm/queue; more moving parts | Consider if A1+A2 still tight |

**Decision (Fail A):** Implement **A1 (parallel enrichment, start N=2–4)** as the structural fix. Add **A2 (defer creation when insert backlog is hot)** so genesis cost cannot re-cliff S-023 under bursty eligible rates. Do **not** bump hydrate pages or treat a longer wall as the fix. Prove on next soak: planned-2h eligible `not_attempted` near 0 *with* D-001/D-002 still in process.

---

### Fail B — Core does not echo creation / genesis / capital-kind (dims full, FE empty)

**Root cause (code):** `core_snapshot_build._funding_arm_binds_payload` only binds `proxy_funding` on **`hit`/`partial`**. Soak14 FE arms are almost all **`miss`**. Creation (`wallet_created_at` column) and Transfer sidecars (`exactness_reason`, `creation_in_window`, `funding_capital_kind`, …) live on the miss dim, but `_bound_funding_dim` returns `None` → Core gets no identity, no payload → `identity_not_produced` + genesis/capital nulls with `funding_lookup_miss`.

This is **not** an Alchemy/D-002 write failure (dims **43/43** created on latest funding row for the FE cohort).

| Option | What it does | Pros | Cons | Verdict |
| --- | --- | --- | --- | --- |
| **B1. Bind completed miss dims** | Allow bind when trade+dim agree on `miss` (and optionally `partial`), payload is non-stub **`transfer_logs_v3`**, and status classes match (preserve S-030 demotion for hit/miss skew) | Unlocks creation + capital-kind + exactness for the dominant arm state; matches analysis intent of b.v17/b.v19 | Must keep anti-leak: never attach a *later hit* dim to a miss trade; tests for S-030/S-028 | **Primary** |
| **B2. Bind identity columns without full payload** | Pass `wallet_created_at` / owner even when payload unbound | Smaller change for creation-only | Leaves capital-kind/exactness dark; two bind paths | Incomplete alone |
| **B3. Rematerialize-only / rebuild scratch** | Hope rebuild picks up dims | — | Same bind rule; rebuild won’t help | **Reject** |
| **B4. Force funding `hit` when created_at present** | Redefine hit | — | Lies about external funding; poisons S-030/coverage | **Reject** |
| **B5. Read creation from a non-funding grain** | Separate identity producer | Clean separation long-term | Bigger redesign; overkill for soak14 gap | Defer |

**Decision (Fail B):** Implement **B1** — extend funding dim bind to **agreed miss** (current writer schema, non-stub), carrying identity columns **and** payload sidecars into `WalletFundingCoreInputs`. Keep hit/miss demotion and protocol-`first_funder` stripping. Rematerialize FE under `b.v19` (or bump if bind semantics are treated as honesty change — prefer same pin if values only appear where previously null-explained). Prove: FE `wallet_created_at` fill tracks dim creation; `funding_capital_kind` / `funding_exactness_reason` / `creation_in_window` non-null on miss FE rows with v3 payloads.

---

### Fail C — External funding / exact / route still ~0

**Root cause:** In-window Transfer scans complete with **`inbound_count=0`** / **`funding_capital_kind=no_usdc_in_window`** (29/29 new dims). Not “arm not run.” Exact stays false when creation is outside lookback (**23/29** `creation_outside_lookback`). Route/`first_funding_usdc` need an **external hit** — none in this window.

| Option | What it does | Pros | Cons | Verdict |
| --- | --- | --- | --- | --- |
| **C1. Accept miss-heavy + stratify** | Treat external hit as rare; analyze via `funding_capital_kind`, `funding_exactness_reason`, `creation_in_window` once Fail B lands | Honest; already the capital-kind/genesis design; no more RPC cost | Low fill for funder/route studies | **Primary** |
| **C2. Longer lookback / full history** | Push past 250k toward lifetime | Might raise external hits / exact | Explodes Fail A latency; archive RPC cost | Reject until A1 stable; then optional experiment |
| **C3. Restore protocol into `first_funder`** | Stuff settlement `from` as funder | Fake coverage | Poisons cluster/exact (S-028) | **Reject** |
| **C4. Dune curated first-fund path** | Lifetime genesis when Transfer window misses | Real lifetime edges for some wallets | Lag, coverage holes, dual writers | Later Useful/Core path; not soak14 blocker |
| **C5. Chase route without hits** | — | — | Nothing to classify | N/A |

**Decision (Fail C):** **C1** — do not chase fill with longer lookback or protocol poisoning. After **Fail B**, prove strata usability on miss FE (`no_usdc_in_window` vs `protocol_only` vs external hit; `creation_outside_lookback` vs in-window). Keep exact/route/cluster gated on real external exact hits. Revisit C2/C4 only after Fail A capacity is fixed and miss strata are analysis-ready.

---

### Ordered implementation plan (best path)

1. **Fail B (bind miss dims)** — highest insight per line of code; unblocks b.v17/b.v19 fields already written to dims; needed to even *read* Fail C strata on FE.  
2. **Fail A1 + A2 (parallel enrichment + defer creation under insert pressure)** — required before another 2h soak can claim S-023.  
3. **Fail C** — no new producer; validate strata post-B; only then consider Dune/longer lookback as a separate slice.

**Status 2026-12-15:** Fail B + A1 + A2 landed under **`b.v20`** — see [`soak14-fixes-b.v20-20261215.md`](./soak14-fixes-b.v20-20261215.md). Fail C remains prove-on-next-soak (strata after rematerialize).

**Explicit non-goals for the next change set:** hydrate page bumps, raising featuring cutoff as a capacity “fix,” redefining funding `hit` around creation-only rows.

---

## Artifacts

- Census: [`soak14-field-census-20261215.json`](./soak14-field-census-20261215.json)  
- S-023 receipt: [`soak14-s023-post-run-20261215T000956Z.json`](./soak14-s023-post-run-20261215T000956Z.json)  
- Start: [`soak14-start-20261214.md`](./soak14-start-20261214.md)  
- Field clarity pin: [`field-clarity-genesis-b.v19-20261214.md`](./field-clarity-genesis-b.v19-20261214.md)  
- Alchemy smoke: [`smoke-alchemy-creation-20261214.md`](./smoke-alchemy-creation-20261214.md)  
- Compare: [`soak13-deep-critical-analysis-20261214.md`](./soak13-deep-critical-analysis-20261214.md)
