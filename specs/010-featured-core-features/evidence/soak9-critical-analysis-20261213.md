# Soak9 critical field analysis (2026-12-13)

**Cohort:** featuring-audit soak mark `22:10:06Z` → stop `02:44:55Z`; critique **`fully_enriched` / `b.v14`**, eligible + `receipt∈{ok,partial}`.  
**Primary wall:** first **2h** (n=**440**); full overrun also reported (n=**869**).  
**Machine receipt:** [`soak9-2h-post-run-20261214T024806Z.json`](./soak9-2h-post-run-20261214T024806Z.json)  
**Companion:** [`soak9-2h-20261213.md`](./soak9-2h-20261213.md)  
**Baselines:** soak7 n=312; pre-soak fill [`core-field-fill-presoak-bv2-drain-20261213T215542Z.json`](./core-field-fill-presoak-bv2-drain-20261213T215542Z.json)

## Overall verdict

Soak9 **confirms the pre-soak honesty package** on a live window: **S-027 / S-028 / S-017 / S-018 / bind = 0**, every FE row carries **`enrichment_budget_version=b.v2`**, nested series landed (**category ~92%** vs soak7 **0%**), and **`price_before_24h` jumped to ~49%** once continuous fingerprinted tape aged in.

Be critical anyway: **`b.v2` hydrate budget still leaves ~53% eligible on hydrate `partial`** (new wallet dims: **684 truncated partial vs 221 hit**). Full overrun also left **27 eligible `not_attempted`** — heavier arms + backlog mean S-023 only cleanly holds on the **first 2h** (0 not_attempted). Funding detail fill remains honestly near-zero after protocol filtering.

---

## Critical / must-pass

### 1. S-027 / S-028 closed on soak FE — PASS

| Check | soak7 | soak9 full |
| --- | ---: | ---: |
| hit + `lifetime_is_first_trade` null + `ok` | 32/113 | **0** |
| protocol funders on FE Core | 7–8 | **0** |
| new `wallets` hit+null during soak | 0 | **0** (911 rows) |
| new `proxy_funding` protocol | 0 | **0** (341 rows) |

Reuse refusal + Core bind + stamp honesty held under live sibling traffic. **Confirm S-027/S-028 → PASS.**

### 2. S-023 enrichment completion — PASS first 2h; FAIL on overrun tail

| Window | eligible | not_attempted | FE coverage (ok/partial) |
| --- | ---: | ---: | ---: |
| First 2h | 440 | **0** | 440/440 (**100%**) |
| Full ~4.5h | 896 | **27** | 869/869 of receipt-ok/partial |

Heavier `b.v2` walks + pre-start backlog left a residual not_attempted set after the planned wall. Treat **planned 2h as S-023 PASS**; log overrun lag as ops cost of the budget bump (do not claim 100% on the full overrun without drain).

### 3. T047 / S-029 — budget helped hit rate; truncated still binds

| Metric | soak7 | soak9 first 2h | soak9 full |
| --- | ---: | ---: | ---: |
| hydrate hit share (eligible FE) | 113/312 (**36%**) | 199/440 (**45%**) | 389/869 (**45%**) |
| hydrate partial | 171 (**55%**) | 234 (**53%**) | 460 (**53%**) |
| new wallet dims truncated partial | — | — | **684** / 911 |

Lifetime fill **36% → 45%** is real movement. New dims still mostly truncated partial under 50 pages/45s — **`b.v2` is not enough for the heavy tail**. Next lever is selective heavier budget / deferred closed-position walk / or accept stratify-on-hit — not another blind blanket bump without queue-capacity proof.

---

## Wins (observe)

| Finding | Evidence |
| --- | --- |
| **Category / series** | `category_concentration` **0% → ~92%**; `category_key_missing` ~2–3% of FE |
| **`price_before_24h`** | **2.9% → ~49%** (first 2h **52%**) — continuous FP tape finally ages; honesty still `prior_print_absent` when absent |
| **`price_before_1h`** | **45% → ~78%** |
| **Lifetime ok_null** | **0** (was S-027 class) |
| Budget stamp | **869/869** FE rows `enrichment_budget_version=b.v2` |

---

## Warning

| Finding | n / note |
| --- | --- |
| **Truncated hydrate partial still majority of new dims** | 684 trunc partial vs 221 hit — T047 incomplete |
| **S-023 lag on overrun** | 27 not_attempted; work pending_now **494** at stop |
| **`size_vs_volume_24h` extremes** | **58 > 10**, **18 > 100**, max ≈ **2326** (worse visibility than soak7’s 35/>10) |
| **Funding detail sparse** | `first_funder` **1/869**; 20× `funding_hit_no_evidence`; miss **826** — protocol filter working; external inbound rare |
| **`lifetime_is_first_trade=True`** | **0** again on all hits — cohort/observe |
| **Profiler POA `extraData` spam** | **~3744** warnings — monitor-path; archive funding uses POA middleware |
| **`monitor queue full`** | **~203k** drops under collect-priority — tape FP still 100% |

---

## Deferred (unchanged expectations)

Identity / `funding_route` / cluster-exact still unpopulated (`identity_not_produced`, `funding_route_not_produced`, `exact_funding_required`). `first_funding_exact=true` count **0**.

---

## Disposition for smell register

| ID | soak9 outcome |
| --- | --- |
| **S-027** | **CONFIRMED PASS** |
| **S-028** | **CONFIRMED PASS** |
| **S-029 / T047** | **PARTIAL** — hit↑; truncated tail still binds; do not close budget work |
| **S-023** | **PASS** on planned 2h; **open ops** for backlog under heavier hydrate |
| **CV-023** | **PASS** series/category movement |
| **S-019 / 24h prints** | **IMPROVED** (~49% fill) — still observe until ≥24h always dense |
