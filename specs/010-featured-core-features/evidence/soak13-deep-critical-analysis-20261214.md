# Soak13 deep critical analysis (field-by-field)

**Cohort:** eligible + `receipt∈{ok,partial}` + `fully_enriched` / **`b.v16`**, observed `2026-12-14T18:49:14Z`→`2026-12-14T20:49:14Z`, **n=392**.  
**Machine census:** [`soak13-field-census-20261214.json`](./soak13-field-census-20261214.json)  
**Post-run receipt:** [`soak13-s023-post-run-20261214T204914Z.json`](./soak13-s023-post-run-20261214T204914Z.json)  
**Start note:** [`soak13-start-20261214.md`](./soak13-start-20261214.md)

**Process scope:** `b.v16` honesty stamps, median-size retirement, D-001 lookback **250k**, RPC **64**, selective heavy **200/120**, D-002 creation writer + T050 route **in process**. Durable mark-relative stopper fired on time.

---

## Executive verdict

**Honesty goals for this soak largely landed; funding coverage and identity/exact still fail their live prove.**

| Open item | Fixed in soak13 live? | Evidence |
| --- | --- | --- |
| **`ok`+null honesty** (category/event/volume_1h/burst/avg_entry) | **YES** | All **0** `ok`+null; named reasons fire (`archive_priors_absent` 10, `volume_window_empty` 16, `burst_not_formed` 30, `inventory_flat` 29) |
| **`size_vs_market_median_24h` retired** | **YES** | **0/392** FE rows contain the key |
| **Stopper reliability** | **YES** | SIGTERM at exact wall `20:49:14Z` |
| **S-023 under selective heavy** | **NEAR-PASS** | `not_attempted` **1/393** (single row ~3m before wall) |
| **S-030 funding trade/dim skew** | **YES** | hit/hit **2**; hit/miss **0** |
| **Prior-prints dual-query** | **YES** | `prior_prints_limit` **0**; 24h fill sparse via `prior_print_absent` |
| **D-002 genesis / identity** | **NO** | `wallet_created_at` **0/392**; creation path `InvalidAddress` / `rpc_failed` in tracker log |
| **`first_funding_exact`** | **NO** | **0** exact; gated on creation |
| **`funding_route`** | **PARTIAL** | **1/2** funding hits produced `router_or_deposit`; other hit still `funding_route_not_produced` |
| **External funding coverage** | **STILL TINY** | FE first_funder **2/392 (0.5%)**; new dims **1 hit / 56 miss** (almost all `inbound_count=0`) |
| **T047 hydrate tail** | **WORSE vs soak12** | New-dim trunc **76%** (178/235); elig hydrate hit share **56%** (soak12 2h was **75%**) |

Three analysis risks that remain:

1. **Funding miss-dominated** — scans complete empty (`inbound_count=0`), not “arm not run.” Lookback alone did not unlock coverage.  
2. **Creation `get_code` InvalidAddress** — blocks identity + exact + cluster ready-flip even when Transfer hits exist.  
3. **Hydrate trunc share relapsed toward soak9** — leave-as-is decision still stands; stratify lifetime on `hit`.

---

## Were the targeted defects fixed?

### 1. Named sparse-null honesty (`b.v16`) — **PASS**

| Smell (soak12) | soak13 FE |
| --- | --- |
| category/event `ok`+null | **0** (now `archive_priors_absent` / `category_key_missing`) |
| `volume_1h_rebuilt` `ok`+null | **0** (`volume_window_empty` **16**) |
| burst membership `ok`+null | **0** (`burst_not_formed` **30**) |
| `avg_entry_price` `ok`+null | **0** (`inventory_flat` **29**) |

S-017 / S-018 / S-027 remain **0**.

**Residual:** `size_vs_volume_24h` still has **2** `ok`+null (empty denominator stamped `ok`) — same class, not fixed this pin.

### 2. S-023 enrichment completion — **NEAR-PASS**

| Metric | Value |
| --- | ---: |
| eligible | 393 |
| `not_attempted` | **1** |
| `skipped_budget` (receipt) | **0** |
| hydrate `skipped_budget` on eligible | **4** |

The single NA is at `20:46:01Z` (~3 minutes before wall). Not a mid-window stall. Treat planned wall as effectively clean for capacity.

### 3. T047 selective heavy — **REGRESSED vs soak12**

| Stratum | soak9 | soak12 | soak13 |
| --- | ---: | ---: | ---: |
| New-dim trunc share | 75% | 59% | **76%** |
| New-dim hit share | 24% | 40% | **24%** |
| Elig FE hydrate hit/(hit+partial) | 46% | 66% (2h 75%) | **56%** |

Disposition unchanged: **leave budget as-is**; stratify lifetime studies on hydrate `hit` (218/392). Do not blind-bump `b.v3`.

### 4. Funding / identity / route — **coverage fail; route partial**

| Signal | Result |
| --- | --- |
| FE funding hit | **2 / 392** |
| New `proxy_funding` hit/miss | **1 / 56** |
| New dims `inbound_count=0` | **56 / 57** |
| `wallet_created_at` filled | **0** |
| `first_funding_exact=true` | **0** |
| `funding_route` ok | **1** (`router_or_deposit` on one hit) |
| Protocol funders on FE | **0** |

**Root source:** Transfer scans finish with no external USDC inflows in-window for almost all wallets. Creation never writes (`InvalidAddress` on `get_code`). Route classifier works when a hit + tx exists.

Historical scratch still has hundreds of older funding hits — path can work; this window’s wallets mostly do not show recent external USDC Transfers.

### 5. Stopper — **PASS**

Mark-relative `soak_wall_stopper.py` sent SIGTERM at `20:49:14Z`. (A leftover Python PID may linger after shutdown; health was down.)

---

## Field-by-field critical read (FE n=392)

### §2 single-trade

| Field | fill% | Critique |
| --- | ---: | --- |
| BUY payoff trio | 83.2 | SELL → `buy_side_exposure_proxy` (66). Honest. |
| `size_vs_volume_24h` | 99.5 | **2** `ok`+null leftover. Otherwise healthy. |
| `secs_to_deadline` | 100 | Always `ok`; negatives still mean at/past deadline (not tiny skew). |
| `size_vs_market_median_24h` | — | **Absent** (retired). |

### §3 market context

| Field | fill% | Critique |
| --- | ---: | --- |
| `price_before_1m` / `1h` / `24h` | high / mid / **17.9** | 24h: absent priors, **0** limit. Tape FP **100%**. |
| `volume_1h_rebuilt` | 95.9 | Empty window → `volume_window_empty` (honesty fixed). |
| `volume_24h_rebuilt` | high | Working. |
| `category_concentration` | 96.2 | **0** ok+null; 5 missing key + 10 priors-absent. |
| `event_concentration` | 97.4 | Same honesty fix. |
| `proposal_pending` | 100 | Filled. |
| `could_outcome_be_knowable` | 100 | Still featuring-tautological. |

### §4–5 wallet / funding / in-market

| Field | fill% | Critique |
| --- | ---: | --- |
| `lifetime_*` | **55.6** | Matches hydrate hit **218**; partial **170** honest. |
| `avg_entry_price` | 92.6 | Flat inventory → `inventory_flat` (fixed). |
| Burst trio | 92.3 | No burst → `burst_not_formed` (fixed). |
| `first_funder` family | **0.5** | Coverage hole, miss-honest. |
| Identity trio | **0** | `identity_not_produced` — creation broken. |
| Cluster / fanout | 0 | Exact-gated; no exact. |

---

## Coverage levers still open (ranked)

1. **Fix D-002 `get_code` InvalidAddress** (checksum / address normalization) so `wallet_created_at` can land → unlock exact/cluster.  
2. **Funding coverage** — empty inbounds dominate; decide whether longer lookback, alternate funding paths, or accept miss-heavy strata for research.  
3. **Stamp `size_vs_volume_24h` empty denominator** as `volume_window_empty` (tiny leftover honesty).  
4. **T047** — keep leave-as-is; do not raise pages without a capacity soak.  
5. **Do not** add category win-rate Core until funding/identity prove moves.

---

## Artifacts

- Census: [`soak13-field-census-20261214.json`](./soak13-field-census-20261214.json)  
- S-023 receipt: [`soak13-s023-post-run-20261214T204914Z.json`](./soak13-s023-post-run-20261214T204914Z.json)  
- Start: [`soak13-start-20261214.md`](./soak13-start-20261214.md)  
- Honesty pin: [`ok-null-honesty-b.v16-20261214.md`](./ok-null-honesty-b.v16-20261214.md)  
- T047 leave-as-is: [`t047-hydrate-tail-leave-as-is-20261214.md`](./t047-hydrate-tail-leave-as-is-20261214.md)  
- Compare: [`soak12-deep-critical-analysis-20261214.md`](./soak12-deep-critical-analysis-20261214.md)
