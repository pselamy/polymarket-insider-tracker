# Soak8+ next-run monitor checklist (2026-12-13)

**Purpose:** Single receipt for the next featuring-audit soak after soak7 + reuse/bind/series/budget pre-soak package.  
**Cohort for field critique:** stored **`fully_enriched` / `b.v14+`**, eligible `receipt_status ∈ {ok, partial}`. Prefer **trades after soak mark** for “new code path” claims; whole-FE for regression.  
**Baseline env:** `.env.featuring-audit` — featuring `b.v2`, cutoff **3000**, enrichment budget **`b.v2`**, `ARCHIVE_ENRICHMENT_HYDRATE_PAGES=50`, `HYDRATE_SECONDS=45`, `WALL_SECONDS=120`, `ARCHIVE_ENRICHMENT_RPC_CAP=24`. Unset shell `ARCHIVE_*` overrides before launch. Run from the tree with nested `gamma_series_slug` + Core bind honesty (uncommitted until landed).

**Pre-soak scratch baseline (rebuilt FE, not a soak):** [`core-field-fill-presoak-bv2-drain-20261213T215542Z.json`](./core-field-fill-presoak-bv2-drain-20261213T215542Z.json) — S-027/S-028 **0**; series ~**90%**; `category_concentration` ~**55%**; `lifetime_*` ~**62%** ok_null **0**. Drain sample under `b.v2`: **112 hit / 38 partial** of 150.

**Pass rule:** Honesty/wiring regressions **fail** the run. Deferred population (identity, route, cluster, exact funding) **observe only** unless rates get worse or fake-`ok` returns. Tracker must stay up for the full window (soak8/soak8b invalid when health died / 0 eligible).

---

## Must-pass (fixes landed — prove they work)

| ID | Check | Soak7 → pre-soak | Pass when |
| --- | --- | ---: | --- |
| **S-027** | FE hydrate `hit` + `lifetime_is_first_trade` null + `field_status=ok` | 32/113 → **0** pre-soak | **0** on soak cohort (write path + bind); new `wallets` hit+null also **0** |
| **S-028** | FE Core protocol `first_funder` / `last_funder` | 7–8 → **0** pre-soak | **0** on soak FE Core; new `proxy_funding` scans also **0** protocol |
| **S-029** | Truncated/pruned `partial` not frozen by sibling reuse | soak7 partial 171 | ↓ truncated-partial share vs soak7 at `b.v2`; ↑ hydrate `hit` on new enrich |
| **S-016 / §G** | `fully_enriched` + arm echo | 312/312 | Both snapshots; `fields.*_status` matches trade arms; tip `live_as_of` unchanged |
| **Bind** | Funder without funding hit; lifetime without hydrate hit; trade-hit/dim≠hit | 0 leaks | **0** |
| **S-017** | Prior prints absent → `prior_print_absent`, not ok+null | PASS | **0** ok+null on `price_before_*` / `price_drift_1h` |
| **S-018** | Funding hit + null funder/tx → `funding_hit_no_evidence` | PASS | **0** hit+null funder with `ok` |
| **S-023** | Eligible enrichment attempted | 312/312 | **100%** receipt-ok eligible enriched (watch **460** pre-start pending backlog + queue lag under heavier hydrate) |
| **S-030** | Trade funding `hit` while latest dim `miss` | soak9 **20/21** | **0** on new FE after fix (dim-authoritative reuse + bind demote) |
| **Prior prints dual-query** | `price_before_24h` = `prior_prints_limit` | soak9 **76** / 3 hot conditions | ↓ when supplemental lag-cutoff page can see ≤24h print; residual limit only if still capped |

---

## Config / pin sanity (§A)

1. Process env matches pins: `ARCHIVE_FEATURE_VERSION`, featuring version, cutoff **3000**, enrichment **`b.v2`**, hydrate **50**/45s, wall **120**, RPC **24**.
2. Field critique uses **`fully_enriched`** only for arm-dependent fields.
3. Report ≥$5k subset **and** full $3k+ band.
4. Confirm `markets_with_series_slug_pct` > 0 after nested series backfill (CV-023).

---

## Hydrate budget / lifetime fill (§B + T047)

| Check | Soak7 → pre-soak | Notes |
| --- | ---: | --- |
| Pins loaded | **50/45s + HEAVY 200/120s wall 180 `b.v2`** | Fail if heavy env unset; see [`enrichment-budget-heavy-selective-20261214.md`](./enrichment-budget-heavy-selective-20261214.md) |
| `wallet_hydrate_status` (hit / partial / miss / failed / skipped_budget) | soak9 hit ~45% | Expect ↑ hit / ↓ truncated partial vs soak9 on **new** enrich under selective heavy |
| `partial` with `payload.truncated=true` | soak9 **684**/911 new | Must fall vs soak9; residual heavies may still trunc above 200 pages |
| Enrichment lag / `skipped_budget` | soak7 miss/fail/skip 28 | Must not rise sharply (heavier hydrate vs wall/RPC) — S-023 watch |
| `lifetime_*` fill on hydrate **hit** | stratify | Non-null where walk complete; **ok_null=0** (pre-soak already 0) |
| `lifetime_is_first_trade` **True** on hits | **0** soak7 | Observe — may be cohort truth; do not fake True |
| Granular hydrate reasons | present | No return of generic `wallet_hydrate_incomplete` only |

---

## Funding / RPC (§C + D-001 observe)

| Check | Soak7 baseline | Notes |
| --- | ---: | --- |
| Funding miss mix (`inbound_count`, `truncated`, `exactness_reason`) | miss **256/312** | Miss rate may stay high until external inbound exists; not alone a failure |
| New `proxy_funding` rows: protocol `first_funder` | **0** | Must stay 0 on new scans |
| `funding_lookup_miss` + null value (not ok) | PASS | **S-021** — do not regress |
| `funding_lookup_partial` reason | 41 | Must use `funding_lookup_partial`, not pending |
| Clock RPC / `ExtraDataLengthError` spam | 0 | Must stay 0 |
| `first_funding_exact=true` | **0** | **D-002** — expect ~0 until creation/genesis (observe) |
| FE non-null `first_funder` | **8** | May rise slightly if real external funders found; protocol addrs must be **0** |

---

## Prior prints / fingerprints (§F + soak7)

| Check | Soak7 baseline | Pass / observe |
| --- | ---: | --- |
| Tape `fill_fingerprint` coverage | **100%** | Must stay ~100% on new ingest |
| `price_before_1m` fill | **99.4%** | Regression if drops sharply |
| `price_before_1h` fill | **45.2%** | `prior_print_absent` — may rise with more thin tokens |
| **`price_before_24h` fill** | **2.9% (9/312)** | **Observe:** expect rise only after **≥24h continuous fingerprinted tape** (or backfill); do not fail soak if still low on short scratch |
| FE tokens with FP prior ≥24h | **9** | Should track `price_before_24h` fill |

---

## Formula / invariants (regression)

- 0 violations: drift identity, size-vs-volume, funding ratio math, max-profit, lifetime mono, vol 1h≤24h, same-side mono, wins≤resolved.
- `volume_24h_rebuilt` fill ~99%; note `size_vs_volume_24h` **>10** count (soak7: **35**) — smell, not automatic fail.
- `secs_to_deadline` negative share (soak7 **46%**) — contracted; track distribution only.
- `proposal_pending` can be True (soak7: **3**) — not stuck False.

---

## Series / category (CV-023 — observe improvement, not deferred-zero)

| Check | Soak7 → pre-soak | Notes |
| --- | ---: | --- |
| `markets_with_series_slug_pct` (as-of at trade) | **0 → ~90%** | New warm must keep nested `events[0].seriesSlug`; regression if back toward 0 on **new** markets |
| `category_concentration` fill% | **0 → ~55%** | Remainder: no series key (~10%) or sparse prior share (`ok`+null allowed when key present) |
| `category_key_missing` share | ~100% → ~10% | Should track 1 − series coverage |

## Deferred population (observe — do not fail on 0%)

| Field family | Expected status | Soak7 / note |
| --- | --- | --- |
| Identity (`owner_*`, `wallet_created_at`) | `identity_not_produced` | 0% until D-002 |
| `funding_route` | `funding_route_not_produced` | 0% until CV-021 |
| Cluster / fanout / prior-winner | `exact_funding_required` / funding arm reasons | 0% until genesis/exact |

---

## Ops during soak (launch hygiene)

1. Health port listening for the full window; mark file + git short hash + pin dump at start.
2. Pending enrichment queue not stuck (`pending` draining; `running` non-zero while busy).
3. No `ExtraDataLengthError` / POA spam; dry-run stays non-delivering.

## Evidence to write after run

1. Soak summary markdown + post-run JSON (same pattern as soak7); include `enrichment_budget_version` on new rows.
2. Critical analysis markdown + machine JSON for under-100% fields.
3. Fill receipt vs pre-soak [`core-field-fill-presoak-bv2-drain-20261213T215542Z.json`](./core-field-fill-presoak-bv2-drain-20261213T215542Z.json) **and** soak7.
4. Append S-027/S-028/S-029 + T047 budget outcome to [`soak-core-smell-test-followups-20261204.md`](./soak-core-smell-test-followups-20261204.md).

---

## Related docs

- Full §A–§G: [`core-field-validation-audit.md`](./core-field-validation-audit.md)
- Deferred scope: [`pre-soak-deferred-register-20261205.md`](./pre-soak-deferred-register-20261205.md) (D-001…D-006)
- Soak7 critique baseline: [`soak7-critical-analysis-20261212.md`](./soak7-critical-analysis-20261212.md)
- Coverage levers: [`field-coverage-improvement-plan.md`](./field-coverage-improvement-plan.md)
- Budget pin: [`enrichment-budget-b.v2-20261213.md`](./enrichment-budget-b.v2-20261213.md)
- Series audit: [`series-slug-audit-20261213.md`](./series-slug-audit-20261213.md)
- Pre-soak package log: [`soak8-coverage-validation-20261213.md`](./soak8-coverage-validation-20261213.md)