# Soak + b.v8 Core smell-test follow-ups (2026-12-04)

**Source:** featuring-audit 5-min soak (16:40–16:45Z) + b.v8 Core corpus (n=1,017).  
**Canvas:** soak-core-field-smell-test (IDE canvases).  
**Rule for this process:** every smell either (a) gets fixed now, (b) is logged here as **fix later** / **validate later**, or (c) is marked **expected / pass** with rationale. Do not leave findings only in chat.

## Status legend

| Tag | Meaning |
| --- | --- |
| **FIXED — confirm next run** | Code landed; next live enrich/soak must prove it |
| **FIX LATER** | Real gap; deferred intentionally |
| **VALIDATE LATER** | May be fine; needs a better window or sharper check |
| **EXPECTED / PASS** | No action; keep as regression awareness |

---

## Inventory

| ID | Finding | Disposition | Notes / pointer |
| --- | --- | --- | --- |
| S-001 | Tape tip continuity under bounded monitor (12,293 inserts; API unique=DB tip; owed=0) | **EXPECTED / PASS** | Continuity proof only |
| S-002 | Soak barely featured (13/12,293 tf; 6/14 ≥$5k b.v8; gates + pending work) | **VALIDATE LATER** | By featuring gate (`$5k`, unknown opt-in off, private-edge). Next Core soak: use featuring-complete window or lower cutoff / opt-in deliberately — do not treat tip soak as Core soak |
| S-003 | `first_funded_at` / `last_deposit_at` / `secs_*` 0% fill; blocks present; `ok`+null | **FIXED — live attach reconfirmed; enrich pending** | POA middleware on funding `AsyncWeb3`; live attach reconfirm on block `98390267`. Core honesty for residual miss: `funding_clock_missing` (`b.v9`). [`funding-block-time-attach-fix-20261204.md`](./funding-block-time-attach-fix-20261204.md) |
| S-004 | `owner_address` / `wallet_type` / `wallet_created_at` 0% fill + `ok` (not hydrate bug) | **HONESTY FIXED (`b.v9`)** / populate **FIX LATER** | Population still deferred (Dune/creation). Honesty now `identity_not_produced` under `b.v9`. [`deferred-funding-identity-honesty-followup.md`](./deferred-funding-identity-honesty-followup.md); A-014 |
| S-005 | `price_before_24h` 1017/1017 null with `ok` (not `prior_prints_limit` in this corpus) | **FIXED — confirm next rematerialize** | `PRIOR_PRINTS_LOOKBACK` widened to **48h** under `b.v9` so the 24h lag is inside the loaded window. Re-check fill on rematerialize; do **not** force `prior_prints_limit` when untruncated |
| S-006 | `price_before_1h` / `price_drift_1h` mostly null with `ok` | **EXPECTED / PASS** | Sparse no-prior-print under contract; re-check on denser markets if fill stays extreme |
| S-007 | `receipt_status` / `onchain_direction` missing from `payload.core.fields` (present on `trades`) | **EXPECTED / PASS** | Matrix store = **trades**, not Core payload. Join trades for §1 |
| S-008 | Cluster/fanout/`funded_by_prior_winner` 0% fill; all observed funders inexact | **EXPECTED** (gated) + **VALIDATE LATER** | Exact-only path; 0 `first_funding_exact=true` in corpus. After S-003 clocks + genesis/created_at path, re-check for any exact edges. Ready flip still blocked (`gated_wallet_funding`). `ok`+null honesty → S-015 |
| S-009 | `strength=strong` on 1017/1017 despite 25–44 Core nulls typical | **EXPECTED / PASS** | Fingerprint locator strength, not Core completeness. Gate studies on matrix/`field_status`, not `payload.strength` |
| S-010 | `secs_to_deadline` negative ~74%; emitted when `is_deadline_contract=false` | **EXPECTED / PASS** | Contracted: `end_date − trade_ts` (negatives allowed); independent of `is_deadline_contract` heuristic |
| S-011 | Core `could_outcome_be_knowable=true` vs soak trade regime `unknown` | **EXPECTED / PASS** | Core uses **markets** regime as-of trade_ts; trade column often stays `unknown`. Joined check: unknown+private_edge→true |
| S-012 | BUY exposure proxy / payoff≈1/prob | **EXPECTED / PASS** | |
| S-013 | Same-side monotonic; `vol_1h ≤ vol_24h`; wins≤resolved | **EXPECTED / PASS** | |
| S-014 | Monitor `dropped_total` large under catch-up | **EXPECTED / PASS** | Isolation cost ≠ tape loss (S-001). Assessments shed — OK for tip soak |
| S-015 | Wallet-funding / many gated fields still `field_status=ok` while null and never produced | **FIXED (`b.v9`)** | Explained reasons: `identity_not_produced`, `funding_route_not_produced`, `wallet_hydrate_incomplete`, `funding_lookup_incomplete`, `funding_clock_missing`, `exact_funding_required`, `category_key_missing`. See [`core-field-honesty.md`](../contracts/core-field-honesty.md) |
| S-016 | Featured Core stayed tip-only `live_as_of` (soak5: 329/329); arms finished but stored Core lacked post-arm `fully_enriched` | **CONFIRMED PASS (soak6 / `b.v13`)** | soak6: 238/238 receipt-ok eligible have both `live_as_of`+`fully_enriched`; arm echo 238/238; live tip remains pre-arm. Evidence: [`soak6-1h-20261205.md`](./soak6-1h-20261205.md). |
| S-017 | `price_before_1h` / `price_before_24h` emit `field_status=ok` with null value on `fully_enriched` (soak6: 134/134 ≥$5k `price_before_24h`) | **FIXED (`b.v14`)** | Absent prior print → `prior_print_absent` (not `ok`). Truncation path still `prior_prints_limit`. |
| S-018 | Funding `hit` with `first_funder` null under `field_status=ok` while clocks use `funding_hit_no_evidence` (soak6: 3 rows) | **FIXED (`b.v14`)** | Hit+null funder/tx/deposit details → `funding_hit_no_evidence`; ratio inherits deposit absence. |
| S-019 | `price_before_24h` empty because prior-print SQL requires `fill_fingerprint`, but ~99.8% of tape lacks FP (soak6: 0/238 FE; 93 tokens had unfingerprinted ≥24h priors) | **CONFIRMED PASS (soak7 / `b.v14`)** | soak7: **273,700/273,700 (100%)** tape FP; FE `price_before_1m` 310/312, `1h` 141/312, **`24h` 9/312 (2.9%)** — non-zero once fingerprinted tape exists. Evidence: [`soak7-2h-20261212.md`](./soak7-2h-20261212.md). |
| S-020 | `lifetime_is_first_trade` null + `ok` on all hydrate `hit` rows (soak6: 89/89) because `_completed_walk` returned `None` for non-empty walks and `_walk_trades` included `trade_ts` (`end=end_epoch`) | **PASS on new writes (soak7); residual reuse logged as S-027** | soak7 new `wallets` rows: 0 hit+null, 135 `False`. FE still 32/113 hit+null+`ok` from pre-fix dim reuse (Dec 3–5 `known_at`). |
| S-021 | `funding_source` always `_STATUS_ECHO`→`ok`, including funding `miss` with null value (soak6: 163) | **CONFIRMED PASS (soak7 / `b.v14`)** | soak7: 0 null+`ok`; 256 miss → `funding_lookup_miss`; 15 hit / 41 partial → `transfer_logs`+`ok`. |
| S-022 | Funding `partial` Core reason mapped to `funding_lookup_pending` (soak6: 6) | **CONFIRMED PASS (soak7 / `b.v14`)** | soak7: 41/41 partial → `funding_lookup_partial` on `first_funder`. |
| S-023 | Enrichment worker slept `interval_seconds=2.0` after every single item, leaving 40% of soak6 eligibles (`161/399`) unenriched | **CONFIRMED PASS (soak7)** | soak7: **312/312 (100%)** eligible receipt-ok; **0** `not_attempted` (vs soak6 40%). Pending queue drained to 0. |
| S-024 | `last_deposit_to_trade_secs` went negative (`min=-779s`) from post-trade deposits leaking into `last_deposit_at` | **CONFIRMED PASS (soak7 / `b.v14`)** | soak7 FE: n=8, negatives=0, min=623223s. |
| S-025 | `proposal_pending` was `False` on 100% of `trade_features` (12,452/12,452) because Gamma `umaResolutionStatuses` is a JSON-encoded string rejected by `isinstance(..., (str, bytes))` | **CONFIRMED PASS (soak7 / `b.v14`)** | soak7 FE: **3 True / 309 False**. |
| S-026 | Polymarket protocol contracts (`0xc417…`: 219 wallets, `0x4d97…` CTF: 34 wallets) recorded as `first_funder` / `last_deposit_usdc` (payouts mistaken for external funding) | **PASS on new scans (soak7); residual reuse logged as S-028** | soak7 new `proxy_funding` (283 rows): **0** protocol first_funders. FE still 8 reused pre-soak poisoned dims. |
| S-027 | Hydrate arm reuse returns pre-fix `hit` wallet dims with `lifetime_is_first_trade IS NULL`, so Core still stamps null+`ok` (soak7: 32/113 hits) | **CONFIRMED PASS (soak9)** | soak9 FE: **0** hit+null+`ok`; new wallets **0** hit+null. Bind + reuse + stamp honesty. [`soak9-2h-20261213.md`](./soak9-2h-20261213.md). |
| S-028 | Funding arm reuse returns pre-filter `proxy_funding` rows whose `first_funder`/`last_funder` are Polymarket protocol contracts (soak7: 8 FE rows) | **CONFIRMED PASS (soak9)** | soak9 FE: **0** protocol funders; new `proxy_funding` **341 / 0** protocol. |
| S-029 | Hydrate/funding **truncated partial** dims sibling-reused forever after first trade burned page/RPC budget | **IMPROVED (soak11)** | Reuse refusal held. Selective heavy **PASS** vs soak9: trunc **75%→42%**, new-dim hit **24%→58%**, elig hit **46%→84%** ([`soak11-heavy-20261214.md`](./soak11-heavy-20261214.md)). Residual trunc ≈199k trades (beyond heavy 200). S-023 lag under heavy walks still open. |
| S-030 | Shared-arm funding reuse stamps trade `funding_lookup_status=hit` from a **sibling trade** while **latest `proxy_funding` is `miss`** (soak9: **20/21** FE “hits”) | **PASS (soak10)** | Dim-authoritative reuse + bind demote. Force + soak10 (~22m): skew **0**; see [`soak10-batch-20261214.md`](./soak10-batch-20261214.md). |

---

## soak7 confirmation (`b.v14`, 2h, 2026-12-12)

Evidence: [`soak7-2h-20261212.md`](./soak7-2h-20261212.md), [`soak7-2h-post-run-20261212T223357Z.json`](./soak7-2h-post-run-20261212T223357Z.json).

| ID | Result on soak7 |
| --- | --- |
| S-016 | **PASS** 312/312 both snapshots |
| S-017 | **PASS** 0 ok+null prior prints |
| S-018 | **PASS** 0 hit funder ok+null |
| S-019 | **PASS** 100% FP; `price_before_24h` 9/312 (2.9%) |
| S-020 | **PASS new writes** / residual → **S-027** |
| S-021 | **PASS** |
| S-022 | **PASS** 41/41 `funding_lookup_partial` |
| S-023 | **PASS** 312/312 (100%) enriched |
| S-024 | **PASS** 0 negative deposit deltas |
| S-025 | **PASS** 3 True |
| S-026 | **PASS new scans** / residual → **S-028** |

## soak9 confirmation (`b.v14` + enrichment `b.v2`, 2026-12-13)

Evidence: [`soak9-2h-20261213.md`](./soak9-2h-20261213.md), [`soak9-critical-analysis-20261213.md`](./soak9-critical-analysis-20261213.md), [`soak9-2h-post-run-20261214T024806Z.json`](./soak9-2h-post-run-20261214T024806Z.json).

| ID | Result on soak9 |
| --- | --- |
| S-016 | **PASS** (first 2h 440/440; full receipt-ok/partial 869/869) |
| S-017 / S-018 | **PASS** 0 ok+null |
| S-019 / 24h | **IMPROVED** `price_before_24h` ~49% (was 2.9%) |
| S-023 | **PASS** first 2h (0 not_attempted); **27 not_attempted** on overrun tail |
| S-027 / S-028 | **PASS** 0 / 0 |
| S-029 / T047 | **IMPROVED (soak11)** — trunc 75%→42%; elig hydrate hit 46%→84%; extreme 199k tail remains |
| CV-023 | **PASS** category ~92% (was 0%) |

## Next live run checklist (minimum)

1. **soak10 batch PASS** — S-030 skew 0; `prior_prints_limit` on 24h **0/27** FE ([`soak10-batch-20261214.md`](./soak10-batch-20261214.md)).
2. **T047 + S-023 (soak12)** — planned 2h `not_attempted=0`; trunc↓/hit↑ vs soak9 hold ([`soak12-s023-20261214.md`](./soak12-s023-20261214.md)).
3. **Size-ratio analytics contract shipped** — [`../contracts/size-ratio-analytics.md`](../contracts/size-ratio-analytics.md).
4. **D-002 / D-001 / T050 landed** — creation writer, lookback pin, funding_route classifier (unit-proved; live exact/route fill on next funding-capable soak).
5. Regression watch: S-016/S-017/S-023/S-027/S-028/S-030; category/series; profiler POA spam.

---

## Already-detailed notes

- [`funding-block-time-attach-fix-20261204.md`](./funding-block-time-attach-fix-20261204.md) — S-003  
- [`deferred-funding-identity-honesty-followup.md`](./deferred-funding-identity-honesty-followup.md) — S-004 / S-015  
- [`core-field-validation-audit.md`](./core-field-validation-audit.md) — chronological audit bullets + next-run §G  
- [`pre-soak-deferred-register-20261205.md`](./pre-soak-deferred-register-20261205.md) — D-001…D-006 deferred before next soak (hit rate, cluster/A-014, backfill drain, ratio extremes, sparse fills, identity/route)  
