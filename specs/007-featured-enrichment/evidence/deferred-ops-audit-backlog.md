# Deferred ops / honesty audit backlog (featured enrichment)

**Logged**: 2026-11-26  
**Slice**: `007-featured-enrichment`  
**Status**: Deferred to a **future step** after PR/merge of the local implement. Do **not** treat unit tests or static/services green as substitute for these audits.

**Prerequisite**: Real receipt decode with a closed `onchain_direction` vocabulary and disposable (non-burn-in) tape/enrichment cohort. Until then, any partial audit must label `receipt_incomplete`.

**Code prerequisite (2026-11-27)**: T059/T060 implementation landed — closed vocab + OrderFilled/CTF decode + audit export script. See [`t059-t060-code-landing.md`](./t059-t060-code-landing.md). Unit tests do **not** satisfy A-001–A-017.

**Live cohort (2026-11-28)**: Disposable forensics + reuse fix recorded in [`forensics-20261128.md`](./forensics-20261128.md). Mint/merge still unobserved; gap close remains T062.  
**A-003–A-005 (2026-11-29/30)**: Weak-collision + rematerialize/sweep evidence landed.  
**A-004 follow-on (2026-12-01)**: `fully_enriched` wired on post-locator retry; A-007 mint/merge hunt deferred/not blocking.

**Method sketch** (when run): stratified cohort export → automated rates → sampled forensic review → append-only evidence under this directory → only then publish KPI / consider gap close. Details discussed in session; execute on scratch Postgres only.

## Backlog (must audit later)

| ID | Topic | What to verify | Related |
| --- | --- | --- | --- |
| A-001 | Receipt decode ground truth | Closed vocabulary for `onchain_direction` (`buy`/`sell`/`mint`/`merge`/…); `log_index` / `block_number`; maker–taker when exposed; `receipt_status` honesty vs stub/`pending` | G-047; FR-004; Data.md receipts — **2026-11-28**: V2 decode + reuse fix + Polygonscan samples pass ([forensics-20261128.md](./forensics-20261128.md)); mint/merge still unobserved |
| A-002 | Weak fingerprint canonicalization | Fixed-scale price/size aliases collide; tx lowercasing; fail-closed without price/size; no `side`/`proxy_wallet` in key (`b.v2+`) | G-049; `fingerprint.py`; contract §fingerprint-and-order |
| A-003 | Weak fingerprint collisions | Rate of keys with `assess_weak_collision` (observation_count > 2 or same_side_max > 1); sample multi-maker same price/size txs; under-merge from fee/rounding | G-049; Data.md “Measure once collecting” — **2026-11-29**: 26/4697 suspects (0.55%); all rematerialized to distinct strong FPs; multi-maker same price/size round lots ([weak-collision-a003-20261129.md](./weak-collision-a003-20261129.md)); no FP version bump |
| A-004 | Strong vs weak rematerialize | When locators arrive, strong FP / `fully_enriched` rematerialize; frozen `live_as_of` not overwritten; no silent strong+weak mix in one primary slice | G-049; FR-009–FR-010 — **2026-11-30**: trades strong FP 5000/5000; `live_as_of` immutability holds ([rematerialize-sweep-a004-a005-20261130.md](./rematerialize-sweep-a004-a005-20261130.md)). **2026-12-01**: `fully_enriched` wired on post-locator retry when frozen `live_as_of` already exists (idempotent insert) |
| A-005 | Multi-maker sweep grain | One taker × N makers → N slice fingerprints (distinct price/size); API legs pair per slice; `fills_in_tx` / same-tx counterparties | Data.md `fills_in_tx`; fingerprint contract — **2026-11-30**: 510 multi-weak `(tx,token)` groups; 267 healthy opposite-leg pairs; 583 maker+taker shared strong logs (dedupe on FP) ([rematerialize-sweep-a004-a005-20261130.md](./rematerialize-sweep-a004-a005-20261130.md)) |
| A-006 | Signed-flow disagreement KPI | Histogram `agree` / `complement` / `mint_merge` / `true_mismatch` / `unavailable` on ~1k `receipt_status∈{ok,partial}`; publish before λ/imbalance Core overweight | G-050; FR-011; `DisagreementClass` — **2026-11-28**: ~5k classifiable; histogram agree-only (wallet-side); forensics pass; **not** full aggressor-gate publish yet ([forensics-20261128.md](./forensics-20261128.md); [cohort-audit-20261129T032842Z.json](./cohort-audit-20261129T032842Z.json)) |
| A-007 | Mint/merge labeling | Decoder marks CTF split/combine; string/`mint`/`merge` heuristic matches chain reality; sampled Polygonscan review | G-050; Data.md signed-flow gate — **2026-12-01**: deferred; long disposable run still unobserved; **not blocking** current ops-audit progress / T062 readiness for other items |
| A-008 | True mismatch residual | Sample `true_mismatch` for decoder bugs vs real anomalies; version ceilings before gate pass | G-050 |
| A-009 | Convention ≠ aggressor | Market λ/imbalance still use API `side` on fingerprint-deduped canonical leg; never arrival-order-as-aggressor; convention-leg vs receipt aggressor when available | G-050; contract §signed-flow-kpi |
| A-010 | Featuring / arm statuses | Per-arm statuses explain nulls; degrade-from-bottom; markets never skipped; budget skip honesty on live cohort | G-047; FR-004–FR-006 |
| A-011 | FR-017 hybrid reuse | Receipt once per tx/fingerprint; funding/hydrate once per proxy; tape pair-assist for unfeatured opposite legs | FR-017 — **code fix 2026-11-27**: no status-only receipt stamp; RPC cached per tx + per-leg decode ([receipt-reuse-honesty-20261127.md](./receipt-reuse-honesty-20261127.md)); live requeue/re-export still required |
| A-012 | Regime-upgrade hot backfill | Insert-time `unknown` → later `private_edge_possible` enqueues only while still hot; no trades knowability rewrite; left-hot / no_private_edge exclusions | G-048; FR-007–FR-008 |
| A-013 | Wallet-history dualism | `wallet_hydrate_status` stratification; no silent lifetime↔archive hybrid; `lifetime_is_first_trade` null-unless-complete-empty; full Data-API hydrate walk | G-051; FR-012 — **2026-12-03**: final `--refresh-stale-hydrate` + honesty [`../../010-featured-core-features/evidence/wallet-funding-honesty-20261203T025318Z.json`](../../010-featured-core-features/evidence/wallet-funding-honesty-20261203T025318Z.json) (500/0) + Core **R** [`../../010-featured-core-features/evidence/core-field-recompute-20261203T025813Z.json`](../../010-featured-core-features/evidence/core-field-recompute-20261203T025813Z.json) (500/0 under `b.v7`); **Open** until matrix ready flip (still `gated_wallet_funding`) |
| A-014 | Funding miss/top-up | Transfer-log path (no per-fill Dune); rematerialize `known_at` ≤ `trade_ts`; Dune bulk lag vs Transfer hit rate | FR-014; Data.md measure-once — **2026-12-03**: Transfer hit/miss stratified; **2026-12-04**: genesis Transfer exactness (`transfer_logs_v2`); exact-only fanout/cluster + market-local cluster + `funded_by_prior_winner` (funder hydrate hit wins>expected); **2026-12-04**: Core `owner_address`/`wallet_type`/`wallet_created_at` null+`ok` is deferred creation + honesty follow-up (not hydrate mapping) — [`../../010-featured-core-features/evidence/deferred-funding-identity-honesty-followup.md`](../../010-featured-core-features/evidence/deferred-funding-identity-honesty-followup.md); **Open** until Dune creation coverage / identity honesty reason / ready-flip acceptance |
| A-015 | Wash-adjusted demotion | Wash-cleaned volume stays Useful/Partial under featuring gate until separate approval (T050) | FR-016 |
| A-016 | Health isolation | Enrichment lag / signed-flow KPI degraded ≠ `trade_archive` down / ready fail; assessment persist still non-blocking | Decision 11; SC-008 |
| A-017 | Analysis readiness gates | Fingerprint-dependent Core aggregates blocked until locked strong rematerialize; λ Core blocked until KPI published | SC-004; SC-005 |

## Explicit non-goals for this backlog

- Closing G-047–G-051 from unit tests alone  
- Running against the configured burn-in / application database  
- Inventing cleverer weak keys mid-audit without `ARCHIVE_FINGERPRINT_VERSION` bump  
- Treating `complement` as error or `agree` as aggressor truth  

## Follow-on execution

Append Spec Kit tasks (or a small follow-on slice) when ready: receipt vocabulary → audit script/export → evidence receipt → KPI publish. Track progress by checking off rows here with dated evidence links; do not rewrite this list to imply earlier completion.

## Live monitoring vs this backlog

In-process metrics / `featured_enrichment` diagnostic (2026-11-26) catch **operational** red flags (loop/enqueue errors, arm status rates, signed-flow counter plumbing). They do **not** close A-001–A-017. Operator catalog: [`docs/collection-honesty-monitoring.md`](../../../../docs/collection-honesty-monitoring.md). Gap **G-054** tracks remaining Alertmanager / cohort publish work.

## Related field-delivery slices (not this backlog)

Ops audit here proves **arm honesty** for the 007 platform (G-047–G-051). It does **not** own Data.md §§1–6 catalog completeness:

| Phase | Slice (proposed) | Gap | Owns |
| --- | --- | --- | --- |
| B.1 | `010-featured-core-features` | G-052 | Core producers + Core `trade_features` materialization |
| B.2 | `011-featured-useful-features` | G-053 | Remaining Useful rows so the intended catalog eventually lands |

Specify/implement B.1 after 007 merge + enough of this audit that statuses are trustworthy (especially A-001 receipt vocabulary and A-013/A-014 hydrate/funding honesty).
