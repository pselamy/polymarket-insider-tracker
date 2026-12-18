# Core field validation audit (010 / G-052)

**Purpose:** Prove Core values mean what Data.md says — not only that producers ran or statuses look honest.  
**Scratch only:** disposable Postgres + `--i-am-using-disposable-db` (or equivalent). Never burn-in.  
**Status:** Scheduled in [`plan.md`](../plan.md) §Core field validation audit. Append dated receipts; do not rewrite earlier rows to imply success.

**Coverage target:** Every §§1–6 Priority=`Core` matrix row gets a validation method below. Methods differ by readiness.

| Method | Meaning |
| --- | --- |
| **F** | Deterministic fixtures (exact math / null rules) |
| **R** | Disposable **recompute-vs-stored** diff (offline formula vs `trades` / `markets` / `trade_features`) |
| **S** | Status / honesty strata (null explained by arm status; no fake-ok) |
| **J** | Join / as-of check (`known_at` ≤ `trade_ts`; no latest-only leak) |
| **G** | Gate fail-closed (must stay not analysis-ready until honesty / KPI) |
| **D** | Deferred until producer ships (`not_ready` → promote into F+R when implemented) |

---

## When (execution order)

| Wave | When | What to run | Exit criteria |
| --- | --- | --- | --- |
| **V0** | Continuous in CI / every PR touching Core | Matrix exact cover (**F**); existing `test_core_*` / fingerprint fixtures | Green required; does not close G-052 |
| **V1** | **Live **R** passed 2026-12-01** (after Core `fully_enriched` backfill) | §2 single-trade **R** + FP match-once **R**; edge-case **F** expansion | Receipt: [`core-field-recompute-20261201T233529Z.json`](./core-field-recompute-20261201T233529Z.json) — 500 rows, 0 mismatches |
| **V2** | **Done 2026-12-01** (live scratch sample) | §1 locator / status **S**+**R** (receipt vs trade columns); §1+§3 markets join **J** sample | Receipt: [`core-v2-join-honesty-20261201T234824Z.json`](./core-v2-join-honesty-20261201T234824Z.json) — 0 locator violations, 0 join leaks, 0 gamma mismatches |
| **V3** | After next 010 producer wave lands §§3/5/6 derived Core | Promote those rows from **D** → **F**+**R**; recompute spot-check | Matrix `ready` + fixture + disposable receipt |
| **V4** | After 007 **A-013 / A-014** (or 010 equivalent honesty) | §4 + funding-cluster Core **G** then **R** under dualism strata | Still gated until honesty; then stratified recompute |
| **V5** | After G-050 KPI publish | λ overweight **G** only (no Core λ rows today); convention-leg **R** if any signed Core later | Do not treat Useful kyle as Core |

G-052 Closed requires matrix ready-or-two-gates **and** V1–V3 complete for every non-gated `ready` producer (V4/V5 remain locked gates with **G** evidence).

---

## Field coverage by family

### A. §1 tape facts already on `trades` (inherited a0) — V0 **F** + V2 **R** sample

| Fields | Check |
| --- | --- |
| `observation_id`, `transaction_hash`, `trade_ts`, `proxy_wallet`, `condition_id`/`token_id`/`outcome`/`outcome_index`, `side`, `price`, `size_shares`/`notional_usdc`, `source`, `raw_row_json`, `exchange_version`, outcome-repair trio | Spot-check: stored columns match admitted API row (or documented repair). Sample N≥100 featured + N≥100 non-featured. Flag canonicalization drift (price/size). |

### B. §1 receipt / locator Core — V2 **S**+**R**

| Fields | Check |
| --- | --- |
| `receipt_status`, `log_index`/`block_number`, `onchain_direction` | Re-decode sample receipts; compare to trade columns. **Require:** status `ok`/`partial` ⇒ locators/direction present per decode rules; `pending`/`failed`/`skipped_budget` ⇒ Core locator values empty (honesty helpers). Cross-link 007 A-001 forensics; do not re-open mint/merge hunt as a blocker. |
| `gamma_enrichment_status` | Matches markets arm outcome; `failed` when no trade-time markets row. |

### C. §1+§3 markets join Core (a1) — V2 **J**

| Fields | Check |
| --- | --- |
| `title`/`slug`/`event_slug`; §3 question/description/resolution_source; event/siblings; tags; category (+ source/slug); series; knowability template/regime/label/confidence/model; UMA status; `market_created_at`/`end_date` | Join `markets` with `known_at` ≤ `trade_ts`. Diff vs latest-only join on a sample; any newer-only leak is a fail. |

### D. §2 single-trade Core (materialized) — V0 **F** + **V1 R** (priority)

| Fields | Offline recompute | Edge cases that must appear in **F** and be counted in **R** |
| --- | --- | --- |
| `bet_outcome_prob` | price when exposure increases; else null | SELL / non-increasing exposure; inventory miss labeled |
| `payoff_multiple` | 1/prob when prob set | price 0 → null; never Inf |
| `max_profit_usdc` | shares × (1 − price) when prob set | price 1 → 0 profit; null when prob null |
| `size_vs_market_median_24h` | ~~notional / median of prior-24h FP-once notionals~~ **Retired `b.v15+`** | Omitted from Core; soak12 showed ratios unusable under ≥$3k gate — see [`size-median-retired-b.v15-20261214.md`](./size-median-retired-b.v15-20261214.md) |
| `size_vs_volume_24h` | notional / sum FP-once prior-24h notionals | zero volume → null; **reject** wash-cleaned base; maker+taker pair once |
| `secs_to_deadline` | end_date − trade_ts from as-of `markets.raw_market_json.endDate` | missing end_date → null; end before trade → negative allowed (observed); `b.v2` rematerialize 2026-12-01 — live **R** 500/0 ([`core-field-recompute-20261202T000931Z.json`](./core-field-recompute-20261202T000931Z.json)); legacy `b.v1` may stay null |

**V1 procedure:** export featured `trade_features` rows with `payload.core`; recompute from admitted `trades` (+ markets end_date when available); write mismatch table (field, rate, examples). Latch required.

### E. §3–§6 derived Core — V3 wave A then remaining waves

| Section | Fields | Status |
| --- | --- | --- |
| market-context wave | `could_outcome_be_knowable`, `is_deadline_contract`, `proposal_pending`, `price_before` (1m/1h/24h), `price_drift_1h`, `volume_24h_rebuilt`/`volume_1h_rebuilt` | **F** in `test_market_context_core.py`; live **R** under `b.v3` ([`core-field-recompute-20261202T001525Z.json`](./core-field-recompute-20261202T001525Z.json) 500/0) |
| §3 | `outcome_rank_in_event` | **ready** under `b.v5` (fixtures + scratch **R** 500/0) |
| §5 | `avg_entry_price`, `fills_in_market_so_far`, `wallet_entry_rank` | **ready** under `b.v6`; scratch **R** 500/0 ([`core-field-recompute-20261202T010650Z.json`](./core-field-recompute-20261202T010650Z.json)) |
| §6 | `same_side_wallets_*`, `burst_*` | **ready** under `b.v6`; same receipt (subject excluded from window counts; FP match-once burst notional) |
| §6 | cluster / funded-by-winner set | **gated_wallet_funding** until A-013/A-014 honesty |

### F. Wallet / funding Core (`gated_wallet_funding`) — V4 **G** then **R**

All §4 Core rows + `wallet_history_complete`/`archive_start_at` + §6 `wallets_same_first_funder` / `funder_fanout` / funding cluster.  

**Until A-013/A-014 (or 010 equivalent):** only **G** — readiness false; draft values must not flip matrix to `ready`.  
**2026-12-02 progress:** Data API hydrate walk + Transfer lookup helpers + honesty spot-check ([`wallet-funding-honesty-20261202T223505Z.json`](./wallet-funding-honesty-20261202T223505Z.json)); scratch cohort still mostly `pending` stubs until workers process with hydrate JSON + Transfer runner.  
**2026-12-03 progress:** pending hydrate/funding drained on scratch; honesty receipt [`wallet-funding-honesty-20261203T002850Z.json`](./wallet-funding-honesty-20261203T002850Z.json) (N=500, 0 violations, stratified non-stub statuses). Recompute [`core-field-recompute-20261203T002859Z.json`](./core-field-recompute-20261203T002859Z.json) under `b.v7` — wallet/funding field diffs not in sample; volume rebuilt drift present (rematerialize/tape growth). Matrix remains `gated_wallet_funding` (lifetime/cluster still deferred).  
**2026-12-03 lifetime expansion (still gated):** hydrate walk now records `first_trade_ts` + `market_count`; `wallet_funding_core` emits `lifetime_first_trade_ts` / `lifetime_markets` / `wallet_age_at_trade` on `hit` plus funding identity from Transfer payload; cluster/`wallets_same_first_funder` stay null while `first_funding_exact=false`. No matrix ready flip.  
**2026-12-03 closed-positions (still gated):** hydrate walk pulls `/v2/positions?status=CLOSED` under the same page budget; Core emits `lifetime_resolved_bets` / `lifetime_wins` / `lifetime_expected_wins` on hydrate `hit`. Stale wallet payloads are non-reusable until refresh.  
**2026-12-03 producer freeze (still gated):** funding Transfer schema `transfer_logs_v1` (block timestamps → `first_funded_at` / `last_deposit_at` + derived secs/ratio); archive-path `event_concentration` / `category_concentration` (series_slug bucket); cluster null while `first_funding_exact=false`. One final stale-arm refresh started (`--refresh-stale-hydrate`) instead of mid-flight drains.  
**2026-12-03 final refresh + R (still gated):** stale-arm drain finished (`processed=1091`; hydrate hit/partial/miss/skipped_budget/failed mixed; funding mostly miss). Honesty [`wallet-funding-honesty-20261203T025318Z.json`](./wallet-funding-honesty-20261203T025318Z.json) N=500 / 0 violations. Scratch rematerialize of the live recompute cohort under `b.v7` + archive prior-fill tape-order tiebreaks; recompute [`core-field-recompute-20261203T025813Z.json`](./core-field-recompute-20261203T025813Z.json) 500/0. Matrix remains `gated_wallet_funding` — funding exactness / fanout still gate cluster ready flip.

**2026-12-03 market-level cluster (still gated):** exact-only path wires `cluster_wallets_in_this_market` / `cluster_same_side_share` / `counterparty_in_same_cluster` when low-fanout `funding_cluster_id` exists; FP match-once notionals from cohort fills on the subject condition ≤ `trade_ts`. Producer + recompute spotcheck updated; fixtures in `tests/ingestor/test_funding_cluster_core.py`. No ready flip.  
**2026-12-04 genesis Transfer (still gated):** archive funding `transfer_logs_v2` + `TransferScanOutcome.pruned`; `first_funding_exact=true` only when prior `wallet_created_at` yields an in-lookback creation block and the oldest-first walk is unpruned/untruncated; otherwise false with `exactness_reason`. Owner/creation carried forward on Transfer append; v1 payloads non-reusable. Cluster/fanout Core still null unless exact. No matrix ready flip.  
**2026-12-04 exact fanout/cluster (still gated):** `funding_cluster_core` + `funding_cluster_query` emit `funder_fanout` / `wallets_same_first_funder` / low-fanout (`LOW_FANOUT_MAX=10`) `funding_cluster_id|size` from exact `proxy_funding` edges with `first_funded_at` before `trade_ts`. Inexact → null. Market/counterparty/`funded_by_prior_winner` still null. No matrix ready flip.

**2026-12-04 funded_by_prior_winner (still gated):** exact first funder + funder `wallets` row `known_at` ≤ `trade_ts` with hydrate `hit`; boolean `wins > expected_wins` from closed-position tallies (null when expected missing / zero resolved / non-hit). Not Useful `lifetime_skill_pvalue`. Matrix stays `gated_wallet_funding`.

**2026-12-04 V4 freeze package (still gated):** deferred `funding_route` + Dune creation for this round. Honesty [`wallet-funding-honesty-20261204T050327Z.json`](./wallet-funding-honesty-20261204T050327Z.json) N=500 / 0 (hydrate hit/partial/skipped_budget; funding hit/miss/skipped_budget). Stale `b.v7` recompute showed arm-status drift (50 rows) — bumped pin to `b.v8` for exact market cluster + `funded_by_prior_winner` semantics; rematerialized 500 live + 500 fully_enriched; recompute [`core-field-recompute-20261204T050450Z.json`](./core-field-recompute-20261204T050450Z.json) 500/0. Matrix stays `gated_wallet_funding` (no ready flip).

**2026-12-04 funding block-time attach FIXED (confirm on next live run):** Smell-test found `first_funded_at` / `last_deposit_at` / derived `secs_*` at 0% fill on b.v8 while hit payloads still carried `first_funded_block` + funder/USDC. Root cause: archive Transfer lightweight `AsyncWeb3` lacked Polygon POA `ExtraDataToPOAMiddleware`, so `eth_getBlock` raised `ExtraDataLengthError` and `_attach_block_times` swallowed it (payload clocks never written; Core still emitted `field_status=ok`). Fix: `install_polygon_poa_middleware` on the funding scanner + warning logs on block/head RPC failure + regression tests in `tests/ingestor/test_funding_transfer.py`. Live attach smoke against `polygon-bor.publicnode.com` block `98390267` wrote ISO clocks after the fix. Evidence note: [`funding-block-time-attach-fix-20261204.md`](./funding-block-time-attach-fix-20261204.md). **Next-run confirmation (required):** after featuring-audit enrich produces new `transfer_logs_v2` **hits**, assert `proxy_funding.payload` contains `first_funded_at`/`last_deposit_at` whenever `first_funded_block` is present, and rematerialized Core has non-null clocks / `secs_*` on those rows (not merely ok+null). Stale v1 hits remain non-reusable until re-lookup.

**2026-12-04 deferred follow-up (identity honesty — not this round):** Smell-test `owner_address` / `wallet_type` / `wallet_created_at` at 0% fill with `field_status=ok` is **not** a hydrate mapping bug. Core reads `proxy_funding` columns; Transfer only carries prior identity; Dune/creation remains deferred (V4 freeze). Later: (1) creation/owner writer to populate columns; (2) closed honesty reason instead of `ok`+null while identity was never produced. Backlog note: [`deferred-funding-identity-honesty-followup.md`](./deferred-funding-identity-honesty-followup.md).

**2026-12-04 `b.v9` honesty + lookback:** Wallet/funding Core no longer stamps sparse-`ok` for never-produced / arm-miss / missing-clock nulls (`identity_not_produced`, `funding_route_not_produced`, `wallet_hydrate_incomplete`, `funding_lookup_incomplete`, `funding_clock_missing`, `exact_funding_required`, `category_key_missing`). `PRIOR_PRINTS_LOOKBACK` widened 24h→48h so `price_before_24h` is loadable. Pin bump `b.v8`→`b.v9`. Rematerialize + recompute still required on scratch for stored rows.

**2026-12-04 `b.v10` trade-arm payload bind:** Soak5 critical analysis found trade `funding_lookup_status=miss` while Core still emitted `first_funder` from a later wallet-level `proxy_funding` hit (11/177 ≥$5k). Root cause: `_wallet_funding_result` preferred trade status for the echo but always attached latest dimension payload. Fix: bind funding/hydrate payloads only when the trade arm status admits them (`hit`/`partial` for funding; `hit` for hydrate). Pin bump `b.v9`→`b.v10`. Tests: `tests/ingestor/test_core_funding_arm_bind.py`.

**2026-12-04 `b.v11` follow-up honesty hardening:** two residual honesty gaps closed. (1) Funding `hit` with null clocks and no inbound block/tx evidence no longer stamps `ok`; it now emits `funding_hit_no_evidence`. (2) `event_concentration` now mirrors category behavior and emits `event_key_missing` when the subject event key is absent. Pin bump `b.v10`→`b.v11`. Tests: `tests/ingestor/test_wallet_funding_core.py`, `tests/ingestor/test_archive_wallet_core.py`.

**2026-12-04 analysis-surface fix (fully_enriched-first):** `core_field_recompute_spotcheck.py` now defaults to `--analysis-surface prefer_fully_enriched` (row-wise prefer `fully_enriched`, fallback `live_as_of`) so validation does not rely on stale tip-only rows by default. Live `b.v11` proof: rematerialize 500 `live_as_of` + 500 `fully_enriched`, then recompute receipt [`core-field-recompute-20261204T220948Z.json`](./core-field-recompute-20261204T220948Z.json) with `rows=200 mismatches=0`.

**2026-12-04 `b.v12` granular non-hit honesty reasons:** wallet/funding Core no longer collapses all non-hit arm states into generic `*_incomplete` codes. It now emits status-specific reasons for hydrate (`wallet_hydrate_partial|miss|failed|pending|skipped_budget`) and funding lookup (`funding_lookup_miss|failed|pending|skipped_budget`) so analysis can distinguish true misses from operational failures. Pin bump `b.v11`→`b.v12`. Tests: `tests/ingestor/test_wallet_funding_core.py`, `tests/ingestor/test_core_funding_arm_bind.py`.

**2026-12-04 hydrate page-cap raise + next-run monitor:** increased `ARCHIVE_ENRICHMENT_HYDRATE_PAGES` `10`→`25` in `.env.featuring-audit` to reduce truncation-driven `wallet_hydrate_partial` outcomes for heavy wallets. **Next run monitor target:** compare `wallet_hydrate_status` distribution vs prior soak and confirm partial-rate decreases, with explicit counts of `partial` rows where payload `truncated=true`.

**2026-12-04 funding-cluster miss backfill utility:** added `scripts/requeue_funding_cluster_backfill.py` (disposable DB only) to target featured rows where funding arm is non-hit (`miss|failed|pending|skipped_budget`), requeue retry enrichment, and emit a before/after receipt (`funding-cluster-backfill-*.json`) with cluster field conversion metrics (`funding_cluster_id`, `wallets_same_first_funder`) plus funding/field-status distributions.

**2026-12-05 funding hit-rate miss mix + RPC bump:** measured featured ≥$5k cohort (n=410) in [`funding-hit-rate-miss-mix-20261205T153140Z.json`](./funding-hit-rate-miss-mix-20261205T153140Z.json). Trade statuses: hit 88 / partial 62 / miss 172 / not_attempted 88. Dominant drivers: `inbound_count=0` (304/410) and `exactness_reason=missing_wallet_created_at` (269); operational `truncated=true` (104/410, matches dim partial). Prune almost never fires; `first_funding_exact` never true. Decision: raise `.env.featuring-audit` `ARCHIVE_ENRICHMENT_RPC_CAP` `8`→`24` to attack truncation only.

**2026-12-04 soak/Core smell-test register:** Full disposition of soak + b.v8 findings (fix later / validate later / pass / fixed-confirm) lives in [`soak-core-smell-test-followups-20261204.md`](./soak-core-smell-test-followups-20261204.md). Process rule: do not leave smell-test items only in chat — every item gets a row there.

**2026-12-05 production featuring notional cutoff $5k→$3k:** `DEFAULT_FEATURING_NOTIONAL_CUTOFF_USDC` and env defaults now **3000**; `featuring_config_version` bumped `b.v1`→`b.v2` (cutoff is versioned with that pin). Mirrored in `.env.example` + `.env.featuring-audit`. Burn-in production lens / contracts / README updated. Historical soak receipts labeled ≥$5k remain valid as a deep subset; new featuring volume should rise for the $3k–$5k band.

**2026-12-05 `b.v13` fully_enriched after arms:** soak5 stored Core stayed tip-only `live_as_of` because `fully_enriched` was only attempted on a later strong-FP receipt retry (and even then ran before funding/hydrate). Fix: receipt path freezes immutable `live_as_of` only; `enrich_work_item` inserts idempotent `fully_enriched` after the full arm pass so stored Core includes funding/hydrate outcomes. Pin bump `b.v12`→`b.v13`. Tests: `tests/ingestor/test_enrich_work_item_runners.py`, receipt-path / core snapshot order-as-of tests. **VALIDATE ON NEXT RUN — required before declaring soak healthy** (see §G below; smell-register **S-016**).

**2026-12-05 pre-soak readiness + deferred register:** three gates closed before next run — (1) `.env.featuring-audit` pins verified (`b.v13` / featuring `b.v2` cutoff 3000 / hydrate 25 / RPC 24); (2) next-run monitor checklist in place (§A–§G, S-016 must-pass); (3) soak leftover #2+ explicitly deferred as observe-only in [`pre-soak-deferred-register-20261205.md`](./pre-soak-deferred-register-20261205.md) (D-001 hit-rate lookback, D-002 creation/cluster A-014, D-003 miss-backfill drain, D-004 ratio extremes, D-005 sparse fills, D-006 identity/route population). Do **not** treat deferred unchanged rates as soak failure unless honesty/wiring regresses.

**2026-12-05 soak6 1h start (restarted):** first launch at `2026-12-05T16:39:30Z` ingested **0** trades — missing `trades_20261205` partition → insert failures / `possible-data-loss`. Created daily partitions `trades_20261205`–`trades_20261212`, stopped broken PIDs, cleared Redis ingest checkpoint `polymarket:ingest:06c79a046ffd:*`. Clean restart dry-run `:8088`, pins at process start (`b.v13` / featuring `b.v2` / cutoff 3000 / hydrate 25 / RPC 24). `RUN_MARK=/tmp/soak6_1h_mark.txt` = `2026-12-05T16:57:28Z`; git `9bd25eb`. Shell `ARCHIVE_*` overrides unset before launch. Stopper armed for wall ≈ 1h (target end ≈ `2026-12-05T17:57:28Z`). Post-run must execute §A–§G checklist + deferred observe notes; do not use the aborted 16:39 window as soak evidence.

**2026-12-05 soak6 1h complete:** wall `16:57:28Z`→`17:57:41Z` (stopper). Receipts: [`soak6-1h-20261205.md`](./soak6-1h-20261205.md), [`soak6-1h-post-run-20261205T175741Z.json`](./soak6-1h-post-run-20261205T175741Z.json). **S-016 / §G PASS** (238/238 both `live_as_of`+`fully_enriched`, arm echo 238/238, tip immutable). §A band OK (177 in $3k–$5k). §C truncation down 25.4%→9.5% on unique ≥$5k; inbound_0 still high (deferred). §D leaks 0. §E exact still 0. New smells **S-017** (`price_before_*` ok+null) and **S-018** (hit/`first_funder` ok+null under `funding_hit_no_evidence`).

**2026-12-05 `b.v14` honesty (S-017 / S-018):** (1) Absent prior prints → `prior_print_absent` on `price_before_*` / dependent `price_drift_1h` (never `ok`+null). (2) Funding `hit` with null funder/tx/deposit details → `funding_hit_no_evidence` (ratio inherits deposit absence). Pin bump `b.v13`→`b.v14`. Tests: `tests/ingestor/test_market_context_core.py`, `tests/ingestor/test_wallet_funding_core.py`.

**2026-12-05 soak6 deep critique:** stored FE n=238 — [`soak6-critical-analysis-20261205.md`](./soak6-critical-analysis-20261205.md). Headline: S-016/bind OK; **`price_before_24h` 0%** because prior loader requires `fill_fingerprint` while only **0.16%** of soak tape has FP (featured island); **`lifetime_is_first_trade` never written** yet hit stamps `ok`; **`funding_source` ok+null on miss**. Ratio outliers milder than soak5 (max ~360).

### Next-run monitor checklist (required before declaring soak healthy)

Baseline configs now in `.env.featuring-audit`: `ARCHIVE_FEATURE_VERSION=b.v14`, `ARCHIVE_FEATURING_CONFIG_VERSION=b.v2`, `ARCHIVE_FEATURING_NOTIONAL_CUTOFF_USDC=3000`, `ARCHIVE_ENRICHMENT_HYDRATE_PAGES=25`, `ARCHIVE_ENRICHMENT_RPC_CAP=24`. Compare against prior soak5 + miss-mix receipt above. Do **usual critical reading** *and* these explicit checks:

#### A. Config / pin sanity
1. Confirm run actually loaded `b.v14` + featuring `b.v2` cutoff **3000** + hydrate pages=25 + RPC cap=24 (env not overridden by shell export).
2. Prefer `fully_enriched` (or rematerialize + recompute) for field critique; do not judge arm-dependent fields from tip-only `live_as_of`.
3. Confirm eligible featuring includes the **$3k–$5k** band (new vs prior $5k gate); still report a separate ≥$5k deep subset when comparing to historical soak5.

#### G. `b.v13` fully_enriched-after-arms proof (**must pass**)
Soak5 failure mode was: featured rows had **only** `live_as_of`, frozen before funding/hydrate. On the next featuring-audit run, record and pass all of:

1. **Coverage:** among featured trades with `receipt_status ∈ {ok,partial}` and `feature_version=b.v13`, count `trade_features` rows by `order_as_of_contract`. Expect both `live_as_of` and `fully_enriched` for completed enrichments (not tip-only like soak5’s 329/329 `live_as_of`).
2. **Arm echo match:** on `fully_enriched` Core, `fields.funding_lookup_status` / `fields.wallet_hydrate_status` equal the trade’s completed arm statuses (hit/miss/partial/…); must **not** stay tip-frozen `not_attempted` when arms finished.
3. **Immutability:** `live_as_of` payload unchanged after arms (may still show pre-arm funding/hydrate); never overwritten in place.
4. **Analysis surface:** field critique / recompute spotcheck uses `prefer_fully_enriched` (or `fully_enriched` only); if critique is done on `live_as_of` alone, treat as invalid for arm-dependent fields.
5. **Fail the soak** if completed featured receipt-ok legs under `b.v13` still lack `fully_enriched`, or if `fully_enriched` Core funding/hydrate echoes disagree with trade arm columns.

#### B. Hydrate page-cap effect (`10→25`)
1. `wallet_hydrate_status` distribution vs prior soak (hit / partial / miss / failed / skipped_budget / pending).
2. Count hydrate `partial` where payload `truncated=true`; expect partial/truncated share **down** if page budget was binding.
3. On hydrate `hit`, lifetime Core fields (`lifetime_trades` / markets / first_trade_ts / age) non-null with `field_status=ok`.
4. Confirm granular reasons appear: `wallet_hydrate_partial|miss|failed|pending|skipped_budget` (not generic `wallet_hydrate_incomplete`).

#### C. Funding RPC-cap effect (`8→24`) + hit-rate
1. Recompute ≥$5k miss mix like [`funding-hit-rate-miss-mix-20261205T153140Z.json`](./funding-hit-rate-miss-mix-20261205T153140Z.json): trade/dim status, `inbound_count` buckets, `truncated`, `pruned`, `exactness_reason`, clocks present.
2. Expect `truncated=true` / funding `partial` share **down** if RPC headroom was binding.
3. Expect `miss` + `inbound_count=0` share to stay high until lookback/creation evidence improves — do not treat unchanged miss rate as RPC-cap failure.
4. Confirm granular funding reasons: `funding_lookup_miss|failed|pending|skipped_budget` (not generic `funding_lookup_incomplete`).
5. `ExtraDataLengthError` / funding clock RPC fail spam must remain **0**.
6. New `transfer_logs_v2` **hits** with `first_funded_block` must carry `first_funded_at`/`last_deposit_at`; Core clocks/`secs_*` non-null where inputs allow (`funding_clock_missing` / `funding_hit_no_evidence` only when honest).

#### D. Trade-arm bind honesty (`b.v10+`)
1. Zero rows where trade `funding_lookup_status=miss` but Core emits non-null `first_funder` / deposit / ratio from a later wallet-level hit.
2. Zero hydrate miss/partial rows leaking lifetime counts as if hydrate hit.

#### E. Cluster / exactness (still gated — monitor, don’t fake-pass)
1. Count `first_funding_exact=true` (baseline was **0**).
2. Cluster fields (`funding_cluster_id`, `wallets_same_first_funder`, market-cluster derivatives) still expected mostly null with `exact_funding_required` or funding non-hit reasons.
3. If funding-miss backfill is run, record conversion receipt (`funding-cluster-backfill-*.json`) and whether rematerialize actually completed for those observation IDs (not just requeued while higher-priority work drained).

#### F. Usual critical field reading (≥$5k recomputed / fully_enriched)
1. Field matrix fill rates + value sanity (ranges, signs, enums, contradictions).
2. `price_before_24h` fill after 48h lookback (was sparse ~6.8% on soak5; confirm non-zero and not wrongly `prior_prints_limit` when untruncated).
3. BUY exposure proxy / SELL nulls; wash reject path if present.
4. Same-side window monotonicity; `volume_1h ≤ volume_24h`; wins ≤ resolved.
5. Identity still null with `identity_not_produced`; `funding_route` null with `funding_route_not_produced` (population still deferred).
6. `event_concentration` / `category_concentration`: `event_key_missing` / `category_key_missing` when keys absent; no fake-`ok`.
7. No unexplained `ok`+null on wallet/funding arm-dependent fields.
8. Log every new smell into [`soak-core-smell-test-followups-20261204.md`](./soak-core-smell-test-followups-20261204.md) (or successor) — do not leave findings only in chat.

### G. λ / signed overweight — V5 **G**

No §§1–6 Core λ rows today. Keep **G** on `lambda_overweight_ready`. If a Core signed field is added later, add convention-leg **R** (API `side` after match-once).

---

## Edge-case / stress strata (apply in V1–V3)

Always report rates (not only means) on disposable cohort:

1. Shared strong FP maker+taker pairs  
2. Weak-only fingerprints (must not enter primary Core match-once without sensitivity label)  
3. `receipt_status` ∈ {pending, failed, skipped_budget, ok, partial}  
4. Empty vs thin vs dense 24h market windows  
5. Missing markets `end_date` / missing trade-time markets snapshot  
6. Featured vs non-featured legs (denominators still full admitted tape)  
7. Binary vs multi-outcome / neg-risk if present in scratch  
8. `live_as_of` vs `fully_enriched` payload Core agreement / expected divergence after locators  

---

**2026-12-14 `b.v17` dual capital-kind funding:** Transfer writer `transfer_logs_v3` keeps `first_funder` external-only and persists protocol sidecar (`funding_capital_kind`, inbound counts/booleans, `first_protocol_funder` / `last_protocol_funder`). Core stamps external funder/clock nulls as `funding_protocol_only` when kind is `protocol_only`. Evidence: [`funding-capital-kind-b.v17-20261214.md`](./funding-capital-kind-b.v17-20261214.md). Pin bump `b.v16`→`b.v17`.

**2026-12-14 `b.v18` soak13 follow-ups:** (1) D-002 checksum addresses before `eth_getCode` (`invalid_address` short-circuit). (2) `size_vs_volume_24h` empty denom → `volume_window_empty`. (3) T050 attach `funding_route` before block-time RPCs + hash/`to` normalize. Evidence: [`soak13-followup-fixes-b.v18-20261214.md`](./soak13-followup-fixes-b.v18-20261214.md). Pin bump `b.v17`→`b.v18`.

**2026-12-14 `b.v19` field clarity (genesis + birth deposit):** Core echoes `funding_exactness_reason` + `creation_in_window`; Transfer hit persists `first_funding_usdc` as Core birth deposit (vs `last_deposit_usdc`). Docs ban overweighting `could_outcome_be_knowable` in featured soaks; clarify `secs_to_deadline` negatives; no `deadline_state` Core field. Evidence: [`field-clarity-genesis-b.v19-20261214.md`](./field-clarity-genesis-b.v19-20261214.md). Pin bump `b.v18`→`b.v19`.

**2026-12-15 soak14 deep read (`b.v19` / Alchemy / D-001+D-002):** S-023 **FAIL** (347/390 `not_attempted`; enrichment cliff ~18m; p50 ~248s/item). D-002 **dim PASS** (29/29 new `wallet_created_at`; FE wallets 43/43 on latest dim) but Core echo **FAIL** (`identity_not_produced` + genesis/capital sidecars null on FE despite populated dims). External funding still **0** hits (`no_usdc_in_window`). Honesty on completed FE holds (0 `ok`+null incl. `size_vs_volume_24h`). Evidence: [`soak14-deep-critical-analysis-20261215.md`](./soak14-deep-critical-analysis-20261215.md), [`soak14-field-census-20261215.json`](./soak14-field-census-20261215.json), [`soak14-s023-post-run-20261215T000956Z.json`](./soak14-s023-post-run-20261215T000956Z.json).

**2026-12-15 `b.v20` soak14 fixes:** (1) agreed funding **miss** + `transfer_logs_v3` binds into Core (creation/capital/genesis). (2) `ARCHIVE_ENRICHMENT_CONCURRENCY` + Postgres `SKIP LOCKED` claim. (3) defer creation binsearch when pending insert_time ≥ 3. Evidence: [`soak14-fixes-b.v20-20261215.md`](./soak14-fixes-b.v20-20261215.md). Pin bump `b.v19`→`b.v20`.

---

## Scripts / fixtures to add (implementation follow-on)

| Deliverable | Wave | Role |
| --- | --- | --- |
| Expand `test_core_snapshots.py` edge table | V0/V1 | **F** for §2 edges — **done** (SELL / price 0 / price 1 / empty+shared FP / wash) |
| `scripts/core_field_recompute_spotcheck.py` (+ latch) | **V1** | **R** for §2 + FP-once denominators — **done** (live 500/0) |
| `scripts/core_backfill_fully_enriched.py` (+ latch) | **V1** | Scratch rematerialize: pre-Core immutable `live_as_of` → insert `fully_enriched` with Core |
| `scripts/core_v2_join_honesty_spotcheck.py` (+ latch) | **V2** | Receipt locator honesty + markets as-of vs latest leak + tape identity sample — **done** |
| Per-producer **F**+**R** when §§3/5/6 ship | V3 | promote **D** → validated `ready` |
| Reuse / mirror 007 A-013/A-014 receipts | V4 | unlock funding **R** |

Existing: `scripts/core_fp_dedupe_spotcheck.py` (dry latch) — keep; V1 should supersede with full recompute.

---

## Explicit non-goals

- Using burn-in / application DB as scratch  
- Closing G-047–G-051 from this audit alone  
- Treating Useful fields as Core  
- Claiming G-052 Closed while any non-gated Core row lacks **F**+(**R** or inherited a0/a1 proof with sample **R**)  
- Full 007 cohort re-audit of every arm (link 007 evidence; only re-run where Core values depend on new producers)
