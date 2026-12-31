# Tasks: Truthful Detection Contract

**Feature**: `specs/004-truthful-detection-contract` | **Date**: 2026-10-17, repaired 2026-10-17 | **Status**: proposed; D1a O1, D1b G1, D2 R0, D3 (d), D4 M1 DECIDED 2026-10-20 (decision-packet.md).
Implementation and tests are future work; these tasks define obligations with evidence mapping.
The monitor (ingest → enrich → detect/score → persist → deliver/suppress) is the product MVP;
planning phases alone are not an MVP, so “MVP = Phases 1–2” below means the completed
planning contract only, not a shippable increment.

## Phase 1: Setup (planning receipts — done in this packet)

- [x] T001 Record base/allocations and hydrate prior Phase0 artifacts byte-identically in packet scope
- [x] T002 Verify scoring runtime unchanged (no `src/` diff) before reusing replay conclusions.
  Re-run 2026-10-19 against `f2e2167`: `scorer.py`/`pipeline.py` byte-identical; three detector files
  changed by refactors only (`evidence/source-refresh-f2e2167.md`, `scripts/spec004_evidence/check_source_hashes.py`)

## Phase 2: Foundational (contract pins — proposed in this packet)

- [x] T003 R01 monetary-volume disposition with claim limits in `research.md` (FR-004/005)
- [x] T004 Acquisition-provenance + operator-surface + wallet/size + evidence + storage-amendment + compatibility decisions in `research.md`/`plan.md` (FR-003–011, FR-020)
- [x] T005 `data-model.md` raw/usable volume, effective-boundary classification, canonical freshness, envelope amendment (FR-003–010, SC-002/003)
- [x] T006 `contracts/scoring-config.md` versioned envelope amendment (FR-003, FR-020, SC-006)
- [x] T007 `contracts/detector-api.md` exclusive-boundary table + additive nullable-impact migration (FR-005, FR-009)
- [x] T008 Reviewer-owned `checklists/domain-requirements.md`, unchecked (all FR/SC)

Planning reconciliation: [PR #140](https://github.com/pselamy/polymarket-insider-tracker/pull/140)
merged the packet as `b051972`: base artifacts and replay qualification ([implementation-validation.md:8](evidence/implementation-validation.md#L8)),
R01 ([research.md:14](research.md#L14)), decisions ([plan.md:63](plan.md#L63)),
[data model](data-model.md#L1), [scoring contract](contracts/scoring-config.md#L1),
[detector contract](contracts/detector-api.md#L1), and the [reviewer-owned checklist](checklists/domain-requirements.md#L1).
T002 records the planning-time comparison, not a claim that scoring remains unchanged today.
T008 records creation of the checklist only; its human-owned criteria remain unchecked.

## Phase 3: US1 Explainable core assessment [US1] (future implementation)

Named files, entry points, dependency order:

- [x] T009a [US1] `config.py::DetectorSettings` — add `DETECTOR_FRESH_TRANSACTION_BOUNDARY`
  (default 5, positive int) and `DETECTOR_SIZE_VOLUME_THRESHOLD` (default 0.02); validate in
  `pipeline.py::_initialize_components`; no other new knobs (FR-002/009, R03)
- [x] T009b [US1] `detector/fresh_wallet.py` — `fresh_transaction_boundary` keyword +
  deprecated inclusive `max_nonce` alias per contract table; effective `B` captured per
  evaluation; classification uses `nonce < B` with notional ≥ 1000 and age ≤ 48h gates
  (FR-007/009, D1a/D1b)
- [ ] T009c [US1] Freshness-closure regression in `tests/detector/test_fresh_wallet.py` and
  `tests/detector/test_scorer.py` — two postures, asserted jointly:
  **pre-T027 (default, FR-007c)**: the unknown-age low-activity classification and nonce are recorded,
  but the assessment has `wallet.group_status = unqualified_pre_T027`, wallet confidence `None`, empty
  wallet factors, wallet contribution `0`, the group not counted in `signals_triggered`, bonus `1`, and
  the rendered output never presents the wallet as a scoring signal;
  **post-T027 (rule under test for when the gate opens)**: the unknown-age candidate has confidence
  exactly 0.50 (never lower or higher), no age/new-wallet/large-trade bonus, low-activity factor.
  Both postures also assert JSON `wallet_is_fresh` (`detector/models.py:124`), persisted
  `WalletProfileDTO.is_fresh` (`pipeline.py:680`), the rendered label, PLUS the boundary-10 /
  nonce-9 override mismatch (FR-007c/008/010, SC-003/006, D2). Joint assertion, not separate
  label checks. **Gate split (round-4 N2)**: the pre-T027 half lands with the 004 implementation; the
  post-T027 half lands in the gate-opening change with T015b/T019b, after a T027 PASS receipt.
  *P4 pre-T027 receipt (partial, stays unticked until T027)*: `pipeline_components.py` wires `fresh_threshold=settings.detector.fresh_transaction_boundary` into `WalletAnalyzer`; `FreshWalletDetector.evaluate` normalizes `profile.is_fresh` and `profile.fresh_threshold` to `fresh_transaction_boundary`; `tests/detector/test_freshness_closure.py` jointly asserts the pre-T027 unknown-age low-activity posture and the boundary-10 / nonce-9 override mismatch across classification, 004.1 envelope, `FreshWalletSignal.to_dict()`, persisted `WalletProfileDTO`, and `AlertFormatter`.
- [ ] T009d [US1] Table-driven detector tests in `tests/detector/` (extend
  `test_fresh_wallet.py`, `test_size_anomaly.py`, `test_scorer.py`): default/override/equality
  boundary fixtures (nonce exactly `B`, age exactly 48h, score exactly 0.80, ratio exactly
  0.02), transaction-override-3-3 / transaction-override-10-9 counterexamples, **all eight volume
  states and every reason** (FR-005a; the 65 cases of `evidence/replay-live/cases.json` are the table,
  including the §1.1c `out_of_range` bound of DECISION D4, the `1e400` number/string pair and the fractional
  ages 0.5 / 599.999999 / 600.000001 / 600.5 / −0.000001 s, with ages computed exactly from aware datetimes),
  `volume_impact` as the exact quotient rounded once (data-model §3; a ratio above 28 digits must not raise),
  niche modifier incl. the D3 (d) rule (decided 2026-10-20: category fallback only when no volume value was observed, i.e. `unavailable`/`missing`, and the category is real metadata; the lookup-failure case and every observed-value state give no size signal), threshold equality (FR-001–011, FR-015, SC-001–003)
  *Layer 4 note (partial, stays unticked)*: `tests/detector/test_reachability.py` (T028) scores the 65 replay-live
  cases through the real size detector and scorer and compares them with the committed rows; their volume states
  are still classified by the replay script's precedence table, not by `detector/volume_state.py`, so the
  "all eight volume states through the detector" leg is not claimed by that test.
  *P5 pre-T027 receipt (partial, stays unticked until T027)*: `tests/detector/test_size_volume_evidence.py` now runs all 65 `evidence/replay-live/cases.json` cases (all eight volume states and every reason) through `SizeAnomalyDetector.evaluate` (`detector/volume_state.py::size_volume_evidence`) and `RiskScorer.assess`, plus `size_volume_threshold` strict-`>` and `alert_threshold` inclusive-`>=` boundary overrides.
- [x] T010 [US1] Deterministic pipeline test (extend 003 harness in
  `tests/integration/test_end_to_end.py`) proving the same source values + availability
  flags in analysis, scoring, persistence, and formatted dry-run output; per-participant
  observations sharing one transaction evaluated as separate wallet-bearing trades, never
  collapsed before profiling (FR-016/021, SC-006)
  *Layer 4 receipt (ticked)*: lives in T022. `test_end_to_end_dry_run_pipeline` captures the real detailed
  formatter's input and output (`RecordingFormatter`) and asserts the volume state, size confidence, score and the
  unknown-age flag agree across the scored assessment, the 004.1 document, the row columns and the rendering;
  `test_end_to_end_volume_less_journey_scores_each_participant_below_threshold` publishes two participant rows of
  one transaction and asserts two separately evaluated rows sharing one `trade_id`.
- [x] T011 [US1] Additive evaluation entry point in `src/polymarket_insider_tracker/detector/`
  (new `evaluation.py`; shared helper with `analyze` — no second acquisition) returning
  immutable wallet/market evidence including known-nonqualifying inputs; evidence flows
  `SignalBundle` → `RiskAssessment` → `_persist_assessment` → `alerter/formatter.py`
  (FR-003–005). Signature and clock per contracts/detector-api.md §2 (`evaluate(..., evaluated_at)`,
  injectable `clock`), explicit `daily_volume` rule §3, `Decimal | None` measured companions §4
  *Layer 3 receipt (partial, stays unticked; only what T017 needs)*: `detector/evaluation.py` holds frozen
  `WalletEvaluation`/`SizeEvaluation`/`TradeEvidence`; `FreshWalletDetector.evaluate(trade, *, evaluated_at)` and
  `SizeAnomalyDetector.evaluate(trade, *, evaluated_at, daily_volume, book_depth)` share one acquisition with the
  `analyze` wrappers (which read the injectable `clock` once per trade); the pipeline reads one instant per trade
  for both detectors and carries the evidence `SignalBundle` → `RiskAssessment` → `_persist_assessment`
  (`tests/detector/test_evaluation.py`).
  *P3 completion receipt*: `SizeAnomalySignal` gains `volume_impact_measured: Decimal | None` and `book_impact_measured: Decimal | None = None` (§4), resolved from `volume_evidence` when omitted and serialized in `to_dict()`; `SizeAnomalyDetector._signal` passes measured companions; `assessment_row.py` maps companions to SQL `NULL` when unmeasured; `alerter/formatter.py` formats single `Size vs 24h volume` line without measured zero.
- [x] T012a [US1] `ingestor/gamma_client.py`: injectable clock; `_fetch_page_payload` returns items +
  `acquired_at` at response-body receipt; page tuples survive `_fetch_all_pages`/`_aggregate_pages`;
  `GammaMarketStats` gains `acquired_at`, `volume24hr_present`, `volume24hr_raw` (decoded JSON value, semantic
  preservation), `daily_volume_source`; duplicate-id rule; new `crawl_active_markets()` with
  `pages_ok/pages_failed/truncated/started/finished`; `get_active_market_stats()` unchanged for callers
  (FR-004/004b/005, F09, F12). Tests: table over page-failure positions, duplicate ids across pages,
  every raw JSON type, plus the §1.1a cases: `NaN`/`-Infinity` tokens (`$nonfinite` tag), a nested non-finite
  float, a > 256-byte value and a reserved-key object (`$truncated` marker, each reason), all stored as
  validated in `contracts/scoring-config-004.1.{nonfinite,truncated}.example.json`.
- [x] T012b [US1] `ingestor/metadata_sync.py`: separate Gamma refresh loop writing a per-market volume record
  (TTL 1,200 s) on its own cadence (default `S_g = 180 s`); `_fetch_gamma_stats` reports
  `gamma_fetch_failed` instead of `{}`; `get_market` miss path writes the CLOB record set-if-absent and
  no volume claim; the read path merges the volume record into `MarketMetadata` (FR-004a/004b, F07, F08, F10).
- [x] T012c [US1] `ingestor/models.py::MarketMetadata.to_dict/from_dict`: nullable provenance fields,
  legacy records (value without provenance) read as `unqualified/no_provenance`; the generic
  `last_updated` is never a stamp source (FR-004b, F11).
- [ ] T012d [US1] Freshness evidence tests: *Unticked: the deterministic test (0 flakes under load) does not exercise the loop's decoupling from a slow CLOB; item (1) stays open.* (1) a fake-clock steady-state test that runs the real loops for
  several cycles with a slow CLOB fake (D = 204 s) and asserts no `stale` volume while the Gamma loop is
  healthy; (2) the bound `S_g + 2g + w_g <= 600` asserted from measured fake durations; (3) cache-miss
  race: miss-path write after a sync write leaves the stamped record intact; (4) real-Redis TTL/expiry
  parity covering `stale` then `unavailable/no_volume_record`; (5) legacy-record upgrade. Lands with
  T012a–c. T012 has **no** dependency on T011 (the detector entry point consumes this, not the reverse).
  *Layer 2 receipt (partial, stays unticked)*: items (2), (3), (5), the fake-clock-free independence check of (1) and
  the fakeredis form of (4) are in `tests/ingestor/test_gamma_stamps.py`, `test_gamma_volume_refresh.py` and
  `test_volume_store.py`; the real-Redis expiry journey of (4) and the slow-CLOB `D = 204 s` fake-clock run of (1)
  are not written yet.
  *Layer 4 receipt (partial, stays unticked)*: (4) real-Redis TTL/expiry now runs in the services profile
  (`test_a_real_redis_volume_record_reads_available_then_stale_then_expires`, re-exported by
  `test_redis_contract.py`): product TTL 600 < ttl <= 1200, `available` at 30 s, `stale` at 601 s, then
  `unavailable`/`no_volume_record` after real expiry. The slow-CLOB `D = 204 s` fake-clock loop run of (1) is still
  not written: the deterministic manual-clock suite in `tests/ingestor/test_gamma_volume_refresh.py`
  (`test_slow_clob_steady_state_sample_is_available_every_cycle`,
  `test_slow_clob_ages_each_sample_by_the_clob_crawl_duration`,
  `test_slow_clob_steady_state_measures_the_impact_every_cycle`,
  `test_slow_clob_is_crawled_once_per_cycle_and_once_degraded`,
  `test_gamma_is_crawled_once_per_cycle_and_once_degraded`,
  `test_degraded_gamma_leaves_the_volume_stale`,
  `test_degraded_gamma_gives_the_older_than_600s_reason`,
  `test_degraded_gamma_measures_no_volume_impact`,
  `test_degraded_gamma_emits_no_signal`) drives `refresh_once()` and `force_sync()` by hand on a `ManualClock`. Each
  sample is evaluated 204 s after its Gamma stamp (the CLOB crawl), so the 600 s rule is exercised with 0 flakes under
  load, without running the real sleeping CLOB and Gamma loops; item (1) decoupling stays open.

## Phase 4: US2 Operational vs research modules [US2] (future implementation)

- [x] T013 [US2] Capability-consistency tests (`tests/detector/test_sniper.py` scope +
  scorer/formatter surfaces): operational core only (fresh/low-activity + size + niche
  modifier); sniper experimental; funding enrichment-only; no backtest claims (FR-001/006/012–014, FR-018, SC-004/007)
  *P4 receipt*: `tests/detector/test_capability_consistency.py` verifies operational core only, book-depth non-operational, sniper module experimental and omitted from live pipeline, funding tracing best-effort enrichment only, and research-only alert wording with no executable backtest CLI options (FR-001/006/012–014, FR-018, SC-004/007).
- [x] T014 [US2] Documentation/skill updates (README, CHANGELOG, sample alert, example env,
  architecture text, docstrings, tracked skill) distinguishing
  operational/enrichment/experimental/deferred (FR-017/018, SC-007). Depends on T013.
  *P5 receipt*: `README.md`, `CHANGELOG.md`, `.env.example`, and module docstrings (`detector/__init__.py`, `profiler/__init__.py`, `profiler/funding.py`) updated distinguishing operational scoring, pre-T027 non-scoring observation, best-effort enrichment, and experimental library, including truthful sample alert and reachability disclosure (and noting that the obsolete tracked skill draft was previously removed in PR #119 / `specs/audit/docs-pruning.md`).

## Phase 5: US3 Coherent scoring contract [US3] (future implementation)

- [x] T015a [US3] **Pre-T027 (ships with 004; not gated by T027)** threshold/bonus/override tests in
  `tests/detector/test_scorer.py`: default 0.80 equality (inclusive `>=`, 0.001 quantum),
  effective-threshold recording, 3+ branch removed with the `multi_signal_bonus_3` neutral key retained,
  the one-scoring-group posture (bonus `1`, `signals_triggered ≤ 1`, wallet contribution `0`), override
  reconstruction within rounding, and every row written as `004.1` (FR-002/003/007c/011, SC-005)
  *Layer 3 receipt (partial, stays unticked)*: the one-scoring-group posture (bonus `1`, wallet contribution `0`,
  `signals_triggered ≤ 1`), the removed 3+ branch with the neutral `multi_signal_bonus_3` key, the 0.80 default and
  the override alert are covered in `tests/detector/test_scorer_g1.py`, `test_scorer.py` and `test_alert_path.py`.
  **Not done**: writing every row as `004.1` (T017) and the effective-threshold reconstruction from a `004.1` document;
  rows still carry `scoring_algorithm_version` `003.1`.
  *Layer 3 review round 1 receipt (ticked)*: every pipeline row is written as `004.1`, and the default (`0.800`) and
  override (`0.400`, alerting) thresholds reconstruct from the stored document and equal `threshold_at_eval`
  (`tests/integration/test_scoring_config_rows.py`).
- [ ] T015b [US3] **Post-T027 (gated by a T027 PASS receipt; lands in the gate-opening change)**: the
  reachable two-group 1.2 bonus with a scoring wallet group on the default configuration, rows written as
  `004.2` (contracts/scoring-config.md §2a), and the post-T027 reachability ceilings of T028 (FR-011)
- [x] T016 [US3] Exclusive-boundary + deprecated-alias migration (`detector/fresh_wallet.py`,
  `config.py`) with additive nullable-impact serialization (`detector/models.py`,
  `scorer.py::_extract_size_diagnostics`, `alerter/formatter.py`,
  `alerter/channels/*`): `volume_impact_measured`/`book_impact_measured`, never measured
  zero; formatter gains the single `Size vs 24h volume` line; persistence writes the measured companion
  (None ⇒ NULL) instead of `round(float,4)` (`pipeline.py:913-915`); alias table incl. negative `max_nonce`
  `ValueError` (FR-005/009, F18–F21)
  *P2 + P3 completion receipt*: P2 completed exclusive-boundary migration and DetectorSettings wiring; P3 completed nullable measured companions on SizeAnomalySignal, assessment_dto mapping (None => NULL), and detailed AlertFormatter volume line.
- [x] T017 [US3] Versioned `004.1` envelope persistence reusing 003 schema/harness
  (`storage/models.py`, `storage/repos.py`, `pipeline.py::_persist_assessment`); old `003.1`
  / legacy-unversioned rows read unchanged with version-specific semantics (FR-020, SC-006).
  Depends on T011. Includes: the version-dispatched reader of `contracts/scoring-config.md` §3
  (unknown version raises, column/`evidence_schema` mismatch is a corrupt row), the exact
  `scoring-config-004.1.schema.json` as conformance fixture (a test validates real persisted rows against
  it, as `scripts/spec004_evidence/check_envelope.py` does for the examples), detector-failure rows with
  `evaluation_evidence: null` + `detector_failures`. The contract text of slice 003
  `assessment-storage.md` §4 is already amended (versioned union); T017 only implements it and
  must not reopen that text.
  *Layer 3 review round 1 receipt (ticked)*: `detector/evidence_document.py` composes the document at persist time
  (`assessment_row.py`, called by `pipeline.py::_persist_assessment`; no DDL); new rows carry `004.1`, `003.1` and
  legacy rows are untouched. `tests/integration/test_scoring_config_rows.py` validates real persisted rows against
  `scoring-config-004.1.schema.json` plus `check_envelope.reconstruct`, reads them back through
  `read_scoring_config`, covers the detector-failure row (`evaluation_evidence: null` + `detector_failures`) and a
  wallet retrieval failure, and reads a stored `003.1` row back byte-identically. The reader now accepts a verbatim
  finite JSON number in `size.volume24hr_raw` only (data-model §1.1a; Gamma sends a number) and still rejects a float
  anywhere else. Depends on the partial T011 above for its evidence.

## Phase 6: Cross-cutting evidence (future implementation)

- [x] T018 Bounded current Gamma field/schema qualification receipt (read-only; R01 limits preserved)
  *2026-12-18 receipt*: [two anonymous GETs, no observed schema drift](evidence/t018-gamma-schema-receipt.md); R01 unit and freshness limits remain.
- [ ] T019a Full pipeline/storage/output/failure/restart/integration evidence per
  `quickstart.md` journey scenarios 1–10 (SC-001–008) **in the pre-T027 posture**: the completion evidence of
  the 004 release, not gated by T027. Depends on T010, T015a, T016, T017 and the pre-T027 literals of
  T021–T026. The SC-005 display requirement is implemented for every formatter surface;
  see `evidence/implementation-validation.md` and `tests/alerter/test_threshold_display.py`.
  T019a remains unticked pending the service-backed T025 and T026 journeys.
  *P6 receipt (qualified, historical)*: Pre-T027 journey evidence for quickstart.md scenarios 1–12 and SC-001–SC-009 is recorded in specs/004-truthful-detection-contract/evidence/implementation-validation.md. SC-005 display was open, so T019a was not complete.
  *2026-12-16 correction*: display is implemented; service-backed journeys remain outstanding.
- [ ] T019b The same journeys **in the post-T027 posture** (`004.2` rows, scoring wallet group), run in the
  gate-opening change. Depends on a T027 PASS receipt, T015b and the post-T027 literals of T021–T026.
- [x] T020 Real PostgreSQL/Redis parity + migration downgrade exercise (disposable DB only)
  *Existing CI receipt (2026-12-18)*: [PostgreSQL and Redis required checks](https://github.com/pselamy/polymarket-insider-tracker/actions/runs/50218501321/job/154880040523) on main ancestor `ba4bcf9b1f06ece28f0f711dc715908d9a545040` passed the 52-case real Redis contract, including real PostgreSQL stamped/volume-less persistence, old-row reads and Redis expiry; its services profile also upgraded, downgraded and re-upgraded a disposable PostgreSQL database with cleanup, and the separate relationships schema round trip passed. No T020 service exercise was run on this host. This evidence does not complete T019a.
  *Whole-schema completion (2026-12-18)*: The [services receipt](evidence/t020-services-receipt.md#whole-schema-completion-2026-12-18) records the passing main CI test of downgrade to base and re-upgrade of the entire reflected schema.
- [ ] T027 **ENTRY GATE for the wallet group** — wallet-subject qualification receipt (needs explicit
  authorization for read-only anonymous probes; Patrick authorised Part B on 2026-10-25 and its run 1
  ran on 2026-10-26/27; no Part A probe has run). No implementation task
  that lets the wallet group contribute to a score (the post-T027 halves of T009c and T009d, T015b, T019b
  and the post-T027 literals of T021–T026) may merge until this
  receipt exists and records what the proxy-address nonce measures; until then the wallet group is
  non-scoring (spec FR-007c). **Acceptance rule: `research.md` R09a**, fixed before any probe runs.
  Part A (nonce): random sample of N = 200 proxy addresses from the ≥ $1,000-trade frame of the first
  hour of a 24 h window; ground truth = trades captured by the supported all-participant ingestion
  (`takerOnly=false`) over intervals proven complete (≥ 20 h, loss intervals excluded); per address
  `n0`/`n1` (`eth_getTransactionCount` at sampling and at +24 h), `eth_getCode`, and counted trades `k`.
  Coverage: ≥ 150 complete, ≥ 50 with `k ≥ 1`, ≥ 30 heavy with `k ≥ B` (`B` = captured FR-009
  boundary, default 5, recorded in the receipt). **PASS** iff tracking rate
  M1 = share of active addresses with `n1 − n0 ≥ 1` is ≥ 0.95 **and** false low-activity rate
  M2 = share of heavy addresses with `n1 < B` is ≤ 0.02, overall and for every judged contract/EOA
  (stratum, metric) pair: M1 is judged in a stratum with ≥ 20 active addresses, M2 in one with ≥ 10
  heavy addresses; below that (including a zero denominator) the metric is reported, not judged.
  Part B needs no RPC read and may run first (Claude round 5 expects Part A to fail for contract-account
  proxies; unverified). Part B (only if D1a selects O2 or O6, or D1b selects G3), under protocol
  **R09a v2** (cursor pagination, revised 2026-10-22; v1's `limit`/`offset` rules are superseded):
  per-user query with `taker_only=false`, `start=1`, cursor-only paging and identical filters on every
  page (≤ 1,000 requests); recall ≥ 0.99 aggregate and ≥ 0.95 per active address, zero ordering
  violations, every incomplete walk detected (complete history = ends on `next_cursor = null` and
  `has_more = false` with no error or interruption), earliest trade stable across two complete-history
  reads ≥ 1 h apart, and the R09a Q5 low-activity boundary check (owner-adopted addition, 2026-10-21):
  missing data may only move an address to `unknown`, never across `B`. **Part B run 1 (window
  2026-10-26/27): FAIL on Q1** (aggregate 0.845, minimum 0.315). Every miss is in one of 4 addresses whose
  read-1 walk stopped at 10 pages (10,000 rows): the run's own 10-page cap, which is also the deepest
  the API was asked for (whether `/v2/trades` serves rows past depth 10,000 is unverified). Recall is 1
  for the other 170 active addresses, and Q2, Q3, Q4 and Q5 pass. Receipt: `evidence/t027-partb-run1.md`. The gate stays closed; whether the FAIL
  stands or a re-walk of the capped addresses is authorised is Patrick's decision.
  **Part A is diagnostic only for O6/G3** (owner decision 2026-10-21, decision-packet.md): it is kept
  as a record and for the EOA stratum, and neither its PASS nor its FAIL is a dependency of O6 or G3.
  **FAIL or INCONCLUSIVE keeps the gate closed** (`unqualified_pre_T027`, shipped posture unchanged);
  the nonce is never scored and the recommended path becomes D1b G3 with D1a O6 (needs Part B PASS and
  O6's own spec text and source task); if Part B also fails, D1a/D1b go back to Patrick. Only a Part A
  PASS (or, under G3, a Part B PASS together with O6's reviewed spec text) lets a reviewed change set
  `wallet_group_status = qualified`. Under G3 this is tightened by the owner decision of 2026-10-21:
  the group stays non-scoring until a Part B PASS under R09a v2 **and** the reviewed O6
  implementation, its versioned evidence contract and post-gate journey tests are merged; the PASS
  receipt alone flips no configuration. The receipt (parameters, window,
  coverage intervals, seed, per-address table, per-stratum metrics, request counts, verdict) is checked
  in under `evidence/`. Until it exists the wallet group stays described as "low transaction count on
  the proxy address" (spec FR-007a/b). (F01, F02, R4-B2)
- **Follow-up O6 (owner-adopted 2026-10-21; NOT a slice-004 task, no task ID assigned, existing IDs
  unchanged)** — the follow-up slice that implements D1a = O6 under D1b = G3 (decision-packet.md,
  "Owner decision, 2026-10-21 (Patrick)"). One per-user public Polymarket trade-history query, walked
  per `research.md` R09a v2, supplies both activity (count of distinct public Polymarket trades for the
  proxy wallet) and "Polymarket trading age" (never "wallet creation age"; only from a complete
  history). Incomplete history yields age and activity `unknown`, never "new" or "low activity".
  **Boundary requirement (owner-adopted addition, 2026-10-21)**: an explicit test around the
  low-activity boundary `B` (captured FR-009 boundary `DETECTOR_FRESH_TRANSACTION_BOUNDARY`, default 5,
  strictly fewer than `B` is low activity; spec.md FR-009, `research.md` R04): a wallet with exactly
  `B` known trades MUST NOT be classified low-activity when one trade is missing from a page — missing
  data can only move a wallet to `unknown`, never across the low-activity boundary — and a wallet with
  exactly `B` trades in a complete history is not low activity. This is exact for walk-detectable loss
  (dropped, errored or interrupted pages; no terminal page); a row silently missing from a page of a
  walk that still ends on the terminal condition is not detectable by the walk and is bounded only by
  the R09a v2 Q5 (b) ground-truth cross-check and Q1 recall. The wallet group stays non-scoring
  until a T027 Part B PASS under R09a v2 **and** this implementation, its versioned evidence contract
  and post-gate journey tests are merged; the PASS receipt alone flips no configuration. Scoring
  ceilings for O6 are recomputed and verified by replay, not inherited from the nonce-based table.
- [ ] T029 [US3] Default-alert-path disclosure (FR-022a). Add the typed live evidence capability value
  (`wallet_group_status` and `wallet_age_source` as code constants, `unqualified_pre_T027` and `none` on
  main; book depth `non_operational`) and one pure function that returns the alert-path report
  (`status`, quantized `threshold`, `ceiling`, both capability fields) from that value plus
  `DETECTOR_ALERT_THRESHOLD`, computing each producible class's best case through the real scorer
  combination. T028 regenerates `evidence/reachability.md` with the same function. Wire the report to
  the three surfaces of FR-022a: the startup `WARNING`/`INFO` record beside `pipeline.py:407-412`, the
  `Alert Path:` line in `print_config_summary` (`__main__.py:173-189`, so `--config-check` shows it too),
  and the additive `alert_path` object in `HealthMonitor._build_health_body` (`ingestor/health.py:658-679`),
  set by the pipeline on the monitor created at `pipeline.py:175`. Tests (no mocks; `caplog`, the real
  aiohttp test client used by the existing health tests, captured stdout) assert: (a) default 0.80,
  pre-T027: `unreachable`, ceiling `0.450`, the `WARNING` record, the console line and the `/health`
  field; (b) threshold `0.45`: `reachable` (the `>=` boundary), `INFO` only; (c) `qualified` with age
  source `none`: ceiling `0.780`, `unreachable` at 0.80; (d) `qualified` with an operational age source:
  ceiling `0.972`, `reachable`; (e) the `/health` overall status, HTTP code, `/ready`, `/live` and
  `/metrics` are identical with and without an unreachable path; (f) `--config-check` prints the line
  without network access. Lands with T028.
  *Layer 3 receipt (partial, stays unticked)*: the pre-T027 half is implemented and tested in
  `detector/alert_path.py`, `ingestor/alert_path_health.py` and `tests/detector/test_alert_path.py`: cases (a), (b),
  (e), (f) and the three surfaces. **Not done**: cases (c) and (d), which need the `qualified` wallet status of the
  gate-opening change (T015b), and the T028 regeneration of `evidence/reachability.md` from the shared function.
  *Layer 4 receipt (stays unticked)*: the T028 regeneration landed (see T028); cases (c) and (d) still wait
  for T015b.
- [ ] T030 [US3] **NOT IN SCOPE (D2 = R0 decided 2026-10-20; R5 not selected; this task is dropped and stays unticked)** — **Only if DECISION D2 selects R5** — assessment-only delivery suppression (FR-022b,
  SC-010). Add the typed code constant `release_posture` (`alert_capable` | `assessment_only`; no
  setting, no environment variable) and make `_score_and_alert` / `_handle_above_threshold`
  (`pipeline.py`) skip formatting and `AlertDispatcher.dispatch` entirely under `assessment_only`,
  persisting the scored row once with `delivery_disposition = assessment_only` (or `below_threshold`).
  Add `assessment_only` to the 003 disposition vocabulary in
  `specs/003-safe-observable-operation/contracts/assessment-storage.md` in the same change. Extend the
  T029 report with status `assessment_only`. Tests (no mocks; the channel-scoped `FakeChannel` pattern of
  `tests/alerter/test_deduplication.py:35` and the shared Redis fake, plus one real-Redis service journey):
  table-driven over threshold {0.80, 0.45, 0.40, 0.000} × {dry-run, real mode} on the T021 stamped-volume
  fixture, assert zero channel sends, zero deduplication keys, `alerts_sent == 0`, the persisted
  disposition, the computed `should_alert` and `threshold_at_eval`; plus the three FR-022a surfaces
  showing `assessment_only` and an unchanged `/health` status/HTTP code. Under R5 the T021–T026
  qualifying journeys assert disposition `assessment_only` instead of `dry_run` (`dry_run_assessment`,
  `tests/integration/_journey_harness.py:166`, gains the expected disposition as a parameter, still
  strict). **If D2 selects R0 this task is dropped**, delivery stays unchanged, and the T021 journeys at
  `alert_threshold=0.4` are the only end-to-end proof of the delivery stage; no journey proves delivery
  on the shipped 0.80 configuration, because nothing live reaches it.
- [x] T028 [US3] Reachability regression test (`tests/detector/test_scorer.py` or a new
  `tests/detector/test_reachability.py`): recompute the ceilings in `evidence/reachability.md` for both
  wallet postures (pre-T027 default: 0.450 niche / 0.175 not niche / 0.120 / 0.000; post-T027:
  unknown-age 0.780, not-niche 0.450/0.642, etc.) from the real `FreshWalletDetector`,
  `SizeAnomalyDetector` and `RiskScorer`, so any weight/cap/bonus/threshold change fails loudly (FR-022,
  SC-009). Also add the 65 `evidence/replay-live/cases.json` cases to the table-driven suite.
  *Layer 4 receipt*: `scripts/spec004_evidence/real_scoring.py` scores every grid point and replay case through
  the real `SizeAnomalyDetector.evaluate`, `FreshWalletDetector.evaluate` and `size_group_score` (the function
  `detector/alert_path.py` uses); `reachability` fails unless its default-posture ceiling equals
  `alert_path_report(0.80).ceiling`. `tests/detector/test_reachability.py` recomputes the pre-T027 ceilings
  (0.450/0.175/0.120/0.000 per class and band), the post-T027 scenario ceilings (0.780, 0.450, 0.384, 0.200,
  0.924, 0.972, 0.642, 0.828), the 0.541 unknown-age break-even, and the 65 replay-live cases against the
  committed rows. The post-T027 scenario is composed from the scorer's weights, quantization and bonus because
  main does not wire it (T015b). Regeneration corrected two values of the retired copied model, which skipped
  the product's 0.0001 ratio rounding (sensitivity 28 -> 27 at 0.40; `live-below-wallet-min` size confidence
  0.417 -> 0.416); no ceiling or verdict changed (`evidence/source-refresh-f2e2167.md`, twelfth refresh).

## Phase 5b: V2 journey suites (added 2026-10-19; future implementation)

Data API V2 is the live ingestion contract on main (`d647adf` default, `bfc1a10` real-service
acceptance), so these five suites plus the shared harness are 004 obligations, not a separate
pending concern. Their fixtures all use `FakeEth(transaction_count=0)` (unknown age), a market
with `daily_volume=None` in category `science`, a $3,250 trade (5000 × 0.65,
`tests/integration/_journey_harness.py:61-76` `make_sample_trade_event`) and `alert_threshold=0.4`. Today that scores
`(0.700·0.40 + 0.200·0.35 + 0.200·0.25)·1.2 = 0.480` ≥ 0.4. Under the 004 unknown-age rule
(confidence exactly 0.50, no brand-new bonus) the same fixture scores
`(0.500·0.40 + 0.200·0.35 + 0.200·0.25)·1.2 = 0.384 < 0.4` (replay `core-w2-m1`) once the wallet
group may score, and in the default pre-T027 posture (FR-007c: wallet non-scoring, one group, no bonus)
`0.200·0.35 + 0.200·0.25 = 0.120 < 0.4`. Either way `should_alert` becomes `False` and
`delivery_disposition` becomes `below_threshold` (`pipeline.py:792-797`), which fails `dry_run_assessment`
(`tests/integration/_journey_harness.py:166-173`). The literals below are for the **pre-T027 default
posture** (the posture 004 ships in); the post-T027 values are given in parentheses and become the
asserted values only in the reviewed change that opens the gate after T027. The change must be made
deliberately, not by loosening the assertion:

- [x] T021 [US1] `tests/integration/_journey_harness.py` + `tests/integration/test_end_to_end.py::TestEndToEndPipelineHarness::test_end_to_end_dry_run_pipeline` (uses the `niche_market` fixture):
  add a fixture builder for a market whose Gamma volume carries a fresh acquisition stamp
  (state `available`, e.g. $10,000 so a $3,250 trade has ratio 0.325, saturating the 3× cap:
  volume confidence 0.5 × niche 1.5 = 0.75, score pre-T027 `0.75·0.35 + 0.75·0.25 = 0.450`, one group,
  bonus 1; post-T027 `(0.5·0.40+0.75·0.35+0.75·0.25)·1.2 = 0.780`, two groups).
  The dry-run journeys use it so they keep proving "one qualifying assessment, zero deliveries,
  zero dedup keys" at `alert_threshold=0.4` (0.450 ≥ 0.4 pre-T027). Keep `dry_run_assessment` strict.
  *Layer 4 receipt (ticked)*: `stamped_volume_market` in `_journey_harness.py` (layer 3) is used by every
  dry-run journey; `test_journey_harness_characterization` pins it.
- [x] T022 [US1] `tests/integration/test_end_to_end.py`: replace the pinned `"003.1"` (`:183`)
  with the 004.1 identity, keep one deliberate **negative** journey on the volume-less fixture
  asserting score 0.120 (post-T027: 0.384), `signals_triggered == 1`, `should_alert is False`,
  `delivery_disposition == "below_threshold"` and that the persisted evidence says
  `volume_state=unavailable` / age unknown / `wallet.group_status=unqualified_pre_T027`; add the FR-016
  same-evidence assertions (analysis → score → row → dry-run render) and the FR-021
  two-participant assertion (T010 lives here).
  *Layer 4 receipt (ticked)*: `test_end_to_end.py` asserts the 004.1 identity through the schema reader
  (`read_row`), the negative volume-less journey (0.120, one group, `below_threshold`, `volume_state=unavailable`,
  age `unknown`, `unqualified_pre_T027`) and the T010 assertions.
- [x] T023 [US1] `tests/integration/test_v2_journey.py` (explicit V2 URL, threshold 0.4):
  switch to the T021 stamped-volume market for the qualifying path; assert the row's
  `scoring_algorithm_version`, `threshold_at_eval == 0.400` and recomputable score; keep
  `test_journey_harness_characterization` (`:53`) in sync with the new fixture builder.
  *Layer 4 receipt (ticked)*: `test_end_to_end_dry_run_pipeline_v2` asserts `004.1`, `threshold_at_eval`
  `0.400` and recomputes `0.450` from the stored document (schema + reconstruction rules, then the weights).
- [x] T024 [US1] `tests/integration/test_v2_default_journey.py` (default URL, no env): same
  fixture change; replace `"003.1"` at `:55` with the 004.1 identity and additionally assert the
  evidence envelope parses under the contract schema (`contracts/scoring-config.md`).
  *Layer 4 receipt (ticked)*: the default-URL journey also asserts `contract_errors(...) == []` against
  `contracts/scoring-config-004.1.schema.json` and the reconstruction rules.
- [x] T025 [US1] `tests/integration/test_v2_default_journey_services.py` (real Redis/services):
  replace `"003.1"` at `:139`; the stamped-volume market must be served through the real Redis
  metadata cache so the 0-600 s rule is exercised with real expiry, not only with a fake clock.
  *Layer 4 receipt (pending services CI)*: the journey stores the stamped volume as the real Redis volume
  record (product TTL) beside volume-less CLOB metadata and asserts `available`/`10000`/`0.450` from the row; the
  expiry leg is the T012d (4) test above. Ticked only once the services job passes on the PR head (no local
  PostgreSQL role was available to this run).
  *Services receipt (2026-10-21)*: "PostgreSQL and Redis required checks" passed on PR #204 head `5a7f3dc`
  (https://github.com/pselamy/polymarket-insider-tracker/actions/runs/39581900097/job/119161266689): `tests/integration/test_redis_contract.py` 52 passed, 0 skipped, including
  `test_v2_default_journey_through_real_postgres_and_redis` and
  `test_a_real_redis_volume_record_reads_available_then_stale_then_expires`.
- [x] T026 [US3] `tests/integration/test_postgres_journey.py` (real PostgreSQL): replace the
  hard-coded expectations `_EXPECTED_FRESH_WALLET_CONFIDENCE = 0.700`,
  `_EXPECTED_SIZE_ANOMALY_CONFIDENCE = 0.200`, `_EXPECTED_WEIGHTED_SCORE = 0.480`
  (`:65-73`), `_EXPECTED_SCORING_CONFIG` (`:75-85`; exact dict equality, incl. the
  `multi_signal_bonus_3` key) and `"003.1"` (`:175`) with literals recomputed from the final
  contract. Pre-T027 default posture on today's volume-less fixture: wallet confidence `None` with
  `group_status = unqualified_pre_T027`, size confidence 0.200, weighted score 0.120, one group;
  on the T021 stamped-volume fixture: size 0.750, score 0.450 (post-T027: wallet 0.500 and 0.384 /
  0.780 respectively). The stored `scoring_config` becomes the 004.1 envelope and the assertion must parse
  it with the schema's reader dispatch and also read a seeded `003.1` and a
  `legacy-unversioned` row unchanged (no migration, disposable DB only).
  *Layer 4 receipt (pending services CI)*: parametrized stamped (0.750/0.450, `dry_run`) and volume-less
  (0.200/0.120, `below_threshold`) cases; the document's `wallet.confidence` is null with
  `unqualified_pre_T027`. The scalar `fresh_wallet_confidence` column keeps the detector's raw `0.700` as
  non-scoring evidence, as layer 3 pinned it (`test_scorer_g1.py`); changing that column is not done here and
  is flagged for review. `test_earlier_rows_read_back_unchanged_in_disposable_postgres` reads a seeded `003.1` and
  a `legacy-unversioned` row back unchanged. Ticked only once the services job passes on the PR head.
  *Services receipt (2026-10-21)*: "PostgreSQL and Redis required checks" passed on PR #204 head `5a7f3dc`
  (https://github.com/pselamy/polymarket-insider-tracker/actions/runs/39581900097/job/119161266689): `tests/integration/test_redis_contract.py` 52 passed, 0 skipped, including
  `test_dry_run_journey_persists_in_disposable_postgres[stamped|volume-less]` and
  `test_earlier_rows_read_back_unchanged_in_disposable_postgres`.

Each of T021–T026 lands with the implementation change that alters its expectation, never after
it (same rule as T009c/T009d/T015a/T015b).

## Dependencies

T009a → T009b/T009c/T009d; T011 → T010/T017; T012a → T012b/T012c → T012d; T012a–c → T011 (market side); T013 → T014; T015a/T016/T017 → T019a; T021 → T022–T026; T027 gates every change that lets the wallet group score: T009c/T009d (post-T027
wallet rules), T015b, T019b and the post-T027 literals of T021–T026 (their pre-T027 literals, T015a and
T019a land with the 004 implementation and do not wait for T027); T022–T026 → T019a; T015b → T019b; T029 → T030 (R5 only), and T030 lands with or before the T021–T026 disposition change;
foundational contract (T003–T008) precedes all implementation. Tests that pin a behavior
(T009c/T009d/T015a/T015b) land with or before the implementation change they cover — never after
as a separate unblocking layer. Parallel-safe pairs after their prerequisites:
T009d with T012a–d (detector vs ingestor tables), T013 with T015a (capability vs scoring).

## Traceability (every FR/SC + 12 story acceptance scenarios)

Full per-requirement table with implementation task(s), named test/scenario obligation, and
future evidence receipt lives in `evidence/implementation-validation.md` §Traceability.
Summary: FR-001–011 → T009a–d/T011/T012a–d/T013/T015a/T015b/T016; FR-012–014 → T013/T014;
FR-015/016 → T009d/T010; FR-017/018 → T014; FR-019 → T002/T019a; FR-020 → T006/T017/T020;
FR-021 → T010; FR-007c → T027; FR-022/FR-022a/SC-009 → T028/T029; FR-022b/SC-010 → T030 (R5 only); SC-001–008 → T009d/T010/T013/T015a/T017/T019a (T015b/T019b repeat them post-T027); 12 acceptance scenarios
(US1-1..4, US2-1..4, US3-1..4) → T009d/T010/T013/T014/T015a/T017/T019a with journey
scenarios 1–10 in `quickstart.md`. No FR/SC/scenario is covered by nominal reference —
each names its task, test file, and evidence receipt.

## Issue #455 case-study evidence

- [x] Add an offline cursor recording contract and detector replay with invented fixtures under
  [the pre-registration proposal](evidence/455-replay-plan.md).
- [x] Record the December 31 owner approval and its trade-only request envelope in the protocol.
- [ ] Record separate owner approval for the shared catalog budget and the target topic tag.
- [ ] Confirm provider collection and retention permission, then obtain and commit the comparison seal.
- [ ] If the pilot estimate exceeds 300 attempts, record approval for the fixed partial wallet run.
- [ ] Run and adjudicate the case and controls, then record results and address the linked issues
  in their own scopes.
