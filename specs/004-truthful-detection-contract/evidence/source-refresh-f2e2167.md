# Source refresh: 46e4192 → 1bdccbc → f2e2167 (2026-10-19)

**Purpose**: the 2026-10-17 packet pinned source hashes and line numbers to main `46e4192`
(replay execution checkout `752a918`). Main moved to `1bdccbc`. This file is an appended
correction: it does not rewrite `replay/summary.json` or the historical receipts, it records
what changed since and whether any conclusion depends on it.

## Second refresh: 1bdccbc → f2e2167

Main moved again (#163, #164, #166: test-scaffold deduplication only). `git diff 1bdccbc f2e2167 -- src`
is empty, so no hash, line pin or scoring conclusion changed. The check tool now reads
`evidence/source-hashes.json` (current-base hashes, regenerated on `f2e2167`); the original
`replay/summary.json` stays the immutable receipt of the replay checkout and is not edited. The
"On 1bdccbc" column below is equally the `f2e2167` value. Tool outputs (`reachability`, `replay_live`,
`check_envelope`) re-ran unchanged.

## Third refresh: f2e2167 → 112a733 (2026-10-19, review round 2)

`git diff f2e2167 112a733 -- src` touches `detector/fresh_wallet.py`, `detector/size_anomaly.py`
and `pipeline.py` only: structural `Protocol` types (`WalletProfiler`, `MarketMetadataSource`,
`SignalDetector`) replace concrete collaborator annotations. No weight, constant, threshold,
comparison, serialized key or runtime behavior changed. Consequences:

- `evidence/source-hashes.json` regenerated for the three drifted files (`base_commit` 112a733);
  `check_source_hashes` exits 0 again. `replay/summary.json` stays the immutable receipt.
- Line pins in `contracts/`, `data-model.md`, `tasks.md`, `decision-packet.md` and the revision
  log moved by the exact diff offsets: `fresh_wallet.py` and `size_anomaly.py` +6 from the class
  definitions down; `pipeline.py` +9 below the `SignalDetector` insertion (e.g. `is_fresh` 671→680,
  persistence `volume_impact` 904-906→913-915, `detector_failure` row 628-647→637-656).
  Constants (`fresh_wallet.py:24-28`, `size_anomaly.py:29`) did not move.
- The immutable "Line pins refreshed" table above describes `f2e2167` and is not rewritten.
- `reachability`, `replay_live`, `check_envelope` re-run unchanged.

## Fourth refresh: 112a733 → 0ddee0b (2026-10-20, review round 3)

`git diff 112a733 0ddee0b -- src` touches `pipeline.py` (the trade callback `Pipeline._on_trade` is
renamed `Pipeline.process_trade`, `pipeline.py:431,581`; no line count changes) and
`storage/database.py` (a new helper outside the scored path). No weight, constant, threshold,
comparison, serialized key or scoring behavior changed, and no line pin cited by this slice moved.
`evidence/source-hashes.json` is regenerated for `pipeline.py` (`base_commit` 0ddee0b);
`check_source_hashes` exits 0. No 004 artifact referred to `_on_trade`. `replay/summary.json` stays
the immutable receipt.

## Fifth refresh: 0ddee0b → f3871cb (2026-10-21, review round 4)

`git diff 0ddee0b f3871cb -- src` (#179) marks Protocol stubs `@abstractmethod` with docstring
bodies in `detector/fresh_wallet.py` (+3 lines from the `WalletProfiler` Protocol on) and
`profiler/analyzer.py` / `profiler/rpc_handle.py`, and removes unreachable wallet-link checks in
`alerter/formatter.py`; `alerter/_channel_delivery.py` gains typing only. `scorer.py` is
byte-identical. No weight, constant, threshold, comparison, serialized key or scoring behavior
changed. `evidence/source-hashes.json` is regenerated for `detector/fresh_wallet.py`
(`base_commit` f3871cb); `check_source_hashes` exits 0. Line pins refreshed:
`detector/fresh_wallet.py` constructor 62→65, `_max_nonce` store 74→83, comparison 153/159→162;
`profiler/analyzer.py` `DEFAULT_FRESH_THRESHOLD` 24→25, address use 168→171,181, `first_seen`
`None` path 180-196→193-201, `_is_wallet_fresh` 210-229→223-242, `nonce >= threshold` 225→238
(some older pins had already drifted; these are re-read against f3871cb). `adf809b` (#178) changes
tests only; test citations in tasks T021–T026 are re-read against f3871cb (round-4 N4).

## Sixth refresh: f3871cb → 3d5ab59 (2026-10-21, review round 5)

`git diff f3871cb 3d5ab59 -- src` (#182, #183) adds one read-only `AlertHistory.retention_ttl`
property in `alerter/history.py`; no hashed file, weight, constant, threshold, comparison,
serialized key or scoring behavior changed, so `evidence/source-hashes.json` keeps every hash and
only its `base_commit` moves to 3d5ab59; `check_source_hashes` exits 0. Tests changed in
`tests/alerter/test_deduplication.py` (`FakeChannel` 34→35, cited by T030) and
`tests/integration/test_pipeline_wiring_characterization.py` (not cited). The journey citations
in T021–T026 (`_journey_harness.py:61,166`, `test_end_to_end.py:183`, `test_v2_journey.py:53`,
`test_v2_default_journey.py:55`, `test_v2_default_journey_services.py:139`,
`test_postgres_journey.py:65,75,175`) were re-read on 3d5ab59 and are unchanged.

## Seventh refresh: 3d5ab59 → 3e2fd42 plus layer 2 (2026-10-21)

Slice 004 layer 2 changes three hashed files, all additively, and `evidence/source-hashes.json` records
the new hashes with `base_commit` 3e2fd42 (layer 1, merged). `scorer.py`, `pipeline.py`,
`detector/fresh_wallet.py` and `profiler/models.py` stay byte-identical, so the scoring arithmetic and
the T002 premise hold.
`ingestor/models.py`: `MarketMetadata` gains the nullable `volume` provenance field and the
`volume_unavailable_reason` field; `to_dict`/`from_dict` carry `volume`, and a legacy bare
`daily_volume` reads as an unqualified observation (T012c). Two `Orderbook`/`Market` expressions were
compacted without changing a value, to keep the file from growing.
`detector/models.py`: `SizeAnomalySignal` gains the optional `volume_evidence` field (default `None`);
`to_dict` is unchanged.
`detector/size_anomaly.py`: a keyword-only `clock`, `_fetch_metadata` also returns the category source,
and `analyze` attaches the volume evidence to the signal. Weights, thresholds, comparisons, niche rule
and confidence arithmetic are untouched (layer 3 owns the scoring change).

## Hash comparison

Command (stdlib only, no `src/` import; exit 1 when any recorded hash drifts):

```bash
uv run python -m scripts.spec004_evidence.check_source_hashes
```

| File (`src/polymarket_insider_tracker/`) | Recorded (`summary.json`) | On 1bdccbc | Disposition |
|---|---|---|---|
| `detector/scorer.py` | `2fd151ee…3904` | same | unchanged |
| `ingestor/models.py` | `28bdadd9…1c11` | same | unchanged |
| `profiler/models.py` | `a4a4a0e4…5be` | same | unchanged |
| `pipeline.py` | `2911f000…0c7` | same | unchanged |
| `detector/fresh_wallet.py` | `edfa1984…1f10` | `030df0ec…2018` | refactor only: batch gather/zip moved to `detector/_batch.py` (#158, `6be456a`) |
| `detector/size_anomaly.py` | `ae189bd0…2918` | `c28253da…0714` | refactor only: same extraction (#158) |
| `detector/models.py` | `854bbd30…38cd` | `94901405…7bd` | refactor only: shared property/serialization helpers (#159, `43099eb`); same keys, values and thresholds (0.7/0.85 inclusive) |

`git diff 46e4192 HEAD -- src/polymarket_insider_tracker/detector/{fresh_wallet,size_anomaly,models}.py`
shows no change to a weight, confidence constant, threshold, comparison, serialized key or
dataclass field. The scoring runtime is therefore unchanged for replay purposes; the replay
corpus/CSV/summary stay valid as the **old-vs-proposed behavioural comparison** they always were.
What changed materially on main is *around* the scoring runtime (see below).

## What did change on main and why it matters to 004

| Change | Commits | Consequence for the contract |
|---|---|---|
| Data API V2 trade acquisition is the default live ingestion (`ingestor/acquisition.py`, `ingestor/v2_*.py`, `ingestor/trade_row_v2.py`; tests assert the unset `POLYMARKET_TRADES_URL` resolves to `OFFICIAL_V2_TRADES_URL`) | `33b8f2a` (#144) decode, `b337309` (#151) opt-in wiring, `d647adf` (#152) default to V2, `bfc1a10` (#156) real-service acceptance | V2 is the live contract, not a pending separate concern. `proxy_wallet` is the participant identity (`trade_row_v2.py:27` → `trade_rows.py:169,251`). See spec Assumptions and research R09. |
| Shared journey harness and V2 journey suites | `b337309` (#151), `d647adf` (#152), `6ac3cd0` (#155 harness extraction), `bfc1a10` (#156); the Postgres journey is older (`0b3b904`, #142) | Their thresholds, expected scores and `"003.1"` assertions change deliberately with 004: tasks T021–T026. |
| Batch/serialization single homes | #158, #159 | Line pins in contracts refreshed; no semantic effect. |
| Everything else in `git diff --stat 46e4192 HEAD -- src` (alerter, profiler `_funding_rpc`, endpoints, retry/attempt modules) | various | Not in the detection score path; `scorer.py` and `pipeline.py` are byte-identical to the recorded hashes, so the persistence/evidence projection described in tasks T017 still maps to the same lines. |

## Line pins refreshed (old → new)

`detector/models.py` `wallet_is_fresh` 78→124; signal float fields 106-107→152-153; direct emission
148-149→172-173; docstring 96-97→142-143. `detector/size_anomaly.py` constructor 60→61.
`config.py` `DetectorSettings` 334→335. `storage/repos.py` 573,617→574,618. Unchanged and
re-verified: `detector/fresh_wallet.py:56`, `pipeline.py:671`, `profiler/analyzer.py:24,210-229`,
`detector/scorer.py:217-220`, `storage/models.py:168`, `ingestor/metadata_sync.py:41-42`.
Pins to line numbers are advisory; the stable references are the `file::symbol` names.

## Staleness check (command and result)

```bash
cd specs/004-truthful-detection-contract
grep -rnE 'models\.py:(78|106-107|148-149)|size_anomaly\.py:60|config\.py:334|repos\.py:573|46e4192|523b0a3|752a918' \
  --include=*.md --include=*.json . | grep -v 'revision-2026\|source-refresh\|corpus.json'
```

Every remaining hit is intentionally historical: it names the original base (`46e4192`, `523b0a3`,
`752a918`) in a sentence that also gives the refreshed base, or is the immutable replay receipt in
`evidence/replay/summary.json` / `evidence/replay.md` / `evidence/implementation-validation.md`
(historical sections), none of which claim to describe current main.

## Eighth refresh: 3aafd0b plus layer 3 (2026-10-21)

Slice 004 layer 3 changes five hashed files and, unlike the earlier refreshes, **changes scoring
behaviour on purpose**; `evidence/source-hashes.json` records the new hashes with `base_commit` 3aafd0b.
`detector/fresh_wallet.py` and `profiler/models.py` stay byte-identical.
`detector/scorer.py`: the wallet group no longer scores (DECISION D1b G1, FR-007c), the 3+ bonus branch
is removed (`multi_signal_bonus_3` stays as the neutral `"1"` key, FR-011), the combination arithmetic
moves into the module function `size_group_score` that the alert-path report also calls, and the
size diagnostics read the classified volume evidence. The numeric literals T028 checks
(`0.40/0.35/0.25`, `MULTI_SIGNAL_BONUS_2 = 1.2`, `0.80`) are unchanged.
`detector/size_anomaly.py`: the volume ratio and the niche basis come from the classified volume state
(D3 (d)); the confidence literals became the named constants `VOLUME_RATIO_CAP`, `VOLUME_SCORE_CAP` and
`NICHE_MULTIPLIER` with the same values; `reachability.py` now requires those names.
`detector/models.py`: `RiskAssessment.wallet_group_status`. `ingestor/models.py`: the lossy
`daily_volume`/`weekly_volume`/`liquidity` fields are retired. `pipeline.py`: the alert-path report
(T029) builds the alert-path health monitor and logs the report at startup.
The T002 premise (replay conclusions about the 003.1 contract) is unaffected because the replay corpus
evaluates the old and proposed contracts side by side; the shipped contract is now the proposed one.

## Ninth refresh: layer 3 review round 1 (2026-10-21)

Review round 1 of the layer-3 PR implements T017 (rows written as `004.1`) with the minimal part of
T011 it needs; `base_commit` stays 3aafd0b. No scoring rule, weight, bonus, threshold or confidence
literal changes, so the scores of the eighth refresh stand.
`detector/fresh_wallet.py` and `detector/size_anomaly.py`: additive `evaluate(trade, *, evaluated_at)`
methods returning the frozen evaluation snapshots of `detector/evaluation.py`; `analyze` reads the
injectable clock once and returns the evaluation's signal; read-only configuration properties (the
fresh detector's exclusive boundary is `max_nonce + 1`); the size detector's market lookup moves
unchanged to `detector/market_lookup.py`. `detector/models.py`: `SCORING_ALGORITHM_VERSION` is `004.1`
and `RiskAssessment` carries the evaluation evidence. `detector/scorer.py`: the pure configuration is
serialized through `scoring_config.serialize_pure_config` (byte-identical output) and the bundle's
evidence is passed to the assessment. `pipeline.py`: one evaluation instant per trade for both
detectors, detector failures keep their exception class, and the row projection moves to
`assessment_row.py`, which writes the composed 004.1 document.

## Tenth refresh: alert-path report from the effective scorer configuration (2026-10-21)

Review round 1 requires the FR-022a report to use the same effective weights and threshold as the
running `RiskScorer`; `base_commit` stays 3aafd0b and no scoring rule or literal changes.
`detector/scorer.py`: a read-only `alert_threshold` property. `pipeline.py`: the startup call binds the
alert-path health monitor to the scorer it built (`bind_scorer`), so `/health` and the startup record
are computed from that scorer's current weights and threshold.

## Eleventh refresh: statement layout restored (2026-10-21)

Review round 1 asks that statements compressed only to keep large files from growing be restored;
`base_commit` stays 3aafd0b and no behaviour changes. `pipeline.py`: the `WalletAnalyzer(...)` call is
back to its original multi-line form and the two detector assignments are one statement per line.

## Twelfth refresh: reachability evidence from the product code (T028, 2026-10-21)

Layer 4 changes no product source; every hash and `base_commit` 3aafd0b stand. The evidence
generators stop copying scoring rules: `scripts/spec004_evidence/real_scoring.py` scores each grid
point and live-replay case through the real `SizeAnomalyDetector.evaluate`, `FreshWalletDetector.evaluate`
and the scorer's `size_group_score` (the function the runtime alert-path report uses), and
`reachability` fails unless its default-posture ceiling equals `alert_path_report(0.80).ceiling`. The
post-T027 scenario, which main does not wire, is composed from the scorer's weights, quantization and
bonus, with the proposed unknown-age confidence 0.50.

Regeneration exposed one divergence of the retired copy: it computed the volume ratio as an unrounded
float, while the product rounds it half-even to 0.0001 once (data-model section 3, layer 2). A ratio
that rounds to exactly 0.0200 does not exceed the strict 0.02 threshold. Two committed values change;
no published ceiling, verdict or alert count changes:

- `reachability.md`, post-T027 unknown-age sensitivity at threshold 0.40: 27 grid points (was 28).
  The point $1,000 on a $49,999 niche market (ratio 0.0200004 -> 0.0200) now carries only the niche base
  0.2 and scores 0.384 post-T027 (was 0.420), 0.120 pre-T027 (was 0.150).
- `replay-live/results.csv`, `live-below-wallet-min`: size confidence 0.416 (was 0.417; ratio
  0.033333 -> 0.0333); both scores stay 0.250.

## Thirteenth refresh: POLYMARKET_API_KEY deprecation (2026-10-21)

`base_commit` stays 3aafd0b. Only `pipeline.py` changes: `ClobClient` is constructed without an
`api_key` argument (the key was never sent to any request; see the deprecation notes in
`CHANGELOG.md`). No scoring, threshold, detector or envelope change. The `pipeline.py` hash was
re-pinned from the output of `check_source_hashes`; every other hash is unchanged.

## Fourteenth refresh: Pyright step 7a (2026-10-21)

`base_commit` stays 3aafd0b. Only `pipeline.py` changes: composition moved to
`pipeline_components.py` (`build_components`, `PipelineComponents`, `build_alert_channels`,
`Evaluator`) and `Pipeline` gains the public `install_components`, `settings`, `dry_run` and
`on_ingestion_state`; no scoring change (no scoring rule, literal, ordering or persisted value
changes). The `pipeline.py` hash was re-pinned from the output of `check_source_hashes`; every other
hash is unchanged.

## Fifteenth refresh: unused RiskScorer dedup window removed (2026-10-21)

`base_commit` stays 3aafd0b. `detector/scorer.py` drops an unused stored constructor argument
(`dedup_window_seconds`, kept in `_dedup_window` and never read); no scoring change.
`pipeline_components.py` (not hashed) stops passing it and logs the window against `AlertHistory`,
which still receives `settings.detector.dedup_window_seconds` for delivery deduplication. The
`scorer.py` hash was re-pinned from the output of `check_source_hashes`; every other hash, including
`pipeline.py`, is unchanged.

## Sixteenth refresh: assessment persistence completes under cancellation (2026-10-21)

`base_commit` stays 3aafd0b. Only `pipeline.py` changes: `Pipeline._persist_assessment` writes the
row through `insert_despite_cancellation` (`assessment_row.py`, not hashed), so a cancellation
delivered while the INSERT is in flight waits for the write (bounded by the 30 s
`DEFAULT_SHUTDOWN_TIMEOUT`) before it is re-raised; assessment persistence completes under
cancellation; no scoring change (no scoring rule, literal, ordering or persisted value changes). The
`pipeline.py` hash was re-pinned from the output of `check_source_hashes`; every other hash is
unchanged.

## Seventeenth refresh: escape sweep step 5 (2026-10-21)

`base_commit` stays 3aafd0b. `ingestor/models.py` and `pipeline.py` change only in typing: every
`Any` and `cast` is gone. `ingestor/models.py` takes `Mapping[str, object]` inputs, parses the
`tokens` list and `outcomeIndex` with checked helpers (a malformed shape raises `TypeError` instead of
an incidental error), and returns a `MarketMetadataRecord` TypedDict from `to_dict`. `pipeline.py`
awaits the Redis health `PING` through `ping_redis` (`pipeline_components.py`, not hashed) and types
`__aexit__` as `*args: object`. No scoring rule, threshold, literal, ordering or persisted value
changes. The `ingestor/models.py` and `pipeline.py` hashes were re-pinned from the output of
`check_source_hashes`; every other hash and every other evidence file is unchanged.

## Eighteenth refresh: pipeline component optionality narrowed to its installed invariant; no scoring change (2026-10-22)

`base_commit` stays 3aafd0b. Only `pipeline.py` changes, and only in how it holds what
`install_components` supplies. The metadata sync, both detectors, the scorer, the formatter and the
dispatcher were six separately optional attributes; they are now one `_InstalledComponents` value,
created by the first install and updated in place by every later one, so each reader still sees the
set installed at the moment it reads. `start` still installs or builds the set before background
services start. The trade path narrows once (a trade before the first install is counted and
reaches no detector, scorer or store, as before), and the health monitor is used as the always-present value
`__init__` makes it. The guards these types make unnecessary are gone: `_failures_only`'s `None`
case, the two `_metadata_sync` checks, the two `_health_monitor` checks and `_can_alert`. No scoring
rule, threshold, literal, ordering or persisted value changes. The `pipeline.py` hash was re-pinned
from the output of `check_source_hashes`; every other hash and every other evidence file is
unchanged.

## Nineteenth refresh: T009a/T009b exclusive fresh_transaction_boundary and DetectorSettings wiring (2026-11-09)

`base_commit` stays 3aafd0b. `detector/fresh_wallet.py` adopts the exclusive `fresh_transaction_boundary` parameter (default 5, `DEFAULT_FRESH_TRANSACTION_BOUNDARY`) with the deprecated inclusive `max_nonce` alias per the contract table in `contracts/detector-api.md` §1. `DetectorSettings` in `config.py` adds `DETECTOR_FRESH_TRANSACTION_BOUNDARY` and `DETECTOR_SIZE_VOLUME_THRESHOLD`, wired into detector construction in `pipeline_components.py`. The `detector/fresh_wallet.py` hash was re-pinned from the output of `check_source_hashes`; every other hash and every other evidence file is unchanged.

## Twentieth refresh: T011/T016 nullable measured impact companions and persistence mapping (2026-11-09)

`base_commit` stays 3aafd0b. `detector/models.py` adds `volume_impact_measured: Decimal | None` and `book_impact_measured: Decimal | None = None` on `SizeAnomalySignal` (with `volume_impact_measured` resolving to `volume_evidence.volume_impact_measured` when omitted and serialized in `to_dict()`) per `contracts/detector-api.md` §4. `detector/size_anomaly.py` constructs `SizeAnomalySignal` passing `volume_impact_measured=evidence.volume_impact_measured` and `book_impact_measured=None`. `assessment_row.py` maps `volume_impact` and `book_impact` directly from these measured companions, persisting SQL `NULL` when unmeasured instead of legacy zero. `alerter/formatter.py` formats the single `Size vs 24h volume` line in detailed mode without printing zero for non-measurements. No scoring rule, threshold, literal, or ordering changes. The `detector/models.py` and `detector/size_anomaly.py` hashes were re-pinned from the output of `check_source_hashes`; every other hash and every other evidence file is unchanged.


Numbering in this file is merge order on main, not date order: the Twenty-first entry (2026-11-10) lands before the Twenty-second and Twenty-third entries (2026-11-09), which are slice 004 changes restacked after it.

## Twenty-first refresh: unused DEFAULT_MAX_NONCE deleted (2026-11-10)

`base_commit` stays 3aafd0b. Commit bc74170 (on the #239 branch; its squash on main is c0b4575) deletes the one line `DEFAULT_MAX_NONCE = 5` from `detector/fresh_wallet.py`. The constant had no remaining reference in src, tests, scripts, docs or quality code once the test-only revision removed its last user. Vulture flagged it (60% confidence), which failed the static profile in CI run 42775477932. The change is a safe deletion with no behaviour change, not an allowlist entry. The `detector/fresh_wallet.py` entry in `source-hashes.json` is re-pinned to `5f57aaac…c0d8`; the other six entries are unchanged.

## Twenty-second refresh: T009c freshness-closure profile normalization (2026-11-09)

`base_commit` stays 3aafd0b. `detector/fresh_wallet.py` normalizes the returned `WalletProfile.is_fresh` and `fresh_threshold` to the detector's effective `fresh_transaction_boundary` (`T009c`, `data-model.md` §2a). This guarantees that when a custom boundary override (such as boundary 10) is in effect, the profile reflects the detector's evaluation instead of the analyzer's raw default threshold, keeping the 004.1 envelope, `FreshWalletSignal.to_dict()`, and persisted `WalletProfileDTO.is_fresh` in agreement. The `detector/fresh_wallet.py` hash was re-pinned from the output of `check_source_hashes`; every other hash and every other evidence file is unchanged.

Resulting `detector/fresh_wallet.py` sha256 after this change (merged with main): `aeab2cb91eabc3c5c9d498ad2c94752597bf9829d7d7dd0453d72587aa4e12a3`.

## Twenty-third refresh: stale 3+ multiplier removed from the scorer docstring (2026-11-09)

`base_commit` stays 3aafd0b. Commit 8ae1834 (rev6) deletes one line from the `RiskScorer` docstring "Scoring Formula" that still documented `if signals >= 3: weighted_score *= 1.3`. That branch was removed under FR-011, and the docstring is the only place it was still described. The change is docstring-only: the AST of `detector/scorer.py` is equal to the previous revision with docstrings stripped, so no scoring rule or literal changes. Because the file bytes changed, the `detector/scorer.py` entry in `source-hashes.json` is re-pinned to `79733d5c…a41967` from the output of `check_source_hashes`; the other six entries are unchanged. This note was added in rev7 (PM-P4P7R6-01).

## Twenty-fourth refresh: SniperClusterSignal deleted with dead-code cut C1 (2026-12-10)

`base_commit` stays 3aafd0b. The dead-code cut C1 (`docs/requirements/DEAD-CODE.md`, owner direction to cut dead code) deletes the experimental `SniperDetector` (`detector/sniper.py`) and its signal dataclass `SniperClusterSignal` from `detector/models.py`. No product path constructed or consumed the signal: `RiskScorer`, `SignalBundle`, `pipeline.py`, `assessment_row.py` and the alert formatter never referenced it (FR-012, FR-018), and the remaining classes in the file are byte-identical. No scoring rule, threshold, literal, ordering or persisted value changes. The `detector/models.py` entry in `source-hashes.json` is re-pinned to `9039e6e6…fda322` from the output of `check_source_hashes`; the other six entries are unchanged.

## Twenty-fifth refresh: configurable health bind (2026-12-15)

`base_commit` stays 3aafd0b. `pipeline.py` passes the configured health host to the HTTP server and reports the redacted host on bind failure. The default remains `0.0.0.0`; no detector, scoring, persistence or delivery behavior changes. The current-base `pipeline.py` hash is refreshed; the historical replay receipt remains unchanged.

## Twenty-sixth refresh: unused scorer Redis parameters (#299)

`base_commit` stays 3aafd0b. `detector/scorer.py` removes the unused `redis` and
`key_prefix` constructor parameters, their stored fields, and the unused default prefix.
The constructor, example, and callers change; scoring rules, thresholds, ordering, and
persisted values do not. The `detector/scorer.py` hash is re-pinned; all other source
hashes and the historical replay receipt remain unchanged.


Issue #366 refresh: `ingestor/models.py` now rejects provider prices and sizes outside the documented decimal bounds. This changes accepted inputs, not scoring rules; the historical replay receipt remains unchanged. Hash recomputed with `sha256sum`.

## Issue #437 refresh: Polygon RPC authentication failure

`base_commit` stays 3aafd0b. `pipeline.py` records and reports a Polygon RPC authentication
failure, disables subsequent wallet profiling for the process, and continues size detection. This
changes degraded-operation behavior; it does not regenerate or certify the historical replay.
The current-base `pipeline.py` hash is refreshed; the historical replay receipt remains unchanged.

Issue #437 review correction: `pipeline.py` delegates generic detector failures to the existing
helper while retaining the authentication latch. The current-source hash is refreshed; the
historical replay receipt remains unchanged.

## Issue #438 refresh for resumable CLOB metadata

`pipeline.py` exposes the current metadata error through health and counts a failed initial
attempt while the metadata service schedules another attempt. The current pipeline hash covers
this change. The historical replay remains the receipt for its original checkout.

Issue #481 restores the initial crawl error in pipeline statistics while the health response
clears the active metadata error after a successful retry.

## PR #478 refresh for Polygon fallback diagnostics

The `pipeline.py` pin covers both CLOB metadata recovery from #479 and Polygon authentication
refusals reported in `/health` during failover. Issue #496 splits terminal and single-provider
Polygon authentication errors and documents the `/health` `last_error` fault priority order so
a rejected endpoint with a healthy fallback does not hide active CLOB metadata crawl failures.
The `profiler/models.py` pin covers the distinction between an observed zero and an unknown
balance after exhausted retries. Verify the current pins with
`python -m scripts.spec004_evidence.check_source_hashes`. The historical replay receipt continues
to describe its original checkout.

## Issue #499 refresh for Gamma health reporting

`pipeline.py` reads the combined CLOB and Gamma error for `/health` within the fixed fault
priority order from #478/#496. The current-source hash records this combined change. The
historical replay stays the receipt for its original checkout.

## Issue #471 refresh for alert-channel health reporting

`pipeline.py` binds the installed `AlertDispatcher` to `AlertPathHealthMonitor` so `/health`
reports per-channel circuit breaker states under `alert_channels` and marks health degraded while
a channel circuit is open. No scoring behavior changes; the historical replay stays the receipt
for its original checkout.
