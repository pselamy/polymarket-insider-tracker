# Feature Specification: Featured Useful Features (Phase B.2)

**Feature Branch**: `011-featured-useful-features`

**Created**: 2026-12-17

**Status**: Implemented — **G-053 Closed 2026-12-18** ([`evidence/g053-close-20261218.md`](./evidence/g053-close-20261218.md))

**Input**: User description: "Start Phase B.2 Useful field delivery after soak21 closed S-023 capacity: own every Data.md §§1–6 Priority=Useful row with a coverage matrix, honest producers, and staged analysis-readiness under the same feature_version / fingerprint / order-as-of / Partial / dualism rules as Core; do not redefine Core readiness or promote Optional; keep wash-ex and λ overweight gates honest; leave Phase C labels and execution out of scope."

## Clarifications

### Session 2026-12-17 (specify defaults)

- Q: Must every Useful row ship in the first implement pass? → A: **Coverage matrix first, then staged producers.** Plan MUST inventory every §§1–6 Useful row. Implement MUST land tape/clock + simple market-count Useful in the first producer wave after the matrix; later waves MAY follow lifetime/hydrate → wash-ex / λ → cross-wallet / funding-cluster. Unshipped Useful rows remain explicitly **not analysis-ready** with owner and gate—not silently omitted.
- Q: Block 011 until G-052 / Core is Closed? → A: **No hard block.** 010 capacity (S-023) and Core producers are far enough to start Useful delivery. 011 MUST NOT redefine Core readiness, relabel Core rows as Useful acceptance, or claim G-052 Closed. Remaining Core `not_ready` / honesty gates stay 010-owned.
- Q: Do §§7–8 Useful label/resolution fields belong here? → A: **No.** Phase C (`008-labels-resolutions`) owns post-trade labels and resolution grains. 011 is §§1–6 trade-time Useful only.
- Q: When can 011 / G-053 be treated as complete? → A: **Matrix 100% + every Useful row either producer-complete and analysis-ready, or explicitly gated** under locked gates only (wash Partial under featuring; λ / signed-flow overweight on G-050 KPI; funding-cluster / owner-dependent Useful on funding exactness + identity honesty; hydrate-dependent Useful on `wallet_hydrate_status`). No unnamed “later” holes. Staged merges before close MUST NOT claim G-053 Closed.
- Q: Evidence bar? → A: **Deterministic fixtures for every non-gated Useful producer**; disposable-cohort spot-check only for new live enrichment inputs or match-once / wash-sensitive aggregates—not a full Core re-audit.

### Session 2026-12-17 (clarify)

- Q: Should Useful feature values live in a separate `trade_features` payload namespace beside Core, or mixed into the same Core payload object? → A: **Sibling namespace** (e.g. `payload["useful"]` with its own fields/`field_status` tree). Useful MUST NOT be mixed into `payload["core"]`. Same `trade_features` row / `feature_version` / order-as-of contracts as Core; separate Useful-only row family rejected.
- Q: After the Useful coverage matrix exists, which producer family should the first implement wave land? → A: **Tape/clock + simple market counts first** (`hour_et`, `weekday`, `off_hours`, `secs_since_market_open`, `trades_10m`/`_1h`, `unique_traders_24h`, and peer US3 fields). Later waves: lifetime/hydrate Useful → wash-ex / λ family → cross-wallet / funding-cluster Useful.
- Q: Before the signed-flow KPI gate (G-050) or wash-coverage gate passes, may λ / wash-ex Useful values still be written into the Useful payload as not analysis-ready, or must those fields stay absent until the gate passes? → A: **Persist values early; gate only analysis-readiness / overweight claims.** Field_status (or equivalent) MUST mark not analysis-ready / Partial; primary studies MUST NOT treat gated Useful as ready. Withholding until the gate passes is rejected.
- Q: When a `fully_enriched` rematerialize runs after enrichment upgrades, must Useful fields rematerialize in the same pass as Core, or may Useful lag on a later rematerialize? → A: **Same pass.** Whenever Core `fully_enriched` rematerializes, Useful MUST rematerialize in that same pass under the same order-as-of contract. Separate Useful-only lag triggers and version-bump-only Useful rematerialize are rejected for `fully_enriched`.
- Q: For Useful fields that already exist as durable tape columns (for example `observed_at`), should the Useful matrix treat the `trades` column as the owned grain, or also require a mirror copy under the Useful payload namespace? → A: **Native grain first.** Matrix cites `trades` / `markets` (or other native grain) when Data.md already stores the fact there; mirror into `payload["useful"]` only for derived convenience snapshots or an explicit denormalization the matrix calls out. Always-mirror and move-off-trades-only are rejected.

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Useful Coverage Matrix Is Owned (Priority: P1)

As a research operator, every Data.md §§1–6 Priority=`Useful` field has a named owner in this slice: producer path, storage grain, Partial/null rule, and when it becomes analysis-ready—so the catalog cannot stall after Core-first delivery.

**Why this priority**: Without an explicit Useful matrix, Core-complete branding hides missing false-positive and signal fields the roadmap promised in B.2.

**Independent Test**: Diff the matrix against Data.md §§1–6 Useful rows; every row maps to producer + grain + readiness; zero Useful rows unmarked or pointed only at “later Optional/Phase C.”

**Acceptance Scenarios**:

1. **Given** Data.md §§1–6 Priority=`Useful` rows, **When** the 011 coverage matrix is reviewed, **Then** each row lists owner grain (`trades` / `markets` / `trade_features` Useful namespace / wallet or funding dimension), producer honesty rule, and analysis-readiness gate—using the native tape/market grain when the fact already lives there, and `payload["useful"]` only for derived/denormalized snapshots the matrix names.
2. **Given** a Useful row not yet producer-complete, **When** readiness is evaluated, **Then** it is explicitly **not analysis-ready** (named deferral)—not silently treated as present.
3. **Given** Priority=`Core` or `Optional` rows, **When** 011 scope is checked, **Then** Core remains 010-owned and Optional stays out of acceptance unless a separately approved Data.md amendment promotes it.
4. **Given** a field already delivered under 010 as Core but also listed Useful in Data.md prose, **When** the matrices are audited, **Then** 011 records dual-list ownership without re-implementing or demoting the Core producer.
5. **Given** a proposed G-053 / slice-complete claim, **When** the matrix is audited, **Then** every Useful row is either analysis-ready with a working producer or listed under the locked explicit gates only.

---

### User Story 2 - Honest Useful Producers on Shared Platform Rules (Priority: P1)

As a researcher, Useful producers reuse 007/010 honesty, versioning, fingerprint match-once, and order-as-of rules—so Useful columns never invent success, overwrite `live_as_of`, or double-count maker+taker fills.

**Why this priority**: Useful fields that look “extra” still poison studies if statuses lie or denominators double-count.

**Independent Test**: Drive success, miss, budget-skip, failure, and pending paths for Useful-feeding arms; verify Partial/null explanation; verify fingerprint-once fixtures for Useful aggregates that share Core denominators.

**Acceptance Scenarios**:

1. **Given** Useful derived fields written to feature snapshots, **When** they are persisted, **Then** they live under a sibling Useful payload namespace (not inside `payload["core"]`), and the row still records `feature_version`, locked `fingerprint_version`, and `order_as_of_contract` where order- or match-sensitive; frozen `live_as_of` is never overwritten in place.
1a. **Given** a `fully_enriched` rematerialize after enrichment upgrades, **When** Core convenience fields are rewritten, **Then** Useful fields in the sibling namespace are rematerialized in the same pass under the same order-as-of contract.
2. **Given** Useful aggregates that share admitted-tape volume or side windows with Core, **When** match-once is computed, **Then** they use the same fingerprint-dedupe rules as 010 (including maker+taker shared locators).
3. **Given** budget pressure or arm failure, **When** a Useful dependent cannot be produced, **Then** nulls are explained by explicit status (`skipped_budget`, hydrate/funding/receipt statuses, or closed Useful bias reasons)—never by implied success.
4. **Given** wash-excluding Useful fields, **When** wash coverage is incomplete under the featuring gate, **Then** they remain Partial / not primary-denominator-ready—not silently full-tape clean.

---

### User Story 3 - Tape and Clock Useful Without New Arms (Priority: P1)

As a researcher, calendar/clock and simple tape Useful fields (`hour_et`, `weekday`, `off_hours`, `secs_since_market_open`, `trades_10m` / `_1h`, `unique_traders_24h`, `fills_in_tx`, `neg_risk`, `observed_at` / ingest lag, `event_outcome_count`, in-market Useful such as `secs_since_first_entry`, `share_of_side_volume`, `hedged`, `adding_into_rise`, `split_order_pattern`) land with fixtures once the matrix marks them ready. **This is the first producer wave after the coverage matrix.**

**Why this priority**: These unlock false-positive filters and basic timing context without waiting on λ, wash, or funding identity; clarify locked them as the first implement wave.

**Independent Test**: Fixture known trade_ts / market open / side windows; assert values and Partial rules; confirm featured-only vs full-tape denominator choices match Data.md.

**Acceptance Scenarios**:

1. **Given** a featured trade with known `trade_ts` and market creation time, **When** clock Useful fields are materialized, **Then** Eastern calendar fields and `secs_since_market_open` match the documented definitions.
2. **Given** admitted-tape priors in a market, **When** count / unique-trader Useful fields are computed, **Then** windows are fingerprint-safe where Data.md requires match-once semantics.
3. **Given** missing market-open or event-map inputs, **When** dependents cannot be formed, **Then** status explains the null (no invented Gamma facts).

---

### User Story 4 - Lifetime, Skill, and Hydrate-Adjacent Useful (Priority: P2)

As a researcher, lifetime Useful extras (`lifetime_last_trade_ts`, `lifetime_volume_usdc`, `share_of_lifetime_volume`, `lifetime_skill_pvalue`, `lifetime_realized_pnl` / `lifetime_roi`, `lifetime_dormancy_days`, archive-prior category/dormancy/wash-pattern scores, `bot_cadence_score`) respect hydrate dualism and Partial rules.

**Why this priority**: These are high-signal false-positive filters but unsafe without `wallet_hydrate_status` stratification.

**Independent Test**: Incomplete hydrate, partial hydrate, and hit fixtures; verify Useful readiness fails closed or Partial-labels correctly; dualism vs archive-path scores preserved.

**Acceptance Scenarios**:

1. **Given** hydrate is not `hit` (or incomplete for the field’s definition), **When** lifetime Useful fields that require complete history are read, **Then** they stay null / not analysis-ready with hydrate status stratification.
2. **Given** archive-prior Useful scores (category win rate, dormancy-after-win, round-trip share), **When** resolution or archive coverage is missing, **Then** Partial rules apply—no silent zero.
3. **Given** `lifetime_is_first_trade` already owned as Core under 010, **When** 011 matrix is reviewed, **Then** it is recorded as dual-listed / Core-owned, not re-specified as a new Useful deliverable.

---

### User Story 5 - λ, Imbalance, and Wash-Ex Useful Stay Gated (Priority: P2)

As a researcher, Kyle λ / percentile / size-over-implied-depth, `buy_imbalance_1h`, and wash-excluding volume Useful fields are produced as Useful/Partial with explicit gates—never laundered into Core denominators or aggressor-primary inputs without G-050.

**Why this priority**: These are exactly the fields that historically overclaim; B.2 must land them honestly.

**Independent Test**: Attempt primary-analysis readiness without KPI / wash coverage; verify rejection; fixture Partial paths.

**Acceptance Scenarios**:

1. **Given** no published signed-flow disagreement KPI meeting 007/G-050 criteria, **When** λ / imbalance Useful fields are materialized, **Then** values MAY be present under the Useful payload with explicit not-analysis-ready / sensitivity status, and overweight for primary studies stays not analysis-ready.
2. **Given** wash-excluding Useful volume fields, **When** wash detection coverage is incomplete under the featuring gate, **Then** values MAY still be written as Partial; Feasible remains Partial and primary denominators stay admitted-tape (non-wash-ex) per Data.md.
3. **Given** convention signed flow, **When** Useful λ inputs are built, **Then** they use API `side` on the fingerprint-deduped canonical leg—the same convention as 010—not arrival-order aggressor.

---

### User Story 6 - Funding-Cluster and Cross-Wallet Useful (Priority: P3)

As a researcher, cross-wallet Useful fields (`counterparty_wallets`, `co_trading_score`, similar/exact size counts, `cross_market_same_event`, `same_owner_signer`, `wallet_self_cluster_share`, `first_funding_token`) fail closed until their funding / identity / counterparty prerequisites exist.

**Why this priority**: High research value, but soak walls still often lack external funding hits and owner identity.

**Independent Test**: Fixtures with and without exact funding / owner / counterparty; verify not analysis-ready without prerequisites; no invented cluster edges.

**Acceptance Scenarios**:

1. **Given** no exact external funder (or protocol-only inbound), **When** cluster / same-funder Useful fields are evaluated, **Then** they stay null with funding miss / protocol-only statuses—not fabricated edges.
2. **Given** `owner_address` not produced, **When** `same_owner_signer` is evaluated, **Then** readiness fails closed with `identity_not_produced` (or equivalent).
3. **Given** counterparty wallets available from tape and/or receipt, **When** wash/cluster Useful fields are computed, **Then** source and Partial rules match Data.md.

---

### Edge Cases

- Useful field listed in Data.md but producer only exists as a stub: must appear on the matrix as not analysis-ready until replaced.
- Dual-listed Core+Useful names: 010 Core producer wins; 011 matrix cites Core ownership.
- Useful facts already on `trades`/`markets`: matrix owns the native grain; no mandatory Useful-payload mirror unless explicitly denormalized.
- `fully_enriched` rematerialize after hydrate upgrade while `live_as_of` frozen: order-sensitive Useful fields must rematerialize in the same pass as Core and read that contract.
- Featured-only denominators where Data.md requires admitted-tape bases: rejected.
- Wash-cleaned Useful offered as if Core-clean: rejected.
- Regime `unknown` / unfeatured rows: Useful convenience snapshots remain featured-scoped where Data.md says so.
- Dry-run featuring enabled: no real notification delivery; no execution surfaces.
- External funding still rare on featured cohorts: cluster Useful may remain gated for long stretches without failing the matrix’s explicit-gate rule.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: System MUST maintain a coverage matrix of every Data.md §§1–6 Priority=`Useful` field with producer owner, storage grain, Partial/null rule, and analysis-readiness gate; when Data.md already places a Useful fact on `trades` / `markets` (or another native grain), the matrix MUST cite that grain as owned storage and MUST NOT require a duplicate mirror under `payload["useful"]` unless the matrix explicitly marks a derived denormalization.
- **FR-001a**: G-053 / slice completion MUST require matrix completeness and that every Useful row is either producer-complete and analysis-ready **or** explicitly gated under only (1) wash Partial under featuring, (2) λ / signed-flow overweight awaiting G-050 KPI publish, (3) funding exactness / cluster prerequisites, or (4) hydrate dualism / identity-not-produced. Other deferrals are rejected; staged merges before close MUST NOT claim G-053 Closed.
- **FR-002**: System MUST deliver honest Useful producers; MUST NOT mark success or analysis-readiness when underlying arms/inputs did not complete.
- **FR-003**: Useful convenience snapshots MUST use the same `trade_features` row and `feature_version` / `fingerprint_version` / `order_as_of_contract` contracts as Core where order- or match-sensitive; Useful values and per-field status MUST live in a **sibling payload namespace** (e.g. `payload["useful"]`), never mixed into `payload["core"]`; frozen `live_as_of` MUST NOT be overwritten in place; `fully_enriched` rematerialize MUST rewrite Useful in the **same pass** as Core.
- **FR-003a**: Useful MUST NOT rely on a separate lagging rematerialize path for `fully_enriched` coherence with Core.
- **FR-004**: Match-once Useful aggregates MUST dedupe on the locked fill fingerprint (strong when available), including maker+taker observations that share locator material.
- **FR-005**: Wallet-history Useful fields MUST preserve lifetime vs archive dualism and MUST expose `wallet_hydrate_status` stratification for primary cohorts.
- **FR-006**: Funding-cluster / owner-dependent Useful fields MUST fail closed without exact funding / identity prerequisites; protocol-only inbound MUST NOT be treated as external funder edges.
- **FR-007**: λ / signed imbalance Useful overweight for primary studies MUST remain gated on the published signed-flow disagreement KPI criteria owned with 007/G-050; producers MAY persist λ / imbalance Useful values earlier with explicit not-analysis-ready status.
- **FR-008**: Wash-excluding Useful fields MUST remain Partial under the featuring gate until coverage matches the claim; producers MAY persist wash-ex Useful values while Partial; this slice MUST NOT promote wash-cleaned stats to Core denominators.
- **FR-009**: Core readiness (G-052) remains 010-owned; 011 MUST NOT redefine Core Priority or claim Core complete.
- **FR-010**: Optional catalog completion and §§7–8 label/resolution Useful rows are out of scope (Optional stays Optional; Phase C owns labels).
- **FR-011**: This slice MUST NOT close G-047–G-051 or G-052; it may append evidence pointers only.
- **FR-012**: Observation emission and trades-tape insert MUST remain non-blocking relative to Useful feature materialization.
- **FR-013**: Dry-run MUST NOT deliver real notifications or poison real-delivery deduplication; no trading execution surfaces.
- **FR-014**: Non-gated Useful analysis-readiness MUST be proven with deterministic fixtures for every such producer. New live enrichment inputs and wash/match-once-sensitive Useful aggregates MUST also pass a disposable-cohort spot-check before readiness claims.

### Key Entities

- **Useful coverage matrix row**: One Data.md Useful field mapped to producer, grain, Partial rule, and readiness gate.
- **Useful feature snapshot**: Versioned derived convenience record under order-as-of contracts on the same `trade_features` row as Core, stored in a sibling payload namespace (e.g. `payload["useful"]`) with its own field_status tree.
- **Fill fingerprint**: Locked match-once key shared with Core aggregates.
- **Analysis-readiness gate**: Explicit pass/fail for primary vs sensitivity studies per Useful field or family.
- **Locked Useful gate family**: Wash Partial; λ overweight (G-050); funding exactness/cluster; hydrate/identity dualism.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: 100% of Data.md §§1–6 Priority=`Useful` rows appear in the 011 coverage matrix with non-empty producer, grain, and readiness fields; a G-053 Closed claim is valid only when every row is analysis-ready or under the locked explicit gates.
- **SC-002**: In acceptance fixtures, every null Useful enriched field is explained by an explicit status or closed bias reason; zero fake-success paths.
- **SC-003**: Primary-analysis checks reject Useful match-once aggregates that double-count shared strong fingerprints across maker+taker observations.
- **SC-004**: Frozen `live_as_of` snapshots remain stable under locator arrival; post-locator Useful order appears only under `fully_enriched` or a new feature version, and every `fully_enriched` rematerialize acceptance check shows Useful rewritten in the same pass as Core.
- **SC-005**: Hydrate-dependent and funding-cluster Useful readiness remain failed-closed (or Partial-labeled) without required statuses/prerequisites.
- **SC-006**: λ / imbalance Useful overweight and wash-ex primary claims remain failed-closed without their gates; wash-ex is never accepted as a Core denominator.
- **SC-007**: Core-only acceptance criteria are unchanged by 011; Optional and Phase C label fields are absent from Useful acceptance.
- **SC-008**: Dry-run + Useful materialization produces zero real notification deliveries and introduces no execution configuration.
- **SC-009**: Acceptance evidence for non-gated Useful includes fixture coverage for each producer; wash/match-once/live-input fields include a disposable spot-check receipt where required by FR-014.

## Assumptions

- Phase A0 tape, A1 markets/knowability, 007 featuring platform, and 010 Core producers/platform rules are available on the branch under test.
- Soak21 closed S-023 eligible-completion capacity under concurrency 2 + heavy-off-insert; 011 assumes that capacity posture remains the default for featuring-audit soaks unless amended.
- G-052 may remain Open with staged Core `not_ready` rows while 011 proceeds; that does not authorize Useful→Core promotion.
- Data.md remains normative for field definitions; 011 does not silently change Priority/Feasible without an approved Data.md amendment.
- Burn-in / `archive_start_at` windows still apply to windowed Useful features per Data.md.
- External USDC deposits may remain rare on featured cohorts; cluster Useful gates may stay not-ready without failing matrix completeness.
- Phase C labels, Phase D compaction, trading execution, web UI, and constitution changes are out of scope.
- Disposable spot-checks reuse scratch Postgres (never burn-in) under the same safety latches as 007/010 audit scripts.
