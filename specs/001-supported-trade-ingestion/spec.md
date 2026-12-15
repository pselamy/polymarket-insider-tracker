# Feature Specification: Supported Trade Ingestion

**Feature Branch**: `codex/spec-kit-brownfield-adoption`

**Created**: 2026-09-06

**Status**: Decision A1 approved by Patrick on 2026-09-06; clarified and planned on 2026-09-09 with the
feasibility record in [evidence/feasibility.md](evidence/feasibility.md); Patrick approved the recommended
planning decisions and authorized implementation with “merge and continue” on 2026-09-10

**Input**: User description: "Restore a current, supported, wallet-bearing public Polymarket trade feed and make startup, replay, and provider failure behavior truthful and testable."

## Clarifications

### Session 2026-09-09

- Q: What proves that a full result page reached the prior durable boundary instead of merely padding
  with older history? → A: After client-side ordering, the page's oldest timestamp is strictly older
  than the boundary time, and every retained identity newer than that oldest row reappears in the
  page. The only recovery is the provider's documented second page (offset 10,000). If proof still
  fails, the tracker enters the visible possible-data-loss state and freezes the durable boundary;
  page length alone never proves absence of loss.
- Q: How is a row that lacks `outcome` handled? → A: `outcome`/`outcomeIndex` are repairable from
  cached asset metadata; when metadata is absent the observation is still emitted with an unknown
  outcome and counted as unrepaired. A row missing any identity-bearing field (`transactionHash`,
  `proxyWallet`, `conditionId`, `asset`, `side`, `price`, `size`, `timestamp`) is invalid, counted per
  field, quarantined as aggregate diagnostics, and never repaired by invention.
- Q: Is `outcomeIndex` part of observation identity? → A: No. The provider temporarily publishes
  out-of-range placeholder indexes and later corrects them. Identity uses the stable asset token;
  missing or out-of-range indexes are unknown, repairable enrichment and never create a second row.
- Q: Which provider time bounds are trusted? → A: Neither is trusted as a server-side filter. The
  requested upper bound is also the cycle cutoff and a strictly increasing cache key. Rows newer than
  it are deferred and reacquired in a later cycle; they do not emit or advance the complete-through
  boundary. A row more than 60 seconds ahead of the local clock is invalid (`future-timestamp`). The
  lower bound is enforced by the client as the recovery horizon.
- Q: What happens when an unresolved gap, or a restart, exceeds the recovery horizon? → A: The
  interval is recorded durably as a loss event with its reason, exposed in status and logs, and the
  boundary re-anchors at the newest proven page without emitting pre-anchor history. Nothing is
  recovered silently and nothing pre-anchor is emitted as new activity.
- Q: What is the compatibility disposition of the obsolete WebSocket setting and Python surface? → A:
  A deprecation window. `POLYMARKET_WS_URL` no longer defaults to a host, is accepted only with a
  `ws://`/`wss://` scheme, produces an actionable warning at configuration load and configuration
  check, and is never used for acquisition. The WebSocket handler stays importable but warns on
  construction. Rejection or removal requires a later approved change with its own migration note.

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Monitor Current Wallet-Bearing Trades (Priority: P1)

As a research operator, I can start the tracker and have current public trades with a trader wallet
flow into the existing detection pipeline from a provider interface that is currently documented and
supported.

**Why this priority**: Without wallet-bearing trades, none of the wallet profiling or suspicious-flow
monitoring promises can operate.

**Independent Test**: Feed a bounded source containing new and repeated public trades, then verify
that every distinct eligible trade is delivered downstream once with the wallet, market, side,
outcome, price, size, timestamp, asset, and transaction identity preserved. *(Amended 2026-12-14 per
`PIT-DEC-008`: supersedes "delivered downstream once" with at-most-once delivery on callback failure
— a trade whose downstream callback fails is logged, counted, recorded as observed, and is not
retried without stalling the boundary.)*

**Acceptance Scenarios**:

1. **Given** all required local dependencies are ready, **When** the operator starts the tracker,
   **Then** source acquisition begins without waiting for a complete market-metadata crawl.
2. **Given** a new complete trade becomes visible from the supported public source, **When** the next
   acquisition cycle completes, **Then** the trade is handed to the detection pipeline exactly once
   within 10 seconds of that source response. *(Amended 2026-12-14 per `PIT-DEC-008`: supersedes
   "exactly once" with at-most-once delivery on callback failure — a trade whose downstream callback
   fails is logged, counted, recorded as observed, and is not retried without stalling the
   boundary.)*
3. **Given** the provider repeats an already observed trade in overlapping results, **When** the result
   is processed again, **Then** the tracker does not profile, score, persist, or dispatch it again.
4. **Given** the default all-participant coverage mode, **When** maker and taker observations share a
   transaction, **Then** distinct wallet-bearing rows remain distinct observations while exact repeats
   of either row are suppressed.

---

### User Story 2 - Recover Without Silent Loss or Replay Storms (Priority: P2)

As an operator, I can see when ingestion is delayed or unavailable, and the tracker can resume after
a transient failure without silently skipping recent observations or flooding the pipeline with old
history.

**Why this priority**: A monitor that appears healthy while receiving nothing is worse than a visible
failure, and repeated historical processing can distort research records and alerts.

**Independent Test**: Simulate source timeouts, rate limiting, malformed rows, out-of-order rows, and
a restart from a saved checkpoint; verify bounded retry, explicit degraded state, and deterministic
catch-up behavior.

**Acceptance Scenarios**:

1. **Given** a transient provider or network error, **When** acquisition fails, **Then** the tracker
   reports a degraded source with the last success and error, retries with bounded backoff, and does
   not fabricate events.
2. **Given** a saved observation checkpoint and a restart within the recovery horizon, **When** the
   provider's reachable pages prove continuity to that checkpoint, **Then** the tracker processes
   distinct missed trades and suppresses already processed ones; otherwise it freezes the
   complete-through boundary and reports possible data loss.
3. **Given** no checkpoint on a first-ever start, **When** recent history is used to establish the
   starting boundary, **Then** pre-start rows are not emitted as a burst of new monitoring events.
4. **Given** an invalid trade row among valid rows, **When** the batch is read, **Then** the invalid row
   is counted and explained without discarding valid rows from the same response.

---

### User Story 3 - Migrate Existing Configuration Truthfully (Priority: P3)

As an existing user, I receive a clear compatibility path from the obsolete WebSocket setting and
documentation to the supported ingestion contract.

**Why this priority**: Silently changing or reinterpreting a public environment variable can break
deployments and conceal provider drift.

**Independent Test**: Start with each supported, deprecated, and invalid source configuration and
verify the documented result, warning, or actionable failure.

**Acceptance Scenarios**:

1. **Given** the new default configuration, **When** the operator validates or starts the tracker,
   **Then** no obsolete WebSocket host is required.
2. **Given** the legacy WebSocket variable, **When** configuration is loaded during its deprecation
   window, **Then** the operator receives an actionable warning and the value is never silently treated
   as a different kind of source.
3. **Given** documentation examples and defaults, **When** they are compared with runtime behavior,
   **Then** endpoint type, freshness expectation, required credentials, and limitations agree.

### Edge Cases

- Multiple legitimate trade rows may share a transaction hash; uniqueness must not collapse distinct
  market, asset, side, price, size, wallet, or timestamp observations.
- Several trades may share the same second; a timestamp alone is not a sufficient checkpoint.
- Results may arrive newest-first, out of order, late, repeated, or at a pagination boundary.
- A requested time window may be ignored or applied imprecisely by the provider; returned timestamps
  cannot be assumed to remain inside request bounds.
- A full result page can mean either normal history padding or that newer observations exceeded the
  reachable page depth; the tracker must distinguish and surface possible loss.
- The provider may return an empty list during a quiet interval; empty is not automatically failure.
- The provider may throttle, time out, return a partial page, or return a schema-incompatible row.
- The local clock may differ from provider timestamps; event eligibility must not depend on exact clock equality.
- A metadata record may be absent when a trade arrives; that must not block base trade ingestion.
- A first start and a restart with a durable checkpoint have intentionally different replay behavior.
- A row may carry a timestamp newer than the requested upper bound; it is deferred until a later cycle,
  while a timestamp far ahead of the local clock is invalid.
- A row may lack `outcome` while every identity-bearing field is present; it is repairable from cached
  asset metadata and must not be discarded or invented.
- The provider may serve an identical request from a shared cache; each request must be distinguishable
  so that a stale cached page is never mistaken for a fresh acquisition.
- An unresolved gap or an outage may outlast the recovery horizon; the lost interval must be recorded
  and visible rather than silently skipped.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: The tracker MUST acquire public trades from a current, officially documented provider
  interface that supplies the trader wallet and all fields required by the existing trade model.
- **FR-002**: The default source and documented examples MUST work without private Polymarket
  credentials and MUST remain read-only.
- **FR-003**: Source acquisition MUST begin independently of a complete metadata refresh; metadata
  enrichment MAY become more complete after ingestion has started.
- **FR-004**: Every source row MUST receive one recorded disposition. Every eligible row MUST either
  produce one normalized trade observation or a duplicate disposition; anchor history, padding,
  future-cycle rows, and invalid rows MUST be counted rather than disappear silently. A row missing
  only `outcome`/`outcomeIndex` is valid: it is repaired from cached asset metadata when available and
  otherwise emitted with an unknown outcome and counted as unrepaired. A row missing any
  identity-bearing field is invalid, counted per missing field, and quarantined as aggregate
  diagnostics without wallet identifiers.
  Outcome-resolution counts cover every structurally valid raw row independently of disposition.
- **FR-005**: The tracker MUST preserve distinct rows that share a transaction hash and MUST suppress
  exact repeated observations within the recovery horizon.
- **FR-006**: The tracker MUST maintain a durable complete-through boundary and recent identity window
  sufficient to resume when the provider's reachable pages prove continuity, without a
  duplicate-processing storm. The recovery horizon is a retention and loss-detection bound, not a
  guarantee that every interval of that duration is reachable from the provider.
- **FR-007**: On a first-ever start, the tracker MUST establish a current boundary without emitting
  pre-start history as new activity. A configured explicit backfill is outside this slice.
- **FR-008**: Provider calls MUST be rate-bounded and MUST retry transient failures with capped backoff
  and jitter; non-retryable schema or configuration failures MUST become actionable errors.
- **FR-009**: Ingestion status MUST expose running, degraded, and terminal-failure states plus last
  successful acquisition time, last trade time, consecutive failures, duplicate count, and invalid-row count.
- **FR-010**: An empty successful response MUST update source reachability without pretending that a
  trade was received.
- **FR-011**: The obsolete WebSocket configuration MUST have a documented compatibility policy. It MUST
  be rejected or deprecated explicitly and MUST NOT be silently reinterpreted. In this slice the policy
  is a deprecation window: the setting no longer defaults to a host, is accepted only with a WebSocket
  scheme, produces an actionable warning at load and configuration check, and is never used for
  acquisition; the obsolete WebSocket Python surface stays importable but warns on construction.
- **FR-012**: Deterministic tests MUST cover overlap, equal timestamps, out-of-order data, malformed
  rows, throttling, transient recovery, terminal failure, first start, restart, and graceful stop.
- **FR-013**: A live-safe smoke check MUST read only public data, MUST send no alert, and MUST report
  source reachability, schema compatibility, latest observed provider timestamp, and its clock-relative
  timestamp lag without presenting that value as first-publication latency.
- **FR-014**: README, example configuration, troubleshooting, architecture text, changelog, and root
  agent guidance MUST describe the same supported ingestion behavior and limitations. The former tracked
  documentation skill was removed on 2026-09-09 and is no longer a documentation surface.
- **FR-015**: The default coverage contract MUST include all publicly returned participant observations,
  not silently inherit a taker-only provider default. A taker-only mode MAY exist only as an explicit,
  visible operator choice.
- **FR-016**: Before implementation planning is approved, a bounded feasibility record MUST measure
  current all-market row rate, newest-row timestamp freshness, ordering, time-window behavior, page
  saturation, cache behavior, and request distance from the official limit without retaining wallet
  identities. It MUST state that first-publication latency is not measurable without repeated identity
  sampling.
  The 2026-09-09 record in [evidence/feasibility.md](evidence/feasibility.md) satisfies this requirement
  for planning; implementation entry MUST re-run the bounded live-safe smoke check before convergence.
- **FR-017**: Acquisition MUST detect when a full page does not reach the last durable observation boundary.
  Reaching the boundary means the client-ordered page's oldest timestamp is strictly older than the
  boundary time and every retained identity newer than that oldest row reappears in the page. It MUST
  attempt the bounded documented recovery (the provider's single additional page) or enter a visible
  possible-data-loss state; it MUST NOT advance the durable boundary past an unresolved gap. A gap that
  ages beyond the recovery horizon MUST become a durably recorded, visible loss event before the boundary
  re-anchors.
- **FR-018**: The default request cadence MUST remain at or below 5% of the provider's published endpoint
  limit under normal operation. Retry and catch-up bursts MUST remain within the published limit.
- **FR-019**: If the feasibility gate cannot demonstrate bounded loss detection and sustainable coverage,
  work MUST stop for a product-scope decision. The tracker MUST NOT fall back to an undocumented interface
  or silently claim comprehensive monitoring.

### Key Entities

- **Trade Observation**: One normalized public trade row, including its wallet, market, asset, side,
  outcome, price, size, provider timestamp, transaction identity, and a stable composite observation identity.
- **Observation Boundary**: Durable state identifying the newest fully considered time region plus the
  recent identities retained to make overlapping acquisition safe, and the recorded loss events that
  explain any interval the tracker could not prove it covered.
- **Ingestion Status**: Current lifecycle state and evidence of freshness, failure, retries, invalid data,
  duplicates, and throughput.
- **Source Configuration**: The selected public trade source, coverage mode, acquisition cadence, retry
  bounds, recovery horizon, and legacy-setting disposition, with secrets excluded.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: In deterministic end-to-end verification, 100% of distinct eligible source rows are
  delivered downstream once and 100% of repeated rows are suppressed. *(Amended 2026-12-14 per
  `PIT-DEC-008`: supersedes "delivered downstream once" with at-most-once delivery on callback
  failure — exact repeats are suppressed, while a trade whose downstream callback fails is logged,
  counted, recorded as observed, and is not retried without stalling the boundary.)*
- **SC-002**: Under healthy deterministic conditions, initial source acquisition starts within 5 seconds
  of local dependency readiness and a newly returned trade reaches the pipeline within 10 seconds.
- **SC-003**: After each simulated transient failure class, acquisition recovers without operator action
  and without duplicates; after a terminal failure, the process reports failure instead of remaining healthy.
- **SC-004**: A restart fixture whose pages prove continuity processes all distinct missed fixture
  trades exactly once and emits zero pre-boundary replay events; a fixture inside the configured
  horizon but beyond reachable page depth enters `possible-data-loss` without advancing the durable
  complete-through boundary. *(Amended 2026-12-14 per `PIT-DEC-008`: supersedes "exactly once" with
  at-most-once delivery on callback failure — a trade whose downstream callback fails is logged,
  counted, recorded as observed, and is not retried without stalling the boundary.)*
- **SC-005**: The live-safe smoke check reports the correct pass/fail result for seven named cases: a
  valid wallet-bearing response, a valid empty response, throttling, timeout, malformed row, incompatible
  top-level schema, and possible page saturation. It retains no wallet identifiers in its evidence output.
- **SC-006**: Deterministic ingestion and live-safe smoke tests establish source hosts, protocols,
  credential behavior, coverage modes, and freshness semantics. Contributor documentation describes
  those tested behaviors without being reparsed by a bespoke contract checker.
- **SC-007**: A timestamped feasibility report records at least three bounded live samples and reports
  row rate, in-window ratio, oldest/newest timestamps, page saturation, ordering, newest-row timestamp
  freshness, response caching, and distance from the published rate limit; it explicitly records the
  unmeasured first-publication latency and any unresolved loss condition blocks approval.

## Assumptions

- Current official documentation exposes anonymous wallet-bearing public trades through the public
  trades query, while the public Market WebSocket omits the trader wallet and RTDS no longer supports
  trade activity. The proposed default is therefore near-real-time polling of the supported public
  trade query, not an undocumented WebSocket topic.
- The default requests all publicly exposed participant observations rather than accepting the provider's
  taker-only default. Multiple wallet rows for one transaction can be legitimate and are not duplicates
  unless their complete stable observation identity matches.
- The provider currently publishes a `/trades` limit of 200 requests per 10 seconds. Normal acquisition
  will use at most 10 requests per 10 seconds unless Patrick approves a revised evidence-backed bound.
- A 2026-09-06 five-second aggregate probe returned a full 10,000-row page even though only 83 taker-only
  or 259 all-participant rows had timestamps inside the requested window; some rows were outside the
  documented bounds. Client-side boundary and saturation evidence is therefore mandatory.
- The 2026-09-09 feasibility record confirmed those semantics with six five-second samples, one
  ten-second sample, and a cache probe: every response was a full 10,000-row page ordered newest-first,
  in-window all-participant rates were roughly 76–109 rows per second, identical URLs were served from a
  shared cache for up to 300 seconds while a moving upper bound was not, rows newer than the requested
  upper bound appeared, every all-participant transaction carried several wallet observations, and a small
  share of rows lacked `outcome`. A five-second cadence uses about 1% of the published request limit and
  leaves an order of magnitude of page headroom at observed rates.
- The recovery horizon is a retention and loss-detection bound, while reachable depth is rate-dependent:
  one page covered roughly 160–220 seconds of all-participant history and both documented pages reached
  roughly 320–440 seconds in the bounded probes. A restart or outage can therefore produce a recorded
  loss event even while its age is less than the 10-minute horizon.
- “Real-time” will be replaced with “near-real-time” where users could otherwise infer push delivery.
  Internal processing is bounded after a source response; newest-row timestamp freshness is measured,
  while first-publication latency is explicitly reported as unmeasured rather than falsely guaranteed.
- The default recovery horizon is 10 minutes. Full historical import and user-selected backfill are out
  of scope for this slice.
- Existing normalized trade consumers remain compatible even if the acquisition mechanism changes.
- Market metadata is enrichment. Its absence may reduce detector confidence but cannot hold ingestion
  hostage.
- No authenticated user-trade feed, trading action, private data, or real notification delivery is in scope.
- Slice 003 owns the reusable end-to-end harness. This slice owns source/replay fixtures and ingestion
  assertions contributed to that harness, avoiding a second competing full-pipeline test framework.

## Amendment: Data API v2 Supported-Source Contract (2026-10-18)

**Approved by Patrick 2026-10-18.** Append-only amendment recording items 1-5 of the recommended
contract amendment in the 2026-10-16 review packet. It supersedes the earlier endpoint, page-size, and
published-rate figures only where stated; all other requirements, scoring, research-only scope,
normalized `TradeEvent`, first-start suppression, durable deduplication, loss visibility, supported
platforms, and Python versions remain binding. Historical v1 receipts above are retained as dated
history and are not rewritten.

1. **Supported endpoint and configuration.** Change the default `POLYMARKET_TRADES_URL` to
   `https://data-api.polymarket.com/v2/trades`; retain the environment variable name. An explicitly
   configured official v1 URL fails configuration validation with the v2 replacement and a migration
   instruction, rather than silently changing the operator's configured route. Custom HTTP(S) proxies
   remain configurable and must serve the documented v2 envelope. No fallback or credentials are added.

2. **One consistent cursor walk per cycle.** Request `limit=1000`, explicit `taker_only`, and fixed
   `start`/`end` for that cycle. Keep the existing strictly increasing, clock-safe `end` rule. Follow only
   the returned cursor, repeating the same filters. Never synthesize a cursor or use response `offset`
   as a request. Empty or short pages do not end a walk if a continuation exists. Missing, malformed,
   contradictory or repeated pagination becomes an actionable source failure; it never proves continuity.

3. **Preserve bounded reach and truthful loss.** Start with one page. If the existing durable proof
   fails, follow up to 19 further pages, checking proof after each. Stop on proof, documented exhaustion,
   cancellation, failure or 20 total pages. This retains the former maximum of 20,000 raw observations
   per cycle; actual reachable time remains rate-dependent. Exhaustion or depth limits without proof
   preserve `possible-data-loss` and freeze the complete-through boundary. Existing provisional
   continuation, retained identities, aged loss events and first-start suppression remain unchanged.
   A whole walk is bounded; it does not fetch unlimited history.

   Preserve the successful-empty-cycle exception explicitly:

   | Observation | Required result |
   | --- | --- |
   | Empty initial page with terminal pagination | Successful quiet cycle; boundary unchanged; no new gap. |
   | Empty page with a continuation | Continue the bounded walk; emptiness is not exhaustion. |
   | Empty terminal tail after nonempty observations that still fail proof | Existing possible-data-loss path; boundary stays frozen. |
   | Empty cycle while a gap is already open | Update source reachability while preserving the open gap and frozen boundary. |

4. **Keep existing research identities and checkpoints.** Translate only documented v2 field names
   into the existing parser's input contract, preserving required-field validation, numeric rules,
   optional outcome repair and composite identity. Do not manufacture missing values. For the exact
   official v1/v2 default endpoint pair and the same coverage mode, use the existing v1 logical source
   namespace so the saved checkpoint and identity window survive the endpoint upgrade. Do not merge
   unrelated custom URLs or coverage modes. An incompatible or corrupt checkpoint fails visibly;
   it is never cleared or silently replaced. Custom-proxy transitions require an explicit operator
   migration procedure and cannot claim automatic continuity.

5. **Make the enlarged request path bounded independently of retries.** Keep the five-second default
   cadence, at most 1,000 rows in the normal primary request, existing retry classifications/caps and
   cancellation behavior. Count every physical attempt, including cursor pages and retries. Enforce a
   local ceiling of 30 attempt starts in every rolling 10 seconds per acquisition client, with a
   cancellable wait before the next attempt. This is below the published 300; healthy normal cadence
   uses 2/300 (0.67%). The supported one-second minimum normally uses 10/300 (3.33%). Catch-up may be
   slower and remains visible; no fixed first-publication or ten-minute recovery guarantee is added.

## Amendment: At-Most-Once Delivery on Callback Failure (2026-12-14)

**Confirmed by owner 2026-12-14 (`PIT-DEC-008`, `docs/decisions/README.md`).** Append-only amendment
superseding `"exactly once"` / `"delivered downstream once"` wording in User Story 1 (Independent
Test and Acceptance Scenario 2), `SC-001`, and `SC-004` above. Delivery from `TradePoller` to the
downstream trade callback is **at-most-once** on callback failure: exact repeats are suppressed,
while a trade whose downstream callback raises an exception is logged, counted in `callback_errors`,
recorded as observed, and is not retried without stalling boundary advancement. Historical clauses
and evidence receipts above are retained as dated history and are not rewritten.
