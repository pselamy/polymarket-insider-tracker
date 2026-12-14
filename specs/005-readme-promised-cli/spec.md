# Feature Specification: Command Line That Delivers the README's Labeled Capabilities

**Feature Branch**: `005-readme-promised-cli`

**Created**: 2026-12-13

**Updated**: 2026-12-14

**Status**: Draft (not yet clarified; three questions open for Patrick)

**Input**: User description: "It's a CLI. It should do what we promised in the README. Lots of people
are starring our project. That's why we need to deliver on the labeled capabilities. Before we do
anything, enumerate and cite every last functional and non-functional requirement. Then a PRD, then a
design document that states, in great detail and with no ambiguity, what every single piece of the CLI
interface looks like."

**Citation and verification convention**:
- `README:L<n>` cites line(s) of `README.md` at revision `4380f24` (`origin/main` after #258).
- Code locations use repository-relative `path:line` references at revision `4380f24`, pointing to
  the code that performs the stated behavior or proves the stated gap (never a bare constant or
  docstring when performing code exists).
- `INV:` gives the matching row in `docs/requirements/REQUIREMENTS.md` (audited at older revision
  `49f8770`); every requirement here was independently checked against `4380f24`.
- **Strict provenance split**: Part I of both Functional Requirements and Non-Functional Requirements
  enumerates every promise made by `README.md` section by section, with no "as documented" shortcuts.
  Part II enumerates **new** requirements proposed by feature 005 (or carried from the constitution
  or slice 004 where `README.md` does not itself make the promise); `README.md` is never cited as the
  source for something it does not say.
- **Verification markers**: `*verified*` means the cited lines were opened and read at `4380f24` and
  confirm the stated behavior or gap; `*located*` means a location was found without re-reading the
  behavior; `*unchecked*` means no source line was opened. Exact per-marker counts are recorded in
  [checklists/requirements.md](checklists/requirements.md).

## User Scenarios & Testing *(mandatory)*

### User Story 1 - A newcomer installs the tool and verifies a real alert path (Priority: P1)

Someone who starred the repository follows the quick-start instructions, validates their
configuration, and runs a dry-run check to confirm that the tracker evaluates a suspicious trade,
reports whether alerts are reachable under the active configuration, and formats the expected alert
text when configured with a reachable threshold.

**Why this priority**: The README headline, summary, and "What It Detects" table are the public
contract newcomers evaluate first. Under the approved slice 004 default posture (`0.80` threshold vs
`0.450` pre-T027 ceiling), default configuration cannot raise an alert and must disclose that plainly
while a reachable threshold override demonstrates end-to-end alert formatting and dry-run safety.

**Independent Test**: From a clean checkout, follow the documented setup and service verification
steps, run configuration check under defaults to observe the reachability disclosure, then feed a
qualifying fixture trade through a dry run with a reachable threshold (or the revised default if
slice 004 is amended during clarification) and verify the recorded assessment and formatted output
match the sample alert.

**Acceptance Scenarios**:

1. **Given** a clean checkout and the default configuration, **When** the operator runs configuration
   validation, **Then** the output states plainly whether any trade can reach the configured alert
   threshold, reports the active threshold and best-case attainable score, and explains why.
2. **Given** a clean checkout with a reachable alert threshold and dry-run mode enabled, **When** a
   trade exceeds the size rule in a niche market, **Then** the tracker persists the risk assessment
   with dry-run disposition, performs zero external notification sends, writes zero deduplication
   state, and formats alert text matching the published sample.
3. **Given** no notification channel credentials are configured, **When** a qualifying assessment
   occurs outside dry-run mode, **Then** the tracker logs that no notification channel is configured
   and records the no-channels delivery disposition without crashing.

---

### User Story 2 - An operator runs the tracker unattended and trusts its operational state (Priority: P1)

An operator runs the tracker as a long-lived process and relies on its exit codes, HTTP health and
metrics endpoints, ingestion continuity/loss reporting, credential redaction, and graceful shutdown
to operate it safely.

**Why this priority**: Every detection capability depends on reliable trade ingestion, truthful
liveness and readiness probes, secret-free diagnostics, and clean termination.

**Independent Test**: Start the tracker against local services, simulate dependency outages,
transient and terminal upstream errors, quiet periods, and interrupt/terminate signals, and confirm
the documented readiness, health, metrics, loss-event, redaction, and exit behavior.

**Acceptance Scenarios**:

1. **Given** a running tracker, **When** PostgreSQL or Redis becomes unavailable or trade ingestion
   terminally fails or has no recent successful acquisition, **Then** readiness returns HTTP 503 with
   the failure reason and health identifies the affected component without exposing credentials.
2. **Given** a running tracker experiencing a recoverable ingestion degradation or possible data
   loss while still completing fresh acquisitions, **When** an operator queries readiness and health,
   **Then** readiness remains HTTP 200 with the component summarized as `"degraded"` and health
   exposes the error and recent loss state.
3. **Given** a running tracker, **When** it receives `SIGINT` or `SIGTERM`, **Then** it executes its
   bounded cleanup callbacks and exits cleanly with the documented exit code.
4. **Given** an invalid configuration, **When** the tracker starts, **Then** it exits with the
   documented configuration-error code and names the failing setting without echoing secrets or
   credential-bearing URLs.

---

### User Story 3 - A researcher inspects what was detected, what was excluded, and why (Priority: P2)

A researcher inspects persisted risk assessments and formatted alerts to see which labeled capability
fired, what source evidence and data-availability states were observed, and what remains observation-
only, enrichment-only, or deferred.

**Why this priority**: The README labels each capability with an explicit operational status. Runtime
evidence and alerts must match those labels so a reader never mistakes an observation or enrichment
record for a scored signal or financial advice.

**Independent Test**: Process fixture trades spanning usable and unusable daily volume, niche and
non-niche markets, low-activity proxy wallets, funding transfers, and detector failures, then compare
the persisted records and formatted alerts against each capability's stated contract.

**Acceptance Scenarios**:

1. **Given** a trade above the configured volume-impact threshold with recent usable 24-hour volume,
   **When** it is assessed, **Then** the persisted `004.1` evidence envelope records the trade
   notional, daily volume, recency metadata, measured volume impact, niche basis, and score, while
   keeping order-book depth impact marked unavailable and non-operational.
2. **Given** a trade of at least `$1,000` from a proxy wallet with transaction count strictly below
   the configured boundary, **When** it is assessed in the pre-T027 posture, **Then** the evidence
   envelope records the wallet observation with `age_state = unknown`,
   `group_status = unqualified_pre_T027`, `confidence = null`, score contribution `0`, and
   `signals_triggered` excluding the wallet group.
3. **Given** funding transfers traced for a low-activity candidate wallet, **When** they are persisted
   as research context, **Then** funding-chain data does not alter risk score, signal count, or alert
   wording.
4. **Given** any formatted alert, **When** it is rendered for any channel, **Then** it states that
   heuristic signals are evidence for research and neither proof of illegal activity nor financial
   advice.

---

### User Story 4 - A user discovers the full command-line interface from the tool and README (Priority: P2)

A user installs the package, runs the documented command name with help, and sees every option,
default, environment-variable fallback, precedence rule, and exit code without reading source code,
while existing working invocations remain protected by compatibility governance.

**Why this priority**: Patrick requires an unambiguous, fully specified CLI product contract whose
help text, README, and interface specification stay synchronized.

**Independent Test**: Invoke the installed command's help and compare every option, default,
environment fallback, precedence rule, and exit code against the README and interface contract;
verify pre-existing CLI invocations remain compatible unless an approved specification authorizes a
break and supplies a migration path.

**Acceptance Scenarios**:

1. **Given** a locked installation, **When** the user invokes the documented console command name,
   **Then** it runs the same CLI entry point as module invocation.
2. **Given** the tool's help output, **When** compared against the README and interface contract,
   **Then** all three list the exact same options, defaults, environment fallbacks, precedence rules,
   and exit codes.
3. **Given** a CLI invocation that worked before feature 005, **When** run after feature 005, **Then**
   it preserves compatible behavior unless an approved specification explicitly authorizes a change
   and provides a documented migration path.

### Edge Cases

- The configured alert threshold exceeds the highest attainable score under active live sources
  (default `0.80` vs `0.450` ceiling pre-T027).
- A setting is supplied via both a CLI option and an environment variable (`--log-level` vs
  `LOG_LEVEL`, `--dry-run` vs `DRY_RUN`, `--health-port` vs `HEALTH_PORT`).
- An unknown flag, a flag missing its value, or a `--health-port` outside `1–65535` is supplied.
- A deprecated setting (`POLYMARKET_WS_URL` or `POLYMARKET_API_KEY`) or legacy `DATABASE_URL` driver
  (`postgresql://`, `postgresql+asyncpg://`) or asyncpg-only query option is supplied.
- The retired official v1 trades URL (`https://data-api.polymarket.com/trades`) or a custom HTTP(S)
  proxy URL on a path other than `/v2/trades` is supplied.
- A quiet market produces empty or unchanged trade responses while acquisition continues succeeding.
- Trade volume exceeds one cycle's reachable depth, causing `possible-data-loss` behind a frozen
  boundary until continuity is proven or the recovery horizon expires.
- Two concurrent alert dispatches target the same `(channel, wallet, market)` identity, or a channel
  send exceeds its 45-second logical deadline and resists cancellation.
- Output is piped or redirected without an attached TTY.
- The health port (`8080`) collides with the optional Adminer development container (`8080` under
  `docker compose --profile tools`).

## Requirements *(mandatory)*

### Functional Requirements

#### Part I — README Promises (`README.md` at `4380f24`, section by section)

##### 1. Headline and Product Summary (`README:L3, L9`)

- **FR-001** *(Headline claim)*: `README:L3` states **"Detect informed money before the market
  moves."** [NEEDS CLARIFICATION: Nothing measures lead time over price moves, and the only recorded
  recall run failed (`specs/004-truthful-detection-contract/evidence/t027-partb-run1.md`). Keep the
  headline and add an explicit lead-time measurement, or reword the headline to match verified
  monitoring capabilities?]
  Source: `README:L3`. INV: FR-32. State: OPEN; no lead-time detector or measurement exists in
  `src/polymarket_insider_tracker/pipeline.py:520-562` or
  `src/polymarket_insider_tracker/detector/scorer.py:290-370`, *verified*.

##### 2. Supported Runtime and Verification Profiles (`README:L13-L25`, `L240-L286`)

- **FR-002** *(Verification profile runner)*: The repository MUST provide
  `scripts/verify.py --profile <static|compatibility|services|all>` where:
  - `static` runs lock validation (`uv lock --check`), Black formatting check, Ruff lint/import
    check, strict mypy (Python 3.11), strict Pyright on the production package (Python 3.11),
    Vulture dead-code check at default confidence with no exclusions/baselines, Complexipy cognitive
    complexity check (`<= 5` including module-level control flow, via `scripts/complexipy_gate.py`
    from a temporary directory with inline ignores and snapshots disabled), and native Ruff
    cyclomatic complexity (`<= 10`);
  - `compatibility` runs lock check, locked package imports, deterministic pytest suite, and
    hermetic story gate;
  - `services` runs real local service probes, the shared Redis behavioral contract
    (`tests/integration/test_redis_contract.py`), disposable-database migration verification, and
    service story gate;
  - `all` runs the deduplicated union of `static`, `compatibility`, and `services`.
  Source: `README:L24-L25, L242-L286`. INV: NFR-18. State: delivered;
  `scripts/verify.py:71-84,371-383` and `scripts/_verify_policy.py:10-165`, *verified*.

##### 3. Foundation Quick Start, Infrastructure, and Safe Migration Verification (`README:L29-L88`, `L288-L296`)

- **FR-003** *(Single canonical Psycopg 3 database URL)*: New configurations MUST use a single
  `postgresql+psycopg://` `DATABASE_URL` shared by both the application runtime and Alembic
  migrations, copied from `.env.example` into `.env`.
  Source: `README:L47-L58`. INV: FR-27. State: delivered;
  `src/polymarket_insider_tracker/config.py:150,184-187`,
  `src/polymarket_insider_tracker/storage/database_url.py:77-98`, `alembic/env.py:26-30`, and
  `.env.example:9`, *verified*.

- **FR-004** *(Local Docker infrastructure services)*: `docker compose up -d --wait postgres redis`
  MUST start PostgreSQL 15 on port `5432` and Redis 7 on port `6379` with health checks; optional
  `--profile tools` provides Adminer (`8080`) and RedisInsight (`5540`).
  Source: `README:L60-L65, L288-L296`. INV: NFR-20 (port collision tracked separately in NFR-014).
  State: delivered; `docker-compose.yml:1-63`, *verified*.

- **FR-005** *(Safe service probe and disposable migration verification)*:
  `scripts/runtime_services.py --phase <probe|migrations|all>` MUST probe PostgreSQL (`SELECT 1`
  via async Psycopg engine) and Redis (`PING`), then run Alembic `upgrade head` → `downgrade -1` →
  `upgrade head` plus an async query against a freshly generated disposable loopback database; it
  MUST always attempt to drop that disposable database in a `finally` block and MUST NEVER downgrade
  or drop the configured application database named in `.env`.
  Source: `README:L67-L75`. INV: FR-30. State: delivered;
  `scripts/runtime_services.py:189-215,222-241,269-304,307-329`, *verified*.

- **FR-006** *(Shared Redis behavioral contract against real loopback Redis)*: The `services`
  verification profile MUST execute `tests/integration/test_redis_contract.py` with
  `RUN_SERVICE_TESTS=1` against the loopback Redis inside a disposable key namespace, failing closed
  if Redis is unreachable and proving `fakeredis` matches real Redis for exercised operations.
  Source: `README:L75-L77, L252`. INV: NFR-17. State: delivered;
  `scripts/_verify_policy.py:129-134` and `tests/integration/test_redis_contract.py:79-128`,
  *verified*.

- **FR-007** *(Application database migration and pipeline start)*: `alembic upgrade head` MUST
  migrate the configured application database, and `python -m polymarket_insider_tracker` with no
  options MUST validate configuration, print the banner and redacted configuration summary, start
  the monitoring pipeline (contacting configured external services), and run until stopped or a
  terminal worker failure occurs.
  Source: `README:L79-L88`. INV: FR-24. State: delivered;
  `alembic/env.py:55-77`, `src/polymarket_insider_tracker/__main__.py:772-801`, and
  `src/polymarket_insider_tracker/__main__.py:706-756`, *verified*.

##### 4. CLI Options (`README:L90-L99`)

- **FR-008** *(Documented CLI options)*: `python -m polymarket_insider_tracker` MUST provide:
  - `--help`: display usage and options and exit;
  - `--version`: print program name and version and exit;
  - `--config-check`: validate offline configuration syntax and structure, print a redacted
    configuration summary and channel availability, and exit without starting the pipeline or
    contacting external services;
  - `--log-level <DEBUG|INFO|WARNING|ERROR|CRITICAL>`: override the configured logging level;
  - `--dry-run`: run the pipeline without sending external alerts or writing Redis deduplication
    keys;
  - `--health-port <1-65535>`: override the health check HTTP port (validated in `1–65535`).
  Source: `README:L83, L90-L99`. INV: FR-24, FR-25. State: delivered;
  `src/polymarket_insider_tracker/__main__.py:53-104,265-296,299-331,759-795` and
  `src/polymarket_insider_tracker/config_summary.py:11-47`, *verified*.

##### 5. Health and Observability Endpoints (`README:L101-L108`)

- **FR-009** *(Health HTTP server port and routes)*: While running, the tracker MUST serve HTTP
  routes `/live`, `/ready`, `/health`, and `/metrics` on `--health-port` (default `8080` or
  `HEALTH_PORT`).
  Source: `README:L103-L108`. INV: FR-28. State: delivered;
  `src/polymarket_insider_tracker/pipeline.py:408-419` and
  `src/polymarket_insider_tracker/ingestor/health.py:721-750`, *verified*.

- **FR-010** *(Liveness endpoint `/live`)*: `GET /live` MUST return HTTP `200` with JSON body
  `{"live": true}` while the event loop is running.
  Source: `README:L105`. INV: FR-28. State: delivered;
  `src/polymarket_insider_tracker/ingestor/health.py:707-709`, *verified*.

- **FR-011** *(Readiness endpoint `/ready`)*: `GET /ready` MUST return:
  - HTTP `200` with `{"ready": true, "components": ...}` when PostgreSQL, Redis, and trade
    acquisition can make progress;
  - HTTP `503` with `{"ready": false, "reason": ..., "components": ...}` when PostgreSQL or Redis is
    unavailable, ingestion has terminally failed, or the trade source has never completed a
    successful acquisition or its last completed fetch exceeds the staleness threshold (all
    classified `down`);
  - HTTP `200` with `"degraded"` in the components summary (and error details surfaced in `/health`)
    when ingestion is in a recoverable `degraded` or `possible-data-loss` state with a fresh
    successful acquisition.
  Source: `README:L106`. INV: FR-28, NFR-02. State: delivered;
  `src/polymarket_insider_tracker/ingestor/health.py:606-637`,
  `src/polymarket_insider_tracker/ingestor/readiness.py:17-52`, and
  `src/polymarket_insider_tracker/pipeline.py:251-302`, *verified*.

- **FR-012** *(Detailed health endpoint `/health`)*: `GET /health` MUST return a JSON report
  containing overall `status`, per-component statuses (`up`, `down`, `degraded`) with `latency_ms`
  and redacted `last_error`, successful-acquisition and trade timestamps and freshness indicators
  (`last_acquisition_time`, `last_trade_time`, `acquisition_freshness_seconds`,
  `trade_freshness_seconds`), stream summaries, top-level `last_error` (`null` when none), and the
  informational `alert_path` object.
  Source: `README:L107, L193`. INV: FR-28, FR-15. State: delivered;
  `src/polymarket_insider_tracker/ingestor/health.py:674-705` and
  `src/polymarket_insider_tracker/ingestor/alert_path_health.py:54-62`, *verified*.

- **FR-013** *(Prometheus metrics endpoint `/metrics`)*: `GET /metrics` MUST export Prometheus
  metrics including `polymarket_events_total`, `polymarket_events_per_second`,
  `polymarket_stream_status`, `polymarket_last_event_timestamp`, and `polymarket_health_status`, and
  MUST compute `polymarket_health_status` from the same combined snapshot as `/health` so the two
  never disagree for the same state.
  Source: `README:L108`. INV: FR-28, NFR-11, NFR-12. State: delivered (note: `/metrics` also exports
  `polymarket_event_latency_seconds` and `polymarket_ingest_*` metrics; `README:L108` omits the
  latency histogram); `src/polymarket_insider_tracker/ingestor/health.py:115-149,564-577,711-719`,
  *verified*.

##### 6. Safe Alert Delivery and Deduplication (`README:L110-L114`)

- **FR-014** *(Dry-run delivery and dedup safety)*: When `--dry-run` or `DRY_RUN=true` is active,
  the tracker MUST process all trades, persist qualifying assessments with
  `delivery_disposition="dry_run"`, make zero external notification requests, and write zero
  deduplication or claim keys to Redis.
  Source: `README:L97, L112, L140`. INV: FR-21. State: delivered;
  `src/polymarket_insider_tracker/alerter/dispatcher.py:206-216,602-603` and
  `src/polymarket_insider_tracker/pipeline.py:711-721,739-762`, *verified*.

- **FR-015** *(Channel-scoped delivery deduplication)*: Delivery history MUST be tracked per channel
  in Redis under `alert:dedup:<channel>:<wallet>:<market>` (lowercased wallet). A confirmed delivery
  suppresses duplicates on that channel for the dedup window while a channel whose delivery failed
  remains eligible for retry without being blocked by another channel's success.
  Source: `README:L113`. INV: FR-19. State: delivered;
  `src/polymarket_insider_tracker/alerter/history.py:94-96`,
  `src/polymarket_insider_tracker/alerter/_channel_delivery.py:38-71`, and
  `src/polymarket_insider_tracker/alerter/dispatcher.py:307-328,509-522`, *verified*.

- **FR-016** *(Atomic in-flight claim, 45 s logical deadline, and 60 s ambiguity suppression
  window)*: Before every channel send attempt, the dispatcher MUST atomically acquire
  `alert:ambiguous:<channel>:<wallet>:<market>` (`SET NX EX 60`) with a unique ownership token and
  re-check the dedup key under the claim, releasing via compare-and-delete on confirmed outcome so
  two concurrent dispatches for one `(channel, wallet, market)` cannot both deliver. On timeout or
  when a send exceeds its 45-second logical deadline, the send MUST be classified ambiguous
  regardless of any late return, a 60-second ambiguity window MUST suppress immediate duplicate
  retries, and if the send resists cancellation a background guard MUST renew the owned claim until
  the send truly terminates.
  Source: `README:L114`. INV: FR-19, NFR-05. State: delivered;
  `src/polymarket_insider_tracker/alerter/_channel_delivery.py:74-185` and
  `src/polymarket_insider_tracker/alerter/dispatcher.py:250-305,346-480,493-507`, *verified*.

##### 7. Environment Variables Table (`README:L118-L144`, `L54-L58`, `L320-L326`)

Every variable in the README Environment Variables table is enumerated below with its requiredness,
default, accepted range, and behavior:

- **FR-017** *(`DATABASE_URL`)*: Required, no default. PostgreSQL connection string validated as a
  canonical `postgresql+psycopg://` URL with host, database name, valid port (`1–65535`), and
  scannable URI characters. Bare `postgresql://` and legacy `postgresql+asyncpg://` spellings MUST
  be normalized to `postgresql+psycopg://` with a deprecation warning; asyncpg-specific query
  options (`prepared_statement_cache_size`, `prepared_statement_name_func`, `server_settings`,
  `ssl`) MUST be rejected before connection.
  Source: `README:L54-L58, L122, L320-L326`. INV: FR-27. State: delivered;
  `src/polymarket_insider_tracker/config.py:150,184-187` and
  `src/polymarket_insider_tracker/storage/database_url.py:33-98`, *verified*.

- **FR-018** *(`REDIS_URL`)*: Optional, default `redis://localhost:6379`. Must start with
  `redis://`, include a valid hostname and valid port, and contain only scannable URI characters.
  Source: `README:L123`. INV: RP-51. State: delivered;
  `src/polymarket_insider_tracker/config.py:111-120,206-210`, *verified*.

- **FR-019** *(`POLYGON_RPC_URL` and `POLYGON_FALLBACK_RPC_URL`)*: `POLYGON_RPC_URL` is optional
  with public working default `https://polygon-rpc.com`; `POLYGON_FALLBACK_RPC_URL` is optional with
  no default (`None`). Both MUST validate as `http://` or `https://` endpoints with valid hostname,
  valid port, no nested schemes, and scannable URI characters. When primary RPC retries fail,
  `PolygonClient` MUST fail over to `POLYGON_FALLBACK_RPC_URL` if configured and periodically retry
  the primary endpoint.
  Source: `README:L124-L125, L328-L329`. INV: RP-52. State: delivered;
  `src/polymarket_insider_tracker/config.py:100-108,123-125,224-233` and
  `src/polymarket_insider_tracker/profiler/chain.py:198-207,250-295`, *verified*.

- **FR-020** *(`POLYMARKET_TRADES_URL` default and v1 retirement rejection)*: Optional, default
  `https://data-api.polymarket.com/v2/trades`. Must validate as an HTTP(S) URL. Any URL targeting
  the retired official v1 route (`https://data-api.polymarket.com/trades`, retired `2026-10-24`,
  including trailing slash, query string, plain `http`, or userinfo) MUST be rejected at validation
  with an actionable migration message pointing to the v2 URL.
  Source: `README:L126`. INV: FR-05. State: delivered;
  `src/polymarket_insider_tracker/config.py:287-291` and
  `src/polymarket_insider_tracker/endpoints.py:23-68`, *verified*.

- **FR-021** *(`POLYMARKET_TRADES_URL` custom HTTP(S) proxy envelope contract)*: `README:L126`
  states "custom HTTP(S) proxies must serve the documented v2 envelope." Code and README MUST agree
  on which envelope a custom proxy URL uses.
  Source: `README:L126`. INV: FR-07. State: OPEN; `make_trades_source` only selects `V2TradesSource`
  when `urlsplit(url).path.rstrip("/") == "/v2/trades"` and routes every other custom HTTP(S) path
  to the v1 `TradesSourceClient` (`src/polymarket_insider_tracker/ingestor/acquisition.py:85-87,349-378`),
  *verified*.

- **FR-022** *(`POLYMARKET_TRADES_COVERAGE`)*: Optional, default `all`. Accepts `all` (all public
  participant observations, `takerOnly=false` / `taker_only=false`) or `taker-only` (provider's
  taker-only subset).
  Source: `README:L127, L153-L155`. INV: FR-02. State: delivered;
  `src/polymarket_insider_tracker/config.py:236-240,292-296`,
  `src/polymarket_insider_tracker/ingestor/acquisition.py:207`, and
  `src/polymarket_insider_tracker/ingestor/v2_page.py:96-107`, *verified*.

- **FR-023** *(`POLYMARKET_TRADES_POLL_INTERVAL_SECONDS`)*: Optional, default `5`, integer range
  `1–60` seconds between acquisition cycles.
  Source: `README:L128, L149-L150`. INV: FR-01. State: delivered;
  `src/polymarket_insider_tracker/config.py:297-303` and
  `src/polymarket_insider_tracker/ingestor/trade_poller.py:273,411-415`, *verified*.

- **FR-024** *(`POLYMARKET_TRADES_RECOVERY_HORIZON_SECONDS`)*: Optional, default `600`, integer
  range `60–3600` seconds defining the identity retention and loss-detection horizon (not a
  completeness guarantee).
  Source: `README:L129, L164`. INV: NFR-03. State: delivered;
  `src/polymarket_insider_tracker/config.py:304-310`,
  `src/polymarket_insider_tracker/ingestor/observation_boundary.py:327`, and
  `src/polymarket_insider_tracker/ingestor/trade_poller.py:538,657,722`, *verified*.

- **FR-025** *(`POLYMARKET_WS_URL` deprecation)*: Optional, no default, **deprecated**. Accepted
  only with `ws://` or `wss://` scheme (rejecting fragments and nested schemes), emits an actionable
  deprecation warning at configuration load and in `--config-check` without printing its value, and
  is never used for trade acquisition or reinterpreted as an HTTP source.
  Source: `README:L130, L172-L173, L314-L315`. INV: FR-26. State: delivered;
  `src/polymarket_insider_tracker/config.py:128-133,265-273,311-315` and
  `src/polymarket_insider_tracker/config_summary.py:35-37`, *verified*.

- **FR-026** *(`POLYMARKET_API_KEY` deprecation and anonymous operation)*: Optional, no default,
  **deprecated**. Accepted with a deprecation warning at configuration load and in `--config-check`
  and ignored; no API key is required for basic operation, and no credential is ever sent to the
  public Polymarket trades or CLOB endpoints (`auth=None`, `follow_redirects=False`, userinfo
  rejected on trades URL).
  Source: `README:L131, L143-L144`. INV: FR-26, NFR-07. State: delivered;
  `src/polymarket_insider_tracker/deprecated_api_key.py:24-31`,
  `src/polymarket_insider_tracker/config.py:316-318`,
  `src/polymarket_insider_tracker/config_summary.py:38-39`, and
  `src/polymarket_insider_tracker/ingestor/_http_attempt.py:164-166,191,227-233`, *verified*.

- **FR-027** *(`DISCORD_WEBHOOK_URL`, `TELEGRAM_BOT_TOKEN`, and `TELEGRAM_CHAT_ID`)*: Optional, no
  defaults. When `DISCORD_WEBHOOK_URL` is non-blank (and scannable), Discord webhook embed delivery
  is enabled. When both `TELEGRAM_BOT_TOKEN` and `TELEGRAM_CHAT_ID` are non-blank, Telegram
  MarkdownV2 Bot API delivery is enabled; setting only one keeps Telegram disabled.
  Source: `README:L132-L134, L233`. INV: FR-18. State: delivered (delivery mechanism; default
  reachability tracked in FR-046);
  `src/polymarket_insider_tracker/config.py:136-145,337-379`,
  `src/polymarket_insider_tracker/pipeline_components.py:107-137`,
  `src/polymarket_insider_tracker/alerter/channels/discord.py:80-157`, and
  `src/polymarket_insider_tracker/alerter/channels/telegram.py:103-191`, *verified*.

- **FR-028** *(`DETECTOR_ALERT_THRESHOLD`)*: Optional, default `0.80`, range `[0.0, 1.0]`. Sets the
  minimum weighted risk score required to trigger an alert using an inclusive `>=` comparison at the
  `0.001` score quantum.
  Source: `README:L135, L193`. INV: FR-14. State: delivered;
  `src/polymarket_insider_tracker/config.py:393-399` and
  `src/polymarket_insider_tracker/detector/scorer.py:66-68,310-312`, *verified*.

- **FR-029** *(`DETECTOR_FRESH_TRANSACTION_BOUNDARY`)*: Optional, default `5`, positive integer
  `> 0` (non-boolean, `1` to `2**53 - 1`). Sets the exclusive Polygon transaction-count boundary `B`
  so a proxy wallet qualifies when `nonce < B`.
  Source: `README:L136, L189`. INV: FR-12. State: delivered;
  `src/polymarket_insider_tracker/config.py:411-417` and
  `src/polymarket_insider_tracker/detector/fresh_wallet.py:289`, *verified*.

- **FR-030** *(`DETECTOR_SIZE_VOLUME_THRESHOLD`)*: Optional, default `0.02`, strict `>` comparison
  for trade-notional / 24-hour-volume ratio. The accepted range in `README.md` (`(0.0, 1.0]`) and
  `.env.example` MUST match the validated runtime range.
  Source: `README:L137`. INV: FR-10. State: OPEN; `config.py` intentionally allows any finite float
  `> 0.0` (including ratios above `1.0`, pinned by `tests/test_config.py:690-696`), while
  `README:L137` and `.env.example:51` state `(0.0, 1.0]`
  (`src/polymarket_insider_tracker/config.py:418-424`,
  `src/polymarket_insider_tracker/detector/size_anomaly.py:241,334`), *verified*.

- **FR-031** *(`DETECTOR_PERSIST_ASSESSMENTS`)*: Optional, default `true`. When `true`, signal-
  bearing assessments and `detector_failure` skip rows MUST be persisted to PostgreSQL; persistence
  failures MUST be counted and surfaced in `/health` `last_error` without blocking an otherwise
  authorized alert attempt.
  Source: `README:L138`. INV: FR-17, NFR-06. State: delivered;
  `src/polymarket_insider_tracker/config.py:406-410` and
  `src/polymarket_insider_tracker/pipeline.py:592-606,731-732,750-762,800-822`, *verified*.

- **FR-032** *(`LOG_LEVEL`, `DRY_RUN`, and `HEALTH_PORT`)*:
  - `LOG_LEVEL`: optional, default `INFO`, accepts `DEBUG`, `INFO`, `WARNING`, `ERROR`, `CRITICAL`;
  - `DRY_RUN`: optional, default `false`, boolean flag skipping external alert delivery;
  - `HEALTH_PORT`: optional, default `8080`, integer in `1–65535` setting the health HTTP server
    port.
  CLI flags (`--log-level`, `--dry-run`, `--health-port`) override the corresponding environment
  settings when provided.
  Source: `README:L96-L98, L103, L139-L141`. INV: FR-24. State: delivered;
  `src/polymarket_insider_tracker/config.py:460-476` and
  `src/polymarket_insider_tracker/__main__.py:291-292,759-770`, *verified*.

##### 8. Trade Ingestion Guarantees, Status, Metrics, and Live Smoke (`README:L146-L179`, `L301-L315`)

- **FR-033** *(Polling cadence, page acquisition, recovery fetch, and rate-limit claims)*: The
  tracker acquires public trades by near-real-time polling with a strictly increasing `end` cutoff
  per cycle so shared provider caches do not serve stale pages. `README.md`'s description of page
  size, recovery requests, reachable depth, and request-rate budget MUST match what runs on the
  default `/v2/trades` endpoint.
  Source: `README:L148-L151, L159-L160, L164-L166`. INV: FR-06, NFR-01. State: OPEN; `README`
  describes v1 mechanics (one 10,000-row page, single recovery page at `offset=10000`, two
  10,000-row pages reachable depth, and "about 1% of 200 requests per 10 seconds"), whereas the
  default `/v2/trades` path runs a bounded cursor walk of up to 20 pages of 1,000 rows (20,000 rows
  total, no `offset=10000` recovery) governed by a 30-attempt-starts-per-10-seconds rolling budget
  (`src/polymarket_insider_tracker/ingestor/acquisition.py:227-277`,
  `src/polymarket_insider_tracker/ingestor/v2_cursor_walk.py:136-160,200-220`,
  `src/polymarket_insider_tracker/ingestor/v2_page.py:96-107`,
  `src/polymarket_insider_tracker/ingestor/_attempt_budget.py:81-98,136-146`; v1 client at
  `src/polymarket_insider_tracker/ingestor/trades_source.py:215-237`), *verified*.

- **FR-034** *(Client-side validation, sorting, composite identity deduplication, and ordered
  delivery)*: The poller MUST strictly validate each raw trade row on the client, assign a composite
  observation identity (`transactionHash`, lowercased `proxyWallet`, `conditionId`, `asset`, `side`,
  canonical `price`, canonical `size`, `timestamp`), preserve distinct wallet observations within the
  same transaction while suppressing exact repeats, and deliver each new observation to the detection
  pipeline exactly once, oldest first.
  Source: `README:L151-L155`. INV: FR-03. State: delivered;
  `src/polymarket_insider_tracker/ingestor/trade_rows.py:192-238,271-281,308-319` and
  `src/polymarket_insider_tracker/ingestor/trade_poller.py:742-780`, *verified*.

- **FR-035** *(Durable Redis boundary, continuity proof, and `possible-data-loss` state)*: The
  tracker MUST store a durable complete-through boundary, recent identity window, and loss events in
  Redis. A cycle advances the durable boundary only when it provably reaches the previous boundary
  (oldest row strictly older than the boundary AND every retained newer identity reappears). When
  continuity cannot be proven, the tracker MUST enter the visible `possible-data-loss` state with a
  frozen boundary while continuing to deliver new observations downstream.
  Source: `README:L157-L161, L308-L312`. INV: FR-04. State: delivered;
  `src/polymarket_insider_tracker/ingestor/observation_boundary.py:259-292,304-352` and
  `src/polymarket_insider_tracker/ingestor/trade_poller.py:558-652`, *verified*.

- **FR-036** *(Durable loss-event recording and re-anchoring)*: When an unproven gap ages past the
  recovery horizon (`horizon-expired` or `continuity-mismatch`), or on a restart whose saved
  boundary is older than the recovery horizon (`restart-beyond-horizon`), the tracker MUST write a
  durable loss event to Redis, log it, increment the loss counter, and only then re-anchor the
  boundary.
  Source: `README:L161-L166, L308-L312`. INV: FR-04. State: delivered;
  `src/polymarket_insider_tracker/ingestor/trade_poller.py:528-556,598-617,654-682` and
  `src/polymarket_insider_tracker/ingestor/observation_boundary.py:304-338,380-384`, *verified*.

- **FR-037** *(Metadata-independent startup and outcome repair)*: Trade acquisition MUST start
  before the market-metadata crawl finishes; market metadata MUST only repair missing trade outcomes
  and enrich downstream detection rather than blocking ingestion startup.
  Source: `README:L166-L167`. INV: FR-08. State: delivered;
  `src/polymarket_insider_tracker/pipeline.py:421-432,466-475`,
  `src/polymarket_insider_tracker/ingestor/trade_poller.py:782-812`, and
  `src/polymarket_insider_tracker/ingestor/trade_rows.py:291-305`, *verified*.

- **FR-038** *(Ingestion status fields and `polymarket_ingest_*` metrics)*: Ingestion status MUST
  expose lifecycle state (`running`, `degraded`, `possible-data-loss`, `failed`), `last_success_at`,
  `last_trade_at`, `provider_lag_seconds` (freshness relative to provider timestamp, not
  first-publication latency), duplicate and invalid-row counts, and recent loss events; Prometheus
  metrics MUST export the `polymarket_ingest_` metric family (`polymarket_ingest_state`,
  `polymarket_ingest_requests_total`, `polymarket_ingest_rows_total`,
  `polymarket_ingest_boundary_timestamp_seconds`, `polymarket_ingest_provider_lag_seconds`,
  `polymarket_ingest_page_span_seconds`, `polymarket_ingest_loss_events_total`,
  `polymarket_ingest_request_duration_seconds`).
  Source: `README:L169-L171`. INV: FR-28, NFR-11. State: delivered;
  `src/polymarket_insider_tracker/ingestor/trade_poller.py:110-160,328-352,506-517,814-836,856-867`,
  *verified*.

- **FR-039** *(On-demand bounded aggregate-only live-safe smoke check)*: `scripts/trades_smoke.py`
  MUST provide an on-demand, bounded, aggregate-only live smoke check (`--live --window-seconds 5
  --json`), refuse to make any network request unless `--live` is passed explicitly, and never run
  in automated unit tests or CI.
  Source: `README:L175-L179`. INV: FR-31, NFR-16. State: delivered;
  `scripts/trades_smoke.py:371-420`, `scripts/_verify_policy.py:10-165` (absent from all profiles),
  and `.github/workflows/ci.yml:21-160` (absent from CI jobs), *verified*.

##### 9. What It Detects, Risk Scoring, Versioning, and Sample Alert (`README:L183-L213`)

- **FR-040** *(Size anomalies and non-operational order-book depth)*: Flag a trade whose notional is
  strictly greater (`>`) than `DETECTOR_SIZE_VOLUME_THRESHOLD` (default `2%`) of usable 24-hour
  Gamma USD volume observed within a `0–600 s` recency window. Order-book depth impact MUST remain
  non-operational (`book_impact_measured = None`, `book_depth_available = False`, never supplied by
  the live pipeline).
  Source: `README:L187`. INV: FR-09. State: delivered;
  `src/polymarket_insider_tracker/detector/size_anomaly.py:168-181,231,241,334-338`,
  `src/polymarket_insider_tracker/detector/volume_state.py:168-170,253-265`,
  `src/polymarket_insider_tracker/ingestor/gamma_volume_refresh.py:54-68`, and
  `src/polymarket_insider_tracker/pipeline.py:679-685`, *verified*.

- **FR-041** *(Niche market context modifier)*: Apply a `1.5x` multiplier to size confidence (or a
  `0.20` base confidence when no volume-impact score fired) when usable 24-hour volume is
  `< $50,000`, OR from a real niche-prone metadata category (`science`, `tech`, `finance`, `other`)
  ONLY when no volume value was observed (volume state `unavailable` or `missing`). Niche context
  modifies the size group and MUST NEVER be counted as a separate detector group.
  Source: `README:L188`. INV: FR-11. State: delivered;
  `src/polymarket_insider_tracker/detector/volume_state.py:279-294`,
  `src/polymarket_insider_tracker/detector/size_anomaly.py:290-304`, and
  `src/polymarket_insider_tracker/detector/scorer.py:79-94`, *verified*.

- **FR-042** *(Low-activity proxy wallets — non-scoring pre-T027 observation)*: On trades with
  notional `>= $1,000`, inspect the trade's `proxyWallet` Polygon transaction count against the
  exclusive boundary `nonce < DETECTOR_FRESH_TRANSACTION_BOUNDARY` (default `5`). Live wallet age
  has no operational source (`get_first_transaction` returns `None`, so `age_state = unknown`). In
  the pre-T027 posture (`wallet.group_status = unqualified_pre_T027`), observations MUST be recorded
  in the `004.1` evidence envelope with `confidence = null`, empty `factors`, score contribution
  `"0"`, and `signals_triggered` excluding the wallet group.
  Source: `README:L189`. INV: FR-12. State: delivered;
  `src/polymarket_insider_tracker/detector/fresh_wallet.py:97-101,216-263,289`,
  `src/polymarket_insider_tracker/profiler/chain.py:512-525`,
  `src/polymarket_insider_tracker/detector/scorer.py:366-369`, and
  `src/polymarket_insider_tracker/detector/evidence_document.py:77-96,151`, *verified*.

- **FR-043** *(Funding chains — enrichment only)*: Perform best-effort Polygon USDC/MATIC transfer
  tracing for candidate wallets and persist traced transfers as research context. Funding-chain data
  MUST NOT alter risk score, signal count, or alert wording.
  Source: `README:L190`. INV: FR-13. State: delivered;
  `src/polymarket_insider_tracker/profiler/funding.py:108-188`,
  `src/polymarket_insider_tracker/pipeline.py:553-555,608-669`,
  `src/polymarket_insider_tracker/detector/scorer.py:349-369`, and
  `src/polymarket_insider_tracker/alerter/formatter.py:96-135`, *verified*.

- **FR-044** *(Backtesting and calibration — deferred)*: Persisted `risk_assessments` rows provide
  future-compatible research records; no executable backtesting or statistical calibration workflow
  or CLI flag (`--backtest`, `--calibrate`) exists in this release, and documentation MUST keep
  this capability labeled Deferred.
  Source: `README:L191`. INV: FR-33. State: deferred by `README:L191` and slice 004 FR-014; absence
  of CLI flags checked by `tests/detector/test_capability_consistency.py:746-768`, *verified*.

- **FR-045** *(Risk scoring weights, multi-signal bonus, and threshold qualification)*: Risk scoring
  MUST combine signals with immutable default weights (`fresh_wallet: 0.40`, `size_anomaly: 0.35`,
  `niche_market: 0.25`), quantize to `0.001`, apply the two-group `1.2x` bonus only post-T027 when
  two groups score (with the unreachable `3+` branch removed while retaining `multi_signal_bonus_3`
  as a neutral `1` compatibility key in `scoring_config`), and decide `should_alert` via inclusive
  `>=` against the quantized `DETECTOR_ALERT_THRESHOLD`.
  Source: `README:L135, L193`. INV: FR-14. State: delivered;
  `src/polymarket_insider_tracker/detector/scorer.py:66-94,207-232,306-312,349-369`,
  *verified*.

- **FR-046** *(Default alert-path posture and slice 004 alignment)*: Under the approved slice 004
  contract (`specs/004-truthful-detection-contract/spec.md:L110-L111` FR-002 and `:L349` owner
  decision D2 = R0), `DETECTOR_ALERT_THRESHOLD` remains `0.80` while only the size group scores
  pre-T027 (ceiling `0.450 = 0.75 * (0.35 + 0.25)`), so the default alert path is intentionally
  unreachable and disclosed as such (`README:L135, L193`).
  [NEEDS CLARIFICATION: Keep the approved slice 004 decision (D2 = R0: retain default threshold
  `0.80` with the unreachable default alert path disclosed), or revisit it so a qualifying trade can
  alert under defaults? Changing the `0.80` default amends slice 004 FR-002 and requires owner
  approval and a migration path under Constitution Principle V.]
  Source: `README:L9, L135, L193`; `specs/004-truthful-detection-contract/spec.md:L110-L111, L349`.
  INV: FR-16. State: OPEN pending owner decision on revisiting slice 004; current ceiling `0.450` vs
  `0.80` computed in `src/polymarket_insider_tracker/detector/alert_path.py:87-116`, *verified*.

- **FR-047** *(Runtime alert-path reachability disclosure on three surfaces)*: The runtime MUST
  report whether the configured threshold is reachable (`reachable` / `unreachable`, threshold,
  ceiling, `wallet_group_status`, `wallet_age_source`) on three surfaces: startup log (`WARNING`
  `default alert path unreachable: ...` or `INFO` when reachable), `--config-check` and startup
  summary (`Alert Path: ...`), and `/health` (`alert_path` JSON object, informational without
  changing HTTP status or `/ready`).
  Source: `README:L193`. INV: FR-15. State: delivered;
  `src/polymarket_insider_tracker/detector/alert_path.py:61-84,100-127`,
  `src/polymarket_insider_tracker/config_summary.py:47`,
  `src/polymarket_insider_tracker/ingestor/alert_path_health.py:48-62`, and
  `src/polymarket_insider_tracker/pipeline.py:404`, *verified*.

- **FR-048** *(Persisted assessment versioning and legacy row labeling)*: Every newly persisted risk
  assessment MUST record `scoring_algorithm_version = "004.1"` and its complete `004.1` evidence
  envelope in `scoring_config`; rows created before versioning existed MUST be labeled
  `legacy-unversioned`.
  Source: `README:L9, L193`. INV: FR-17. State: delivered;
  `src/polymarket_insider_tracker/detector/scorer.py:344-345`,
  `src/polymarket_insider_tracker/assessment_row.py:64-65`,
  `src/polymarket_insider_tracker/detector/evidence_document.py:183-211`, and
  `alembic/versions/rev_20260910_0000_safe_observable_operation.py:88-96`, *verified*.

- **FR-049** *(README sample alert fidelity)*: The plain-text sample alert block in `README.md` MUST
  equal the real `AlertFormatter(verbosity="detailed")` plain-text output for the pinned fixture
  assessment, verified by `tests/test_readme_sample.py`.
  Source: `README:L195-L213`. INV: FR-23. State: delivered;
  `src/polymarket_insider_tracker/alerter/formatter.py:96-135,361-393` and
  `tests/test_readme_sample.py:95-130`, *verified*.

##### 10. Architecture, Components, and Graceful Shutdown (`README:L217-L237`)

- **FR-050** *(End-to-end component wiring and CLOB rate limiting)*: The pipeline MUST wire public
  trade polling (`TradePoller`) → on-chain wallet profiling (`PolygonClient`, `WalletAnalyzer`,
  `FundingTracer`) → detection and scoring (`FreshWalletDetector`, `SizeAnomalyDetector`,
  `RiskScorer`) → alerting (`AlertFormatter`, `AlertDispatcher`, `AlertHistory`), with CLOB REST
  requests governed by a rate limiter.
  Source: `README:L219-L235`. INV: RP-74, RP-75. State: delivered;
  `src/polymarket_insider_tracker/pipeline_components.py:140-242`,
  `src/polymarket_insider_tracker/pipeline.py:520-562`, and
  `src/polymarket_insider_tracker/ingestor/clob_client.py:35-66`, *verified*.

- **FR-051** *(Graceful SIGTERM/SIGINT shutdown)*: On `SIGTERM` or `SIGINT`, the tracker MUST trap
  the signal, initiate graceful shutdown, run registered cleanup callbacks within the bounded
  shutdown timeout, stop background tasks and connections cleanly, and force exit on a second
  signal.
  Source: `README:L236`. INV: FR-29. State: delivered;
  `src/polymarket_insider_tracker/shutdown.py:184-201,257-320` and
  `src/polymarket_insider_tracker/__main__.py:727-750`, *verified*.

##### 11. Troubleshooting Promises (`README:L299-L330`)

- **FR-052** *(Transient bounded retries, terminal failure stop, and quiet-period visibility)*:
  - Transient trade-provider failures MUST retry with bounded jittered backoff (respecting capped
    `Retry-After`) and transition ingestion to `degraded`;
  - Terminal provider responses (non-transient HTTP 4xx such as 400/401/403/404/410, or an
    incompatible/unparseable response body) MUST stop acquisition and transition ingestion to
    `failed` (and pipeline state to `ERROR`);
  - During a quiet market interval with no new trades, `last_success_at` MUST keep advancing while
    `last_trade_at` does not advance.
  Source: `README:L301-L306`. INV: NFR-04, NFR-02. State: delivered;
  `src/polymarket_insider_tracker/ingestor/_http_attempt.py:144-146,237-263`,
  `src/polymarket_insider_tracker/ingestor/_retry.py:36-60`,
  `src/polymarket_insider_tracker/ingestor/trades_source.py:239-258,300-313`,
  `src/polymarket_insider_tracker/ingestor/trade_poller.py:427-437,499-524,844-855`, and
  `src/polymarket_insider_tracker/pipeline.py:477-481`, *verified*.

  *(Note: Troubleshooting promises for `possible-data-loss` at `README:L308-L312`,
  `POLYMARKET_WS_URL` warning at `README:L314-L315`, `DATABASE_URL` normalization and asyncpg option
  rejection at `README:L320-L326`, and Polygon RPC fallback at `README:L328-L329` are enumerated in
  FR-035, FR-036, FR-025, FR-017, and FR-019 above.)*

##### 12. Public Disclaimer and License (`README:L333-L344`)

- **FR-053** *(Public legal and financial disclaimer preservation)*: Public documentation MUST
  preserve the visible disclaimer stating all five points: (1) software is provided for educational
  and research purposes only, (2) heuristic research signals are evidence for investigation and not
  proof of illegal activity, (3) trading prediction markets involves significant financial risk and
  the tool does not constitute financial advice, (4) insider trading is illegal in regulated markets
  and the tool is for transparency and research, and (5) users are responsible for compliance with
  applicable laws.
  Source: `README:L193, L333-L340`; Constitution Principle I (`.specify/memory/constitution.md:L22-L28`).
  INV: NFR-21. State: delivered in `README.md:193,333-340`, *verified*.

- **FR-054** *(MIT License)*: The repository MUST ship under the MIT License in `LICENSE`.
  Source: `README:L7, L342-L344`. INV: NFR-15. State: delivered in `LICENSE:1-5` (note:
  `pyproject.toml:1-6` omits a `license` metadata field), *verified*.

---

#### Part II — Proposed New Requirements (Feature 005 Additions)

*These requirements are proposed by feature 005 (or carried from the constitution / slice 004) and
are NOT promises currently made by `README.md`.*

- **FR-055** *(Installed console-script command name)*: The package MUST expose an installed console
  command name (e.g., `polymarket-insider-tracker`, matching `prog="polymarket-insider-tracker"` in
  `create_parser`), rather than requiring `python -m polymarket_insider_tracker`.
  Source: New in feature 005 (prompt requirement; `README:L93` currently shows only module
  invocation). State: OPEN; `src/polymarket_insider_tracker/__main__.py:59-60` names
  `polymarket-insider-tracker`, while `pyproject.toml:1-20` defines no `[project.scripts]` entry,
  *verified*.

- **FR-056** *(Documented CLI exit codes)*: The CLI MUST exit with stable codes for success (`0`),
  runtime/pipeline error (`1`), configuration error (`2`), and user interruption (`130`), and both
  `README.md` and the CLI interface contract MUST document every exit code and its meaning.
  Source: New in feature 005 (codes implemented in code, undocumented in `README.md`). INV: FR-24.
  State: OPEN; exit codes are returned at
  `src/polymarket_insider_tracker/__main__.py:331,349-354,748-756,783-784,800-801`, but `README.md`
  does not list them (`README:L90-L99`), *verified*.

- **FR-057** *(Complete option defaults, environment fallbacks, and precedence in help)*: The CLI's
  `--help` output MUST state every option's default value, corresponding environment-variable
  fallback, and CLI-over-environment precedence rule, and MUST match `README.md` and the interface
  contract.
  Source: New in feature 005 (current `README:L90-L99` and `--help` omit environment fallbacks,
  defaults, and precedence). State: OPEN;
  `src/polymarket_insider_tracker/__main__.py:72-104` prints `"default: from settings"` without
  naming environment variables, defaults, or precedence, *verified*.

- **FR-058** *(CLI backward compatibility per Constitution Principle V)*: Command-line invocations,
  flags, and environment variables that work at revision `4380f24` MUST remain compatible unless an
  approved specification explicitly authorizes a breaking change AND supplies a documented migration
  path.
  Source: Constitution Principle V (`.specify/memory/constitution.md:L54-L56`). State: OPEN
  (governing constraint for feature 005 CLI changes); baseline parser and flag handling at
  `src/polymarket_insider_tracker/__main__.py:53-104,759-801`, *verified*.

- **FR-059** *(Every runtime configuration key documented)*: Every environment variable read by
  runtime configuration MUST be documented in `README.md` and `.env.example` with its default,
  accepted range, and behavior.
  Source: New in feature 005; Constitution Principle II (`.specify/memory/constitution.md:L30-L32`).
  INV: FR-20. State: OPEN; `DETECTOR_DEDUP_WINDOW_SECONDS` (default `3600`, `ge=0`) is read at
  `src/polymarket_insider_tracker/config.py:400-405` and wired at
  `src/polymarket_insider_tracker/pipeline_components.py:217-218`, but is absent from
  `README:L118-L141` and `.env.example:1-54`, *verified*.

- **FR-060** *(Research-only statement inside every formatted alert)*: Every formatted alert (plain
  text, Discord embed, and Telegram MarkdownV2) MUST include a clear statement that heuristic
  signals are evidence for research and neither proof of illegal activity nor financial advice.
  Source: Slice 004 FR-017 (`specs/004-truthful-detection-contract/spec.md:L187`) and Constitution
  Principle I (`.specify/memory/constitution.md:L24-L28`). *(Note: `README:L193, L333-L340` state
  the disclaimer in documentation, not as a promise on alert payloads.)* INV: FR-22. State: OPEN;
  `src/polymarket_insider_tracker/alerter/formatter.py:213-269,285-325,361-393` emits no
  research-only / non-advice disclaimer in any alert format, *verified*.

- **FR-061** *(CLI command shape)*: Define the top-level CLI command structure.
  [NEEDS CLARIFICATION: Keep one command that only runs the monitoring pipeline as today, or adopt
  one command with sub-commands for the operational workflows `README.md` currently shows as
  separate scripts or flags (configuration check at `README:L83`, service/migration verification at
  `README:L70`, and live-safe smoke check at `README:L178`)?]
  Source: New in feature 005 (context: separate invocations shown at `README:L70, L83-L84, L178`).
  State: OPEN; current entry point parses only flat options at
  `src/polymarket_insider_tracker/__main__.py:53-104`, *verified*.

---

### Non-Functional Requirements

#### Part I — README Promises (`README.md` at `4380f24`)

- **NFR-001** *(Security — centralized credential redaction)*: Credentials and credential-bearing
  URLs (userinfo, query tokens, and endpoint paths) MUST NEVER appear in logs, `/health` responses,
  `--config-check` output, or configuration validation errors.
  Source: `README:L107`. INV: NFR-08. State: delivered;
  `src/polymarket_insider_tracker/redaction.py:144-169,310-372,408-417`,
  `src/polymarket_insider_tracker/__main__.py:120-142,176-263,392-400`, and
  `src/polymarket_insider_tracker/ingestor/health.py:87-93,670`, *verified*.

- **NFR-002** *(Compatibility — supported Python versions and platforms)*: Support CPython `3.11`,
  `3.12`, and `3.13` and reject Python `3.10` and `3.14+` via package metadata; treat Ubuntu 24.04
  `x86_64` as the blocking Linux reference environment and Apple Silicon macOS (`arm64`) as
  advisory CI compatibility plus local release evidence.
  Source: `README:L15-L20`. INV: NFR-14. State: delivered;
  `pyproject.toml:6` (`requires-python = ">=3.11,<3.14"`) and
  `.github/workflows/ci.yml:24,43-48,123-145`, *verified*.

- **NFR-003** *(Reproducibility — locked installation with uv)*: Reproducible installation MUST be
  governed by `uv >=0.11,<0.12` (CI pinned to `0.11.26`) and `uv sync --locked --all-extras` against
  the checked-in `uv.lock`.
  Source: `README:L21-L22, L41-L45`. INV: NFR-13. State: delivered;
  `pyproject.toml:63-64`, `.github/workflows/ci.yml:28-37`, and `scripts/_verify_policy.py:11`,
  *verified*.

- **NFR-004** *(Usability — foundation quick-start duration under 5 minutes)*: The documented
  foundation verification path (including locked Python dependency installation and excluding only
  the first download of the PostgreSQL and Redis container images; excluding live monitoring) MUST
  complete in under five minutes.
  Source: `README:L29-L33`. INV: NFR-19. State: OPEN at `4380f24`; a historical clean-checkout
  foundation timing of `92s` was recorded on Apple Silicon at commit `709ba6b`
  (`specs/002-reproducible-runtime/evidence/verification.md:135-155`), but no end-to-end timing of
  the exact current README foundation sequence (`uv sync`, `docker compose up`,
  `runtime_services.py --phase all`, `alembic upgrade head`, `--config-check`) is recorded at
  `4380f24`, *verified*.

- **NFR-005** *(Foundation path isolation)*: The documented foundation verification path MUST NOT
  contact Polymarket, Polygon, Discord, or Telegram; the on-demand live smoke check MUST NEVER run
  in automated tests or CI.
  Source: `README:L31-L33, L175`. INV: NFR-16. State: delivered;
  `scripts/runtime_services.py:189-215` (contacts only loopback PostgreSQL and Redis),
  `scripts/trades_smoke.py:404-411` (refuses network calls without `--live`), and
  `.github/workflows/ci.yml:21-160` (never invokes `trades_smoke.py`), *verified*.

- **NFR-006** *(Test quality — no `unittest.mock`)*: Automated tests MUST use working fakes and real
  values instead of `unittest.mock` or `mock`, enforced by an AST policy test across `tests/` and
  root `conftest.py`.
  Source: `README:L251-L253`. INV: NFR-17. State: delivered;
  `tests/tooling/test_test_quality.py:103-132`, *verified*.

- **NFR-007** *(Observability — `/health` and `/metrics` consistency)*: The exported Prometheus
  `polymarket_health_status` gauge MUST be derived from the exact same combined component-and-stream
  snapshot as `/health` so the two cannot report contradictory states.
  Source: `README:L108`. INV: NFR-12. State: delivered;
  `src/polymarket_insider_tracker/ingestor/health.py:564-577,698-719`, *verified*.

- **NFR-008** *(Reliability — non-blocking assessment persistence)*: Assessment persistence failures
  MUST be recorded and surfaced in `/health` `last_error` without blocking the monitoring pipeline
  or an authorized alert attempt.
  Source: `README:L107, L138`; Constitution Principle IV (`.specify/memory/constitution.md:L51-L52`).
  INV: NFR-06. State: delivered;
  `src/polymarket_insider_tracker/pipeline.py:750-762,800-822`, *verified*.

- **NFR-009** *(Reliability — bounded trade-source retry and concurrency safety)*: Transient
  trade-source errors MUST retry with bounded backoff (`MAX_RETRIES=4`, capped exponential backoff
  plus capped `Retry-After`) and concurrent alert dispatches for one `(channel, wallet, market)`
  MUST NEVER both deliver.
  Source: `README:L114, L302-L303`. INV: NFR-04, NFR-05. State: delivered;
  `src/polymarket_insider_tracker/ingestor/_retry.py:36-60`,
  `src/polymarket_insider_tracker/ingestor/v2_cursor_walk.py:169-183`, and
  `src/polymarket_insider_tracker/alerter/dispatcher.py:493-522`, *verified*.

#### Part II — Proposed New Non-Functional Requirements (Feature 005 & Constitutional Boundaries)

*These requirements are proposed by feature 005 or grounded in the constitution rather than stated
as promises in `README.md`.*

- **NFR-010** *(Scope — read-only monitoring, no order placement)*: The software MUST remain a
  read-only research and monitoring tool with zero order-placement, trade-execution, or account-
  creation functionality.
  Source: Constitution Principle I (`.specify/memory/constitution.md:L22-L28`). *(Note:
  `README:L333-L340` states the research/non-advice disclaimer but does not itself assert absence of
  order placement.)* INV: NFR-21. State: delivered; no order-placement code exists in `src/`
  (`src/polymarket_insider_tracker/ingestor/clob_client.py:162-391` performs read-only
  metadata/orderbook/price queries with no auth or order calls, and `grep` over `src/` finds zero
  `place_order`/`create_order`/`post_order`/`cancel_order` symbols), *verified*.

- **NFR-011** *(Test isolation — deterministic test suite)*: Automated tests MUST NOT contact
  Polymarket, Polygon, Discord, or Telegram, and MUST be isolated from any contributor `.env` file
  or application environment variables.
  Source: Constitution Principle IV (`.specify/memory/constitution.md:L46-L48`). *(Note:
  `README:L31-L33` covers the foundation path and `README:L175` covers the live smoke check; neither
  alone states the full test-suite guarantee.)* INV: NFR-16. State: delivered for deterministic
  gates; `tests/conftest.py:24-36` isolates working directory from `.env`,
  `tests/test_harness_isolation.py:10-19` verifies isolation, and `scripts/verify.py:95-115` scrubs
  application/service environment variables for `tests` and `stories`, *verified*.

- **NFR-012** *(Security — health server bind interface disclosure or configurability)*: The network
  interface the unauthenticated health HTTP server binds MUST be either configurable (defaulting
  safely) or explicitly documented in `README.md`.
  Source: New in feature 005 (exposure gap identified in audit). INV: NFR-09. State: OPEN;
  `src/polymarket_insider_tracker/ingestor/health.py:746` binds `0.0.0.0` unconditionally with no
  authentication and `README:L103-L108` does not state the bind address, *verified*.

- **NFR-013** *(Privacy — outbound alert payload disclosure)*: `README.md` MUST state which fields
  leave the host when Discord or Telegram alerts are enabled (wallet address, Polygonscan link,
  market title/link, trade side/outcome/price/notional, volume comparison, and risk score).
  Source: New in feature 005 (privacy gap identified in audit). INV: NFR-10. State: OPEN;
  `src/polymarket_insider_tracker/alerter/formatter.py:137-148,213-269,285-325` transmits those
  fields to Discord/Telegram while `README.md` contains no outbound-data statement, *verified*.

- **NFR-014** *(Usability — non-colliding default local ports)*: Default local ports documented for
  the tracker and its Docker Compose services MUST NOT collide.
  Source: New in feature 005 (usability gap). INV: NFR-20. State: OPEN; `HEALTH_PORT` defaults to
  `8080` (`src/polymarket_insider_tracker/config.py:465-471`, `README:L141`) and Compose `adminer`
  under `--profile tools` also defaults to `8080` (`docker-compose.yml:42`, `.env.example:17`,
  `README:L294`), *verified*.

- **NFR-015** *(Interface stability — automated drift gate)*: An automated verification check MUST
  enforce that the CLI help output, `README.md` CLI documentation, and the CLI interface contract
  agree on every option, default, environment fallback, precedence rule, and exit code.
  Source: New in feature 005. State: OPEN; no such check exists in `scripts/_verify_policy.py:10-165`
  or `tests/test_readme_sample.py:122-163`, *verified*.

### Key Entities

- **Command**: The installed CLI entry point, its command/sub-command shape, flags, defaults,
  environment-variable fallbacks, precedence rules, human-readable output, and exit codes.
- **Configuration Setting**: An environment variable or CLI flag with its requiredness, default,
  validation range, deprecation status, redaction rule, and documented behavior.
- **Labeled Capability**: A row of the README "What It Detects" table together with its operational
  status (`Operational (Scoring)`, `Operational (Size Modifier)`,
  `Operational Observation (Non-Scoring Pre-T027)`, `Enrichment Only`, `Deferred`) and qualifiers.
- **Ingestion State & Loss Event**: The poller's lifecycle state, durable complete-through boundary,
  recent identity window, freshness timestamps, metrics, and recorded data-loss intervals.
- **Risk Assessment**: The durable research record of an evaluated trade, its `004.1` evidence
  envelope, scoring version, effective threshold, and delivery disposition.
- **Alert**: The formatted notification produced for a qualifying assessment, including the
  research-only and non-financial-advice disclaimer and channel-scoped delivery state.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: A new user following only the public quick-start guide completes the local foundation
  verification path (excluding the first download of database and cache container images) in under
  5 minutes and observes a clear report of whether alerts are reachable under the active
  configuration.
- **SC-002**: 100% of options, defaults, environment-variable fallbacks, precedence rules, and exit
  codes displayed by the command-line help appear identically in the public documentation and the
  interface contract, with zero unlisted or contradictory entries.
- **SC-003**: 100% of capabilities listed in the public "What It Detects" table have at least one
  executable acceptance scenario whose observed runtime behavior and status label match the
  published description and qualifiers.
- **SC-004**: 100% of configuration settings read by the application are documented with matching
  defaults, accepted ranges, and behaviors (zero undocumented settings and zero range mismatches).
- **SC-005**: 100% of pre-existing command-line invocations remain compatible unless an approved
  specification explicitly authorizes a breaking change and supplies a documented migration path.
- **SC-006**: 100% of formatted alerts across every supported delivery channel include the
  research-only, non-accusatory, non-financial-advice statement, and 0% of logs, health outputs,
  configuration checks, or error messages expose credentials or credential-bearing URLs.
- **SC-007**: A developer starting all documented local services including optional tooling encounters
  zero default port collisions.

## Assumptions

- The command line is a supported product client, not only an internal worker launcher
  (Patrick, 2026-12-13).
- "Labeled capabilities" refers to the README "What It Detects" table and the headline/summary
  claims; capabilities explicitly labeled `Deferred` (Backtesting & Calibration) remain deferred.
- Slice 004's owner decision D2 = R0 (`specs/004-truthful-detection-contract/spec.md:L349`) keeping
  `DETECTOR_ALERT_THRESHOLD=0.80` governs until Patrick explicitly decides otherwise during
  clarification of FR-046.
- Any choice of command-line parsing library (such as migrating from `argparse` to `absl-py`) is an
  implementation/plan decision and belongs in the plan and constitution compliance record, not in
  this specification.
- Slices 001 through 004 retain their own requirement IDs; feature 005 cross-references them without
  renumbering existing slices.
- No web UI, no trading execution, no financial advice, and no account creation are in scope.
