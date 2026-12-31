# Feature Specification: Command Line That Delivers the README's Labeled Capabilities

**Feature Branch**: `005-readme-promised-cli`

**Created**: 2026-12-13

**Updated**: 2026-12-14

**Status**: Clarified & Principle V CLI compatibility choices approved (owner answers recorded 2026-12-13, `PIT-DEC-004`, `PIT-DEC-005`, `PIT-DEC-006`; CLI compatibility decisions recorded 2026-12-14, `PIT-DEC-007`)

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
  enumerates only promises made by `README.md` itself, section by section, with no "as documented"
  shortcuts. Any observed runtime detail not stated in `README.md` is placed in a clearly labeled
  **"Observed behavior beyond the README"** note on the row (or as a proposed requirement in
  Part II), never presented as a README promise. Part II enumerates **new** requirements proposed by
  feature 005 (or carried from the constitution or slice 004 where `README.md` does not itself make
  the promise); `README.md` is never cited as the source for something it does not say.
- **Verification markers**: `*verified*` means the entire cited range (including relevant defaults,
  conditions, and alternative branches) was opened and read at `4380f24` and confirms the stated
  behavior or gap; `*located*` means a location was found without verifying the full behavior across
  branches; `*unchecked*` means no source line was opened. Exact per-marker counts are recorded in
  [checklists/requirements.md](checklists/requirements.md).

**2026-12-18 amendment (PIT-DEC-032, #330):** The deduplication window now requires a positive integer; zero is rejected at configuration load. Historical `ge=0` descriptions below describe the earlier baseline and are superseded by the [configuration contract](contracts/configuration-and-operations.md).

## Clarifications

### Session 2026-12-13 (`PIT-DEC-004`, `PIT-DEC-006`)

- Q: Should the default alert threshold remain `0.80` with the unreachable-default-path disclosure (slice 004 `FR-002` / `D2 = R0`), or be lowered so defaults alert? (`FR-046`) → A: Keep the default `DETECTOR_ALERT_THRESHOLD=0.80` and the unreachable-default-path disclosure (`PIT-DEC-006`). Slice 004 `FR-002` and owner decision `D2 = R0` stand unchanged; the newcomer story shows the default disclosure and a dry run with the threshold lowered to `0.40`.
- Q: Should the README headline `"Detect informed money before the market moves."` be backed by a new lead-time measurement or reworded to match verified capabilities? (`FR-001`) → A: Reword the README headline to exactly `"Monitor public Polymarket trades for size anomalies, niche-market context, and wallet observations."` (`PIT-DEC-006`). The headline and matching short descriptions (package metadata and command-line description) must state only verified capabilities.
- Q: Should the CLI stay one flat command or add sub-commands for configuration check, service verification, and live-safe smoke checks, and which command-line library should it use? (`FR-061`) → A: Keep one flat installed command, `polymarket-insider-tracker`, running the same entry point as `python -m polymarket_insider_tracker`, and move the command line from `argparse` to `absl-py` (owner decision, 2026-12-13, `PIT-DEC-004`, `PIT-DEC-006`). The five current flags keep their exact hyphenated spellings and meanings; `scripts/runtime_services.py`, `scripts/trades_smoke.py`, and `scripts/verify.py` stay repository scripts, with no sub-commands. How `absl-py` registers flags, renders help, or reports errors is not stated in this specification and is left to the plan, which must verify `absl-py`'s behavior against its documentation.
- Q: How should custom HTTP(S) `POLYMARKET_TRADES_URL` proxies be reconciled between the README (v2 envelope for any custom proxy) and code (v2 only on exact `/v2/trades` path)? (`FR-021`) → A: Change the code so every accepted custom HTTP(S) `POLYMARKET_TRADES_URL` uses the v2 envelope (`PIT-DEC-006`) while keeping the retired official v1 URL rejected at configuration load. A private proxy still serving the old v1 format fails closed with a terminal `incompatible-schema` error without advancing the checkpoint, and the migration note documents this change per Constitution Principle V.

### Session 2026-12-14 (Owner Principle V CLI Compatibility Decisions — `PIT-DEC-007`)

Under Constitution Principle V (`.specify/memory/constitution.md:L76-L78`), the owner recorded explicit decisions (`PIT-DEC-007`) on all five CLI compatibility and diagnostic items raised during planning (`FR-058`, `FR-061`):

- **#1 `argparse` prefix abbreviations (`--dry`, `--conf`, `--ver`, `--log`, `--hea`, `--hel`, `--he`, `--h`)**: **BREAK APPROVED.** Undocumented `argparse` long-flag prefix abbreviations are treated as unknown flags (no separate ambiguous-prefix error class) per `contracts/cli.md §2.3`: in standalone pre-`--` flag position, when no eager `--help`/`-h` or `--version` fires (`#2`), no Stage 2 step 1 known-flag parse error (Classes 4–8, earlier or later in the pre-`--` slice, e.g. `--he --log-level INVALID` or `--log-level INVALID --he`) takes precedence, and no standalone pre-`--` banned directive (`--flagfile`/`--undefok`, Classes 1–2) is present, they fail with exit `2` and the fixed value-free Class 3 unknown-flag diagnostic on `stderr` (a higher-precedence Stage 2 known-flag or banned-directive error reports its own exit-`2` diagnostic first); when an eager `--help`/`-h` or `--version` fires (for example `--he --help` or `--help --he`), they are deferred as unknown flags and the eager action prints help/version and exits `0`. **Migration path**: scripts and operators relying on abbreviated prefixes must switch to full canonical flag names (`--dry-run`, `--config-check`, `--version`, `--log-level`, `--health-port`, `--help`, or `-h`).
- **#2 `--help` / `--version` eager left-to-right ordering and interaction with invalid arguments**: **PRESERVED (keep today's behavior).** `--help`/`-h` and `--version` execute eagerly in left-to-right token order while unknown flags, neutralized standalone `--flagfile`/`--undefok` directives (zero files ever opened or read), and positional arguments are deferred (`--version --help` prints version, `--help --version` prints help, and `--help`/`-h`/`--version` paired with `--flagfile`/`--undefok` before or after print help/version and exit `0` without opening any file; earlier invalid known-flag values, `--log-level -- --help`, and `--` before `--help`/`--version` still fail with exit `2`). Because `#1` removes prefix abbreviations, former abbreviated prefixes (`--he`, `--h`, `--dry`, etc.) are ordinary unknown flags deferred by `absl.flags` when an eager `--help`/`-h` or `--version` fires (so `--he --help` and `--help --he` print help and exit `0`).
- **#3 Python helpers `create_parser()` / `apply_cli_overrides()` and parser defaults**: **BREAK APPROVED.** Remove `create_parser()` and replace `apply_cli_overrides(settings, args: argparse.Namespace)` with the typed `cli_flags` API (`parse_cli_flags`, `ParsedCliFlags` with tri-state `dry_run: bool | None = None`, `registered_flag_names`, and `apply_cli_overrides(settings, parsed: ParsedCliFlags)`). **Migration path**: callers invoking `polymarket_insider_tracker.__main__.main(argv)` require no changes; callers of `create_parser().parse_args(argv)` migrate to `parse_cli_flags(argv)` (handling tri-state `dry_run: bool | None`), callers inspecting `parser._actions` migrate to `registered_flag_names()`, and callers of `apply_cli_overrides(settings, namespace)` pass `ParsedCliFlags`.
- **#4 `create_parser()` concrete return type (`argparse.ArgumentParser`)**: **BREAK APPROVED and moot** because `#3` removes `create_parser()` completely. No `argparse` compatibility shim, no `CliParser` adapter, no second parser, and no `import argparse` in `__main__.py`.
- **#5 Out-of-range `--health-port` diagnostic message**: **PRESERVED (keep today's message).** When no CLI usage error or eager `--help`/`-h` or `--version` fires, keep `health_port: Port must be between 1 and 65535, got <N>` unchanged on `stderr` (exit `2`), which echoes the supplied integer `<N>` and is pinned by existing tests (`tests/stories/test_cli_lifecycle.py:243-251`, `tests/test_main.py:337-349`).

## Public documentation locations

[#456](https://github.com/pselamy/polymarket-insider-tracker/issues/456) keeps the goal, capability
labels, alert status and exact sample alert in the [README](../../README.md). The README links to
seven reference pages. The [documentation contract](contracts/configuration-and-operations.md#7-readme-and-reference-page-protections)
assigns the detailed requirements and their executable witnesses to those pages. References to
the README at `4380f24` below preserve the original audit evidence.

## User Scenarios & Testing *(mandatory)*

### User Story 1 - A newcomer installs the tool and verifies a real alert path (Priority: P1)

Someone who starred the repository follows the quick-start instructions, validates their
configuration, and runs a dry-run check to confirm that the tracker evaluates a suspicious trade,
discloses that the default alert path is unreachable under `DETECTOR_ALERT_THRESHOLD=0.80`, and
formats the expected alert text when run with a reachable threshold (`DETECTOR_ALERT_THRESHOLD=0.40`).

**Why this priority**: The README headline, summary, and "What It Detects" table are the public
contract newcomers evaluate first. Under the affirmed slice 004 default posture (`0.80` threshold vs
`0.450` pre-T027 ceiling), default configuration cannot raise an alert and must disclose that plainly
while a reachable threshold override (`0.40`) demonstrates end-to-end alert formatting and dry-run
safety.

**Independent Test**: From a clean checkout, follow the documented setup and service verification
steps, run configuration check under defaults (`DETECTOR_ALERT_THRESHOLD=0.80`) to observe the
unreachable-default-path disclosure, then feed a qualifying fixture trade through a dry run with
`DETECTOR_ALERT_THRESHOLD=0.40` and verify the recorded assessment and formatted output match the
sample alert.

**Acceptance Scenarios**:

1. **Given** a clean checkout and the default configuration (`DETECTOR_ALERT_THRESHOLD=0.80`),
   **When** the operator runs configuration validation, **Then** the output discloses that the
   default alert path is unreachable, reports the active threshold (`0.800`) and best-case
   attainable score (`0.450`), and explains why (`wallet_group_status = unqualified_pre_T027`).
2. **Given** a clean checkout with `DETECTOR_ALERT_THRESHOLD=0.40`, dry-run mode enabled, and
   default assessment persistence (`DETECTOR_PERSIST_ASSESSMENTS=true`), **When** a trade exceeds
   the size rule in a niche market, **Then** the tracker persists the risk assessment with dry-run
   disposition, performs zero external notification sends, writes zero deduplication state, and
   formats alert text matching the published sample.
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

A user installs the package, runs the documented flat command (`polymarket-insider-tracker`) with
help, and sees every option, default, environment-variable fallback, precedence rule, and exit code
without reading source code, while existing working invocations remain protected by compatibility
governance.

**Why this priority**: Patrick requires an unambiguous, fully specified CLI product contract (`PIT-DEC-004`, `PIT-DEC-005`) whose
help text, README, and interface specification stay synchronized.

**Independent Test**: Invoke `polymarket-insider-tracker --help` and compare every option, default,
environment fallback, precedence rule, and exit code against the README and interface contract;
verify pre-existing CLI invocations remain compatible unless an approved specification authorizes a
break and supplies a migration path.

**Acceptance Scenarios**:

1. **Given** a locked installation, **When** the user invokes `polymarket-insider-tracker` with any
   of the five documented hyphenated flags (`--version`, `--config-check`, `--log-level`,
   `--dry-run`, `--health-port`) or `--help`, **Then** it runs the exact same flat CLI entry point
   as `python -m polymarket_insider_tracker` with no sub-commands, while
   `scripts/runtime_services.py`, `scripts/trades_smoke.py`, and `scripts/verify.py` remain
   separate repository scripts.
2. **Given** the tool's help output, **When** compared against the [CLI reference](../../docs/configuration.md) and interface contract,
   **Then** all three list the exact same options, defaults, environment fallbacks, precedence rules,
   and exit codes.
3. **Given** a CLI invocation or programmatic helper call that worked before feature 005, **When**
   run after feature 005, **Then** it preserves compatible behavior — including eager left-to-right
   `--help`/`--version` ordering (`#2`) and the out-of-range `--health-port` diagnostic (`#5`) —
   except for the explicitly authorized breaks (`#1` treating abbreviated long-flag prefixes as unknown
   flags — exiting `2` whenever no eager `--help`/`-h` or `--version` fires — and `#3`/`#4` replacing
   `create_parser()` / `argparse.Namespace` helpers with the `cli_flags` API)
   whose migration paths are documented in `FR-058`, `contracts/cli.md`,
   [Migration notes](../../docs/migration-notes.md#cli-parser-migration), and
   `CHANGELOG.md`.

### Edge Cases

- The configured alert threshold exceeds the highest attainable score under active live sources
  (default `0.80` vs `0.450` ceiling pre-T027), which is disclosed without blocking lower-threshold
  overrides (such as `0.40`).
- A setting is supplied via both a CLI option and an environment variable (`--log-level` vs
  `LOG_LEVEL`, `--dry-run` vs `DRY_RUN`, `--health-port` vs `HEALTH_PORT`).
- An unknown flag, an abbreviated long-flag prefix (`--dry`, `--conf`, `--he`, etc., treated as an
  unknown flag per owner decision `#1` [`PIT-DEC-007`] — failing with exit `2` when no eager `--help`/`-h` or
  `--version` fires and deferred when eager help/version fires per `#2`), an unexpected positional
  argument, a flag missing its value,
  or a `--health-port` outside `1–65535` (preserving the integer-echoing configuration diagnostic
  per owner decision `#5` [`PIT-DEC-007`]) is supplied, or `--help`/`--version` is combined with other tokens
  (preserving eager left-to-right ordering per owner decision `#2` [`PIT-DEC-007`]).
- A deprecated setting (`POLYMARKET_WS_URL` or `POLYMARKET_API_KEY`) or legacy `DATABASE_URL` driver
  (`postgresql://`, `postgresql+asyncpg://`) or asyncpg-only query option is supplied.
- The retired official v1 trades URL (`https://data-api.polymarket.com/trades`) is rejected at
  configuration load; a custom HTTP(S) proxy URL on any accepted path uses the v2
  `{data, pagination}` envelope, and a private proxy serving the retired v1 JSON-array schema fails
  closed with terminal `incompatible-schema` without advancing the Redis boundary.
- A quiet market produces empty or unchanged trade responses while acquisition continues succeeding.
- Trade volume exceeds one cycle's reachable depth, causing `possible-data-loss` behind a frozen
  boundary until continuity is proven or the recovery horizon expires.
- Two concurrent alert dispatches target the same `(channel, wallet, market)` identity, or a channel
  send exceeds its 45-second logical deadline and resists cancellation.
- Output is piped or redirected without an attached TTY.
- An explicit Adminer override to port `8080` collides with the health default (`8080`) under
  `docker compose --profile tools`; change `HEALTH_PORT` when retaining that override.

## Requirements *(mandatory)*

### Functional Requirements

#### Part I — README Promises (`README.md` at `4380f24`, section by section)

##### 1. Headline and Product Summary (`README:L3, L9`)

- **FR-001 amendment** *(proposed in `PIT-DEC-033`)*: `README:L3` states the goal
  `**Goal: detect informed money before the market moves.**`, followed by a line on what works today.
  This replaces the `README:L3` wording in FR-001 below; the rest of FR-001 is unchanged.
- **FR-001** *(Truthful headline and short descriptions)*: `README:L3` MUST state the exact
  headline **"Monitor public Polymarket trades for size anomalies, niche-market context, and wallet
  observations."**, and the matching short descriptions in package metadata (`pyproject.toml`
  `project.description`) and command-line help output MUST state only verified runtime capabilities
  without claiming predictive lead time, price-movement anticipation, or proven insider trading.
  - **Acceptance criteria**:
    1. `README.md` line 3 contains the exact headline `**Monitor public Polymarket trades for size
       anomalies, niche-market context, and wallet observations.**`.
    2. `pyproject.toml` `project.description` and the CLI `--help` description describe only
       verified monitoring capabilities (no `"before the market moves"`, `"informed money"`, or
       `"detect insider activity/trading"` claims).
    3. Automated documentation/capability consistency tests verify the headline and short
       descriptions match verified capabilities.
  Source: `README:L3`; owner clarification (2026-12-13, `PIT-DEC-006`); Constitution Principles I and II
  (`.specify/memory/constitution.md:L44-L58`). INV: FR-32. State: OPEN (clarified; at `4380f24`,
  `README.md:3` states `"Detect informed money before the market moves."`, `pyproject.toml:4` states
  `"Detect insider activity on Polymarket"`, and
  `src/polymarket_insider_tracker/__main__.py:61` states
  `"Detect insider trading activity on Polymarket prediction markets."`; no lead-time detector or
  measurement exists in `src/polymarket_insider_tracker/pipeline.py:520-562` or
  `src/polymarket_insider_tracker/detector/scorer.py:290-370`, and T027 Part B run 1 failed recall
  in `specs/004-truthful-detection-contract/evidence/t027-partb-run1.md:3-5,60-61`), *verified*.

##### 2. Supported Runtime and Verification Profiles (`README:L13-L25`, `L240-L286`)

- **FR-002** *(Verification profile runner)*: The repository MUST provide
  `scripts/verify.py --profile <static|compatibility|services|all>` where:
  - `static` checks the lock, Black formatting across the repository, Ruff lint/import rules, strict
    mypy, strict Pyright on the complete production package (configured for Python 3.11 with no
    exclusions or baseline and `typings/` stubs for `py-clob-client`), Vulture dead-code detection
    over `src`, `tests`, `scripts`, `alembic`, and `conftest.py` at default confidence with no
    baseline, allowlist, ignore list, decorator exemption, or path exclusion, and Complexipy
    cognitive complexity (`<= 5` for functions and module-level control flow) over those five paths
    via `scripts/complexipy_gate.py` from a fresh temporary working directory with inline
    suppression, report-only mode, automatic snapshots, snapshot creation, and cwd-config exclusions
    disabled (using non-matching `--exclude=.`);
  - `compatibility` checks locked imports and the deterministic test suite;
  - `services` performs real local probes, the shared Redis behavioral contract
    (`tests/integration/test_redis_contract.py`), and the disposable migration cycle;
  - `all` runs the complete local gate across `static`, `compatibility`, and `services`, keeping
    individual commands visible in verifier output and `--help`.
  Source: `README:L24-L25, L75-L77, L242-L286`. INV: NFR-18. State: delivered;
  `scripts/verify.py:71-84,233-261,347-383`, `scripts/_verify_policy.py:10-165,222-237`, and
  `pyproject.toml:121-147`, *verified*.
  *Observed behavior beyond the README*: `scripts/_verify_policy.py` also includes `quality` in
  Vulture (`:50-56`) and Complexipy (`:70-76`), adds native Ruff cyclomatic complexity (`C901,E902`,
  `<= 10`) to `static` (`:87-109,158`), adds `lock` and the hermetic story gate to `compatibility`
  (`:123,160`), adds `services-stories` to `services` (`:140-145,161`), and deduplicates the union
  in `all` (`scripts/verify.py:71-84`); `pyproject.toml:123-130` expands Pyright's `include` beyond
  `src/polymarket_insider_tracker` to cover `scripts`, `quality`, `alembic`, `conftest.py`, and
  `tests`.

##### 3. Foundation Quick Start, Infrastructure, and Safe Migration Verification (`README:L29-L88`, `L288-L296`)

- **FR-003** *(Single canonical Psycopg 3 database URL)*: New configurations MUST use a single
  `postgresql+psycopg://` `DATABASE_URL` shared by both the application runtime and Alembic
  migrations, copied from `.env.example` into `.env`.
  Source: `README:L47-L58`. INV: FR-27. State: delivered;
  `src/polymarket_insider_tracker/config.py:150,184-187`,
  `src/polymarket_insider_tracker/storage/database_url.py:12-14,77-98`, `alembic/env.py:26-30`, and
  `.env.example:9`, *verified*.

- **FR-004** *(Local Docker infrastructure services)*: `docker compose up -d --wait postgres redis`
  MUST start PostgreSQL 15 on port `5432` and Redis 7 on port `6379`; optional `--profile tools`
  provides Adminer (`8081`, changed from `8080` for NFR-014) and RedisInsight (`5540`).
  Source: `README:L60-L65, L288-L296`. INV: NFR-20 (port collision tracked separately in NFR-014).
  State: delivered; `docker-compose.yml:1-63`, *verified*.
  *Observed behavior beyond the README*: `docker-compose.yml:13-18,29-34` defines `pg_isready` and
  `redis-cli ping` health checks supporting `--wait`, and `docker-compose.yml:6,25,42,54` allows
  port overrides via `POSTGRES_PORT`, `REDIS_PORT`, `ADMINER_PORT`, and `REDIS_INSIGHT_PORT`.

- **FR-005** *(Safe service probe and disposable migration verification)*:
  `scripts/runtime_services.py --phase all` (and `--phase probe` in troubleshooting) MUST probe
  PostgreSQL and Redis, then run upgrade → downgrade → upgrade against a generated disposable
  loopback database; it MUST always attempt to remove that disposable database and MUST NEVER
  downgrade or drop the normal application database named in `.env`.
  Source: `README:L67-L75, L323`. INV: FR-30. State: delivered;
  `scripts/runtime_services.py:189-215,222-241,269-304,307-329,337-341`, *verified*.
  *Observed behavior beyond the README*: `scripts/runtime_services.py` also accepts
  `--phase migrations` (`:307-329,337-341`), probes PostgreSQL via `SELECT 1` over an async Psycopg
  engine (`:200-207`) and Redis via `PING` (`:208-209`), executes Alembic `upgrade head` →
  `downgrade -1` → `upgrade head` followed by an async query (`:222-241`), and runs disposable
  database cleanup inside a `finally` block (`:291-293`).

- **FR-006** *(Shared Redis behavioral contract against real loopback Redis)*: The `services`
  verification profile MUST additionally run the shared Redis behavioral contract
  (`tests/integration/test_redis_contract.py`) against the loopback Redis inside a disposable key
  namespace, proving the in-memory `fakeredis` used by unit tests matches the real service.
  Source: `README:L75-L77, L252`. INV: NFR-17. State: delivered;
  `scripts/_verify_policy.py:129-134,161` and `tests/integration/test_redis_contract.py:65-66,79-128`,
  *verified*.
  *Observed behavior beyond the README*: `scripts/_verify_policy.py:133` activates the real-Redis
  contract with `RUN_SERVICE_TESTS=1`, and `tests/integration/test_redis_contract.py:79-85` fails
  closed if loopback Redis is unreachable or non-loopback rather than skipping.

- **FR-007** *(Application database migration and pipeline start)*: `alembic upgrade head` MUST
  migrate the configured application database, and `python -m polymarket_insider_tracker` MUST start
  the tracker (contacting configured external services, outside the deterministic foundation
  verification path).
  Source: `README:L79-L88`. INV: FR-24. State: delivered;
  `alembic/env.py:55-77`, `src/polymarket_insider_tracker/__main__.py:706-756,772-801`, *verified*.
  *Observed behavior beyond the README*: `src/polymarket_insider_tracker/__main__.py:778-801`
  validates configuration before startup, prints the banner and a redacted configuration summary,
  and runs the monitoring pipeline until stopped or a terminal worker failure occurs.

##### 4. CLI Options (`README:L90-L99`)

- **FR-008** *(Documented CLI options)*: `python -m polymarket_insider_tracker` MUST provide:
  - `--help`: display usage and options and exit;
  - `--version`: show version;
  - `--config-check`: validate offline configuration syntax and exit;
  - `--log-level <level>` (example `DEBUG`): override log level;
  - `--dry-run`: run pipeline without sending alerts or writing dedup keys;
  - `--health-port <port>` (example `8080`): override health check HTTP port.
  Source: `README:L83, L90-L99`. INV: FR-24, FR-25. State: delivered;
  `src/polymarket_insider_tracker/__main__.py:53-104,265-296,299-331,759-795`,
  `src/polymarket_insider_tracker/config_summary.py:11-47`, and
  `src/polymarket_insider_tracker/alerter/dispatcher.py:206-216,602-603`, *verified*.
  *Observed behavior beyond the README*: `--log-level` restricts choices to
  `DEBUG|INFO|WARNING|ERROR|CRITICAL` (`src/polymarket_insider_tracker/__main__.py:84-89`); `--health-port` is validated to
  `1–65535` (`src/polymarket_insider_tracker/__main__.py:97-102,265-286`); `--config-check` prints a redacted configuration
  summary and Discord/Telegram availability (`src/polymarket_insider_tracker/__main__.py:299-331`, `src/polymarket_insider_tracker/config_summary.py:11-47`) and
  exits without starting the pipeline or contacting external services.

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
  `src/polymarket_insider_tracker/ingestor/health.py:707-709,727`, *verified*.

- **FR-011** *(Readiness endpoint `/ready`)*: `GET /ready` MUST return:
  - HTTP `200` with `{"ready": true}` when PostgreSQL, Redis, and trade acquisition can make
    progress;
  - HTTP `503` when a required dependency is unavailable, ingestion has terminally failed, or the
    trade source has no recent successful acquisition (a source that never connected — or whose last
    completed fetch is older than the staleness threshold — is `down`, not ready);
  - HTTP `200` with `"degraded"` in the components summary (and its error surfaced in `/health`)
    when ingestion is in a recoverable `degraded` or `possible-data-loss` state with fresh
    successful acquisitions.
  Source: `README:L106`. INV: FR-28, NFR-02. State: delivered;
  `src/polymarket_insider_tracker/ingestor/health.py:580-599,606-637,726`,
  `src/polymarket_insider_tracker/ingestor/readiness.py:17-52`, and
  `src/polymarket_insider_tracker/pipeline.py:245-303`, *verified*.
  *Observed behavior beyond the README*: When component checkers are registered, `src/polymarket_insider_tracker/ingestor/health.py:611-620`
  includes `"components"` in both `200` and `503` JSON bodies and `"reason"` in `503` bodies.

- **FR-012** *(Detailed health endpoint `/health`)*: `GET /health` MUST return a detailed JSON
  report with component statuses (`up`, `down`, `degraded`), probe latencies, successful-acquisition
  timestamps, quiet-period indicators, a top-level `last_error` carrying the most recent worker or
  per-trade processing error (`null` when none), and `alert_path`.
  Source: `README:L107, L193`. INV: FR-28, FR-15. State: delivered;
  `src/polymarket_insider_tracker/ingestor/health.py:87-93,674-705,724` and
  `src/polymarket_insider_tracker/ingestor/alert_path_health.py:54-62`, *verified*.
  *Observed behavior beyond the README*: `src/polymarket_insider_tracker/ingestor/health.py:674-705` emits fields `status`, `uptime_seconds`,
  `last_acquisition_time`, `last_trade_time`, `acquisition_freshness_seconds`,
  `trade_freshness_seconds`, `components` (with `status`, `latency_ms`, redacted `last_error`),
  `streams`, `last_error`, and `timestamp` (plus `alert_path` from `src/polymarket_insider_tracker/ingestor/alert_path_health.py:54-62`),
  and returns HTTP `503` when overall status is `unhealthy` (`200` otherwise).

- **FR-013** *(Prometheus metrics endpoint `/metrics`)*: `GET /metrics` MUST export Prometheus
  metrics (`polymarket_events_total`, `polymarket_events_per_second`, `polymarket_stream_status`,
  `polymarket_last_event_timestamp`, `polymarket_health_status`) and MUST compute
  `polymarket_health_status` from the same combined snapshot as `/health` so the two can never
  disagree about the same state.
  Source: `README:L108`. INV: FR-28, NFR-11, NFR-12. State: delivered; metrics declared at
  `src/polymarket_insider_tracker/ingestor/health.py:115-149`, updated at
  `src/polymarket_insider_tracker/ingestor/health.py:290,307,333-338,389,396,399,444,448-454,564-577`,
  and exported via `generate_latest()` on `GET /metrics` at
  `src/polymarket_insider_tracker/ingestor/health.py:711-719,725`, *verified*.
  *Observed behavior beyond the README*: `/metrics` also exports `polymarket_event_latency_seconds`
  (`src/polymarket_insider_tracker/ingestor/health.py:139-144,337-338`) and the `polymarket_ingest_*` metric family (FR-038).

##### 6. Safe Alert Delivery and Deduplication (`README:L110-L114`)

- **FR-014** *(Dry-run delivery and dedup safety)*: `README:L97, L112, L140` states that `--dry-run`
  (and `DRY_RUN=true`) processes all trades and persists risk assessments with
  `delivery_disposition="dry_run"` while making zero external notification calls and writing zero
  deduplication keys to Redis. In the runtime, persistence in dry run is conditional on
  `DETECTOR_PERSIST_ASSESSMENTS` (default `true`; see `FR-031`): when `true`, qualifying
  assessments are persisted with `delivery_disposition="dry_run"`; when `false`, no assessment is
  persisted, while zero external notification calls and zero Redis deduplication/claim writes still
  hold.
  Source: `README:L97, L112, L140`. INV: FR-21. State: delivered when
  `DETECTOR_PERSIST_ASSESSMENTS=true` (default), OPEN documentation nuance (README omits the
  `DETECTOR_PERSIST_ASSESSMENTS` condition on dry-run persistence);
  `src/polymarket_insider_tracker/alerter/dispatcher.py:206-216,602-603`,
  `src/polymarket_insider_tracker/pipeline.py:711-721,739-762`, and
  `src/polymarket_insider_tracker/config.py:406-410`, *verified*.

- **FR-015** *(Channel-scoped delivery deduplication)*: Delivery history MUST be tracked per channel
  (`alert:dedup:<channel>:<wallet>:<market>`). If delivery fails for one channel, it MUST remain
  eligible for retry while successful channels are deduplicated.
  Source: `README:L113`. INV: FR-19. State: delivered;
  `src/polymarket_insider_tracker/alerter/history.py:94-96`,
  `src/polymarket_insider_tracker/alerter/_channel_delivery.py:38-71`, and
  `src/polymarket_insider_tracker/alerter/dispatcher.py:307-328,509-522`, *verified*.
  *Observed behavior beyond the README*: `src/polymarket_insider_tracker/alerter/history.py:96` lowercases `wallet` in the key, and
  `src/polymarket_insider_tracker/alerter/_channel_delivery.py:69-71` / `src/polymarket_insider_tracker/pipeline_components.py:217` expires keys using
  `DETECTOR_DEDUP_WINDOW_SECONDS`.

- **FR-016** *(Atomic in-flight claim, 45 s logical deadline, and 60 s ambiguity suppression
  window)*: On channel delivery timeout, a 60-second window
  (`alert:ambiguous:<channel>:<wallet>:<market>`) MUST suppress immediate duplicate alerts while
  downstream delivery is indeterminate. The same key MUST be acquired atomically before every send
  attempt (and released on a confirmed outcome) so two concurrent dispatches of one wallet/market
  identity cannot both deliver. A send exceeding its 45-second logical deadline MUST be classified
  ambiguous regardless of any late result, and if it resists cancellation the claim MUST be renewed
  until the send truly terminates.
  Source: `README:L114`. INV: FR-19, NFR-05. State: delivered;
  `src/polymarket_insider_tracker/alerter/history.py:81,99-101`,
  `src/polymarket_insider_tracker/alerter/_channel_delivery.py:74-185`, and
  `src/polymarket_insider_tracker/alerter/dispatcher.py:36-37,105-106,139-140,250-305,346-480,493-507`,
  *verified*.
  *Observed behavior beyond the README*: `src/polymarket_insider_tracker/alerter/_channel_delivery.py:86-91` acquires the claim via
  `SET NX EX` with a unique UUID ownership token, `src/polymarket_insider_tracker/alerter/dispatcher.py:481-507` re-checks the dedup key
  under the claim, and `src/polymarket_insider_tracker/alerter/_channel_delivery.py:94-178` releases/extends claims with `WATCH`/`MULTI`
  compare-and-delete and compare-and-expire.

##### 7. Environment Variables Table (`README:L118-L144`, `L54-L58`, `L320-L326`)

Every variable in the README Environment Variables table is enumerated below with its requiredness,
default, accepted range, and behavior:

- **FR-017** *(`DATABASE_URL`)*: Required, no default. PostgreSQL connection string; new
  configurations MUST use `postgresql+psycopg://`, bare `postgresql://` and legacy
  `postgresql+asyncpg://` values MUST be temporarily normalized with a deprecation warning, and
  driver-specific asyncpg query options MUST be rejected before connection.
  Source: `README:L54-L58, L122, L320-L326`. INV: FR-27. State: delivered;
  `src/polymarket_insider_tracker/config.py:150,184-187` and
  `src/polymarket_insider_tracker/storage/database_url.py:12-22,33-98`, *verified*.
  *Observed behavior beyond the README*: `src/polymarket_insider_tracker/storage/database_url.py:33-74` also validates host, database
  name, port (`1–65535`), and scannable URI characters, and `src/polymarket_insider_tracker/storage/database_url.py:15-22,82-89` rejects
  the four `ASYNCPG_ONLY_QUERY_KEYS` (`prepared_statement_cache_size`,
  `prepared_statement_name_func`, `server_settings`, `ssl`) specifically when
  `original_driver == "postgresql+asyncpg"`.

- **FR-018** *(`REDIS_URL`)*: Optional, default `redis://localhost:6379`. Redis connection string.
  Source: `README:L123`. INV: RP-51. State: delivered;
  `src/polymarket_insider_tracker/config.py:111-120,151,206-210`, *verified*.
  *Observed behavior beyond the README*: `src/polymarket_insider_tracker/config.py:111-120` enforces the `redis://` prefix, a valid
  hostname, a valid port, and scannable URI characters.

- **FR-019** *(`POLYGON_RPC_URL` and `POLYGON_FALLBACK_RPC_URL`)*: `POLYGON_RPC_URL` is optional
  with public working default `https://polygon-rpc.com`; `POLYGON_FALLBACK_RPC_URL` is optional with
  no default (`None`) for a fallback RPC endpoint.
  Source: `README:L124-L125`. INV: RP-52. State: delivered;
  `src/polymarket_insider_tracker/config.py:100-108,123-125,152,224-233`,
  `src/polymarket_insider_tracker/pipeline_components.py:174-178`, and
  `src/polymarket_insider_tracker/profiler/chain.py:198-207,250-295`, *verified*.
  *Observed behavior beyond the README*: `src/polymarket_insider_tracker/config.py:100-108,123-125` validates both URLs as
  `http://` or `https://` with valid hostname, valid port, no nested schemes, and scannable URI
  characters; when primary RPC retries fail, `PolygonClient` fails over to
  `POLYGON_FALLBACK_RPC_URL` if configured and periodically retries the primary endpoint
  (`src/polymarket_insider_tracker/profiler/chain.py:198-207,250-295`). (Note: `.env.example:22` pre-populates
  `POLYGON_FALLBACK_RPC_URL=https://polygon-bor.publicnode.com`.)

- **FR-020** *(`POLYMARKET_TRADES_URL` default and v1 retirement rejection)*: Optional, default
  `https://data-api.polymarket.com/v2/trades` (documented anonymous public trades query, official
  Data API v2). The retired official v1 URL (`2026-10-24`) MUST be rejected at validation with a
  migration message.
  Source: `README:L126`. INV: FR-05. State: delivered;
  `src/polymarket_insider_tracker/config.py:100-108,123-125,287-291` and
  `src/polymarket_insider_tracker/endpoints.py:15-18,23-68`, *verified*.
  *Observed behavior beyond the README*: `src/polymarket_insider_tracker/config.py:100-108,123-125` validates HTTP(S) URL syntax;
  `src/polymarket_insider_tracker/endpoints.py:23-68` matches the official v1 route across trailing slashes, query strings, plain
  `http`, and userinfo, and emits a value-free migration message naming
  `https://data-api.polymarket.com/v2/trades`.

- **FR-021** *(`POLYMARKET_TRADES_URL` custom HTTP(S) proxy v2-envelope contract)*: Every accepted
  HTTP(S) `POLYMARKET_TRADES_URL` — including custom proxy URLs on any path (such as `/trades` or a
  prefixed path) — MUST use the documented Data API v2 `{data, pagination}` envelope in both
  production trade acquisition and the live smoke check. The retired official v1 URL
  (`https://data-api.polymarket.com/trades`) MUST continue to be rejected at configuration load with
  its value-free migration message (`FR-020`). Any custom proxy that still serves the retired v1
  JSON-array body MUST fail closed on the first acquisition cycle with a terminal
  `incompatible-schema` error without advancing the durable Redis boundary.
  - **Acceptance criteria**:
    1. Configuring a custom HTTP(S) `POLYMARKET_TRADES_URL` on a non-`/v2/trades` path (e.g.,
       `https://proxy.example.com/polymarket/v2/trades` or `http://localhost:8080/trades`) passes
       configuration validation and constructs the v2 envelope client in both production acquisition
       and live smoke execution.
    2. Configuring the retired official v1 URL (`https://data-api.polymarket.com/trades`, across
       trailing slashes, query strings, `http`, or userinfo) still fails at configuration load with
       the value-free migration message naming `https://data-api.polymarket.com/v2/trades`.
    3. A custom proxy returning a v1 JSON-array body (or any non-`{data, pagination}` body) fails
       closed with terminal `incompatible-schema`, transitions ingestion to `failed`, and leaves
       the durable Redis boundary unadvanced.
    4. **Migration note (Constitution Principle V)**: Operators who previously pointed
       `POLYMARKET_TRADES_URL` at a private proxy serving the retired v1 JSON-array schema on a
       path other than `/v2/trades` will experience a clean fail-closed terminal
       `incompatible-schema` error on the first poll cycle instead of legacy v1 fallback; they must
       upgrade the proxy to serve the documented v2 `{data, pagination}` envelope (or remain on the
       prior revision until the proxy is upgraded). Release/migration documentation MUST state this
       explicitly.
  Source: `README:L126`; `.env.example:L29`; owner clarification (2026-12-13, `PIT-DEC-006`); Constitution
  Principle V (`.specify/memory/constitution.md:L76-L78`). INV: FR-07. State: OPEN (clarified; at
  `4380f24`, `src/polymarket_insider_tracker/endpoints.py:15-18,60-68` rejects the official v1
  route and `tests/test_trades_v2_config.py:99-118` accepts custom HTTP(S) paths, while
  `src/polymarket_insider_tracker/ingestor/acquisition.py:76,85-87,349-378` and
  `src/polymarket_insider_tracker/ingestor/v2_smoke.py:94-135` still gate v2 selection on
  `uses_v2_envelope` (`path.rstrip("/") == "/v2/trades"`) and route other custom paths to legacy v1
  `TradesSourceClient`; v2 envelope errors already map to terminal `incompatible-schema` during
  primary acquisition (`src/polymarket_insider_tracker/ingestor/acquisition.py:227-239,278-285`),
  and in `TradePoller`
  (`src/polymarket_insider_tracker/ingestor/trade_poller.py:398-399,427-435,448-458,460-471,519-531,662-668,701-707,734-739,850-854`),
  `_acquire_and_process` runs `_fetch_primary` (`452`) before `_process` (`456`), where all three
  `self.boundary.advance` calls occur (`662-668`, `701-707`, `734-739`), so `TradesTerminalError`
  aborts before any boundary write, is caught at `434-435` into `_fail` (`850-854`) which sets
  `IngestionState.FAILED` without touching `self.boundary`, and lines `429-430` and `398-399`
  prevent further cycles from running), *verified*.

- **FR-022** *(`POLYMARKET_TRADES_COVERAGE`)*: Optional, default `all`. Accepts `all` (all public
  participant observations, `takerOnly=false` in README wording) or `taker-only` (the provider's
  taker-only subset).
  Source: `README:L127, L153-L155`. INV: FR-02. State: delivered (note: README:L154 cites the v1
  query parameter spelling `takerOnly=false`);
  `src/polymarket_insider_tracker/config.py:236-240,292-296`,
  `src/polymarket_insider_tracker/ingestor/acquisition.py:207`, and
  `src/polymarket_insider_tracker/ingestor/v2_page.py:96-107`, *verified*.
  *Observed behavior beyond the README*: On the default `/v2/trades` route, `V2PageRequest.params()`
  sends the v2 query parameter name `taker_only=false` / `taker_only=true` (`src/polymarket_insider_tracker/ingestor/v2_page.py:98-99`).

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
  `src/polymarket_insider_tracker/ingestor/trade_poller.py:274,538,657,722`, *verified*.

- **FR-025** *(`POLYMARKET_WS_URL` deprecation)*: Optional, no default, **deprecated**. Accepted
  only with `ws://` or `wss://` scheme, produces an actionable warning at load and in
  `--config-check`, and is never used or reinterpreted as an HTTP source.
  Source: `README:L130, L172-L173, L314-L315`. INV: FR-26. State: delivered;
  `src/polymarket_insider_tracker/config.py:128-133,255-273,311-315,320-323` and
  `src/polymarket_insider_tracker/config_summary.py:35-37`, *verified*.
  *Observed behavior beyond the README*: `src/polymarket_insider_tracker/config.py:128-133,255-268,320-323` also rejects fragments
  and nested schemes and omits the raw URL value from both the warning and `--config-check` summary
  (`(deprecated, set)`).

- **FR-026** *(`POLYMARKET_API_KEY` deprecation and anonymous operation)*: Optional, no default,
  **deprecated**. Accepted with a warning and ignored: every CLOB and trades request is public and
  anonymous, no API key is needed for basic operation, and no credential is ever sent to the trades
  endpoint.
  Source: `README:L131, L143-L144`. INV: FR-26, NFR-07. State: delivered;
  `src/polymarket_insider_tracker/deprecated_api_key.py:15-31`,
  `src/polymarket_insider_tracker/config.py:316-318`,
  `src/polymarket_insider_tracker/config_summary.py:38-39`,
  `src/polymarket_insider_tracker/ingestor/_http_attempt.py:164-166,191,227-233`, and
  `src/polymarket_insider_tracker/ingestor/clob_client.py:175-194`, *verified*.
  *Observed behavior beyond the README*: `src/polymarket_insider_tracker/deprecated_api_key.py:24-28` warns only when non-empty
  without printing the value; `src/polymarket_insider_tracker/config_summary.py:38-39` prints the deprecation warning in
  `--config-check` and startup summaries; `src/polymarket_insider_tracker/ingestor/_http_attempt.py:164-166,191` rejects userinfo on the
  trades URL and sends `auth=None, follow_redirects=False`.

- **FR-026a** *(`POLYMARKET_API_KEY` planned later removal)*: `README:L131` states that
  `POLYMARKET_API_KEY` **"Will be dropped in a later release."** The setting MUST remain deprecated
  during the deprecation window and be removed only in a future release via an approved
  specification and documented migration path (Constitution Principle V).
  Source: `README:L131`. State: deferred to a later release (deprecation window active; removal
  notice emitted by `src/polymarket_insider_tracker/deprecated_api_key.py:15-31` and field retained
  at `src/polymarket_insider_tracker/config.py:316-318`), *verified*.

- **FR-027** *(`DISCORD_WEBHOOK_URL`, `TELEGRAM_BOT_TOKEN`, and `TELEGRAM_CHAT_ID`)*: Optional, no
  defaults. `DISCORD_WEBHOOK_URL` enables Discord webhook alerts; `TELEGRAM_BOT_TOKEN` enables
  Telegram bot alerts and requires `TELEGRAM_CHAT_ID` as well.
  Source: `README:L132-L134, L233`. INV: FR-18. State: delivered (delivery mechanism; default
  reachability tracked in FR-046);
  `src/polymarket_insider_tracker/config.py:136-145,337-379`,
  `src/polymarket_insider_tracker/pipeline_components.py:107-137`,
  `src/polymarket_insider_tracker/alerter/channels/discord.py:80-157`, and
  `src/polymarket_insider_tracker/alerter/channels/telegram.py:103-191`, *verified*.
  *Observed behavior beyond the README*: `src/polymarket_insider_tracker/config.py:136-145,337-379` requires non-blank values (and
  scannable URI text on `DISCORD_WEBHOOK_URL`), keeping Telegram disabled if only one of
  `TELEGRAM_BOT_TOKEN` or `TELEGRAM_CHAT_ID` is set; `src/polymarket_insider_tracker/alerter/channels/discord.py:144-146` posts Discord embeds and
  `src/polymarket_insider_tracker/alerter/channels/telegram.py:175-180` posts Telegram `MarkdownV2` messages.

- **FR-028** *(`DETECTOR_ALERT_THRESHOLD`)*: Optional, default `0.80`, range `[0.0, 1.0]`. Sets the
  minimum weighted risk score required to trigger an alert using an inclusive `>=` comparison at the
  `0.001` score quantum.
  Source: `README:L135, L193`. INV: FR-14. State: delivered;
  `src/polymarket_insider_tracker/config.py:393-399` and
  `src/polymarket_insider_tracker/detector/scorer.py:38,63,66-68,310-312`, *verified*.

- **FR-029** *(`DETECTOR_FRESH_TRANSACTION_BOUNDARY`)*: Optional, default `5`, exclusive Polygon
  transaction-count boundary `B` (`> 0`) for proxy-wallet low-activity classification (`nonce < B`).
  Source: `README:L136, L189`. INV: FR-12. State: delivered;
  `src/polymarket_insider_tracker/config.py:157-160,169,411-417` and
  `src/polymarket_insider_tracker/detector/fresh_wallet.py:31,289-290`, *verified*.
  *Observed behavior beyond the README*: `src/polymarket_insider_tracker/config.py:157-160,169,411-417` enforces a non-boolean
  integer in `[1, 2**53 - 1]`.

- **FR-030** *(`DETECTOR_SIZE_VOLUME_THRESHOLD`)*: Optional, default `0.02`, strict `>` comparison
  for trade-notional / 24-hour-volume ratio. The accepted range in [the environment table](../../docs/configuration.md#environment-variables)
  and `.env.example` MUST match the validated runtime range.
  Source: `README:L137`. INV: FR-10. State: OPEN; `config.py` intentionally allows any finite
  non-boolean float `> 0.0` (including ratios above `1.0`, pinned by `tests/test_config.py:690-696`),
  while `README:L137` and `.env.example:51` state `(0.0, 1.0]`
  (`src/polymarket_insider_tracker/config.py:418-424`,
  `src/polymarket_insider_tracker/detector/size_anomaly.py:241,334`, `.env.example:51`), *verified*.

- **FR-031** *(`DETECTOR_PERSIST_ASSESSMENTS`)*: Optional, default `true`. Persist signal-bearing
  and detector-failure risk assessment rows to PostgreSQL.
  Source: `README:L138`. INV: FR-17, NFR-06. State: delivered;
  `src/polymarket_insider_tracker/config.py:406-410` and
  `src/polymarket_insider_tracker/pipeline.py:592-606,731-732,750-762,800-822`, *verified*.
  *Observed behavior beyond the README*: `src/polymarket_insider_tracker/pipeline.py:750-762,800-822` counts persistence failures
  and surfaces them in `/health` `last_error` without blocking an otherwise authorized alert attempt
  (governed by Constitution Principle IV; tracked in `NFR-016`).

- **FR-032** *(`LOG_LEVEL`, `DRY_RUN`, and `HEALTH_PORT`)*:
  - `LOG_LEVEL`: optional, default `INFO`, logging level; overridden by `--log-level`;
  - `DRY_RUN`: optional, default `false`, skip sending alerts; overridden by `--dry-run`;
  - `HEALTH_PORT`: optional, default `8080`, health check HTTP port; overridden by `--health-port`.
  Source: `README:L96-L98, L103, L139-L141`. INV: FR-24. State: delivered;
  `src/polymarket_insider_tracker/config.py:460-476` and
  `src/polymarket_insider_tracker/__main__.py:291-292,759-770`, *verified*.
  *Observed behavior beyond the README*: `src/polymarket_insider_tracker/config.py:460-471` restricts `LOG_LEVEL` to
  `DEBUG|INFO|WARNING|ERROR|CRITICAL` and `HEALTH_PORT` to `1–65535`.

##### 8. Trade Ingestion Guarantees, Status, Metrics, and Live Smoke (`README:L146-L179`, `L301-L315`)

- **FR-033** *(Polling cadence, page acquisition, recovery fetch, and default request-rate budget)*:
  The tracker acquires public trades by near-real-time polling with a strictly increasing `end`
  cutoff per cycle so shared provider caches do not serve stale pages. [Trade ingestion](../../docs/trade-ingestion.md)
  describes
  page size, recovery requests, reachable page depth, and the default 5-second request-rate budget.
  Those details MUST match what runs on the default `/v2/trades` endpoint.
  Source: `README:L148-L151, L159-L160, L164-L166`. INV: FR-06, NFR-01. State: OPEN; `README`
  describes v1 mechanics (one 10,000-row page, single recovery page at `offset=10000`, two
  10,000-row pages reachable depth, and "about 1% of 200 requests per 10 seconds"), whereas the
  default `/v2/trades` path runs a bounded cursor walk of up to `20` pages of `1,000` rows (`20,000`
  rows total, no `offset=10000` recovery; `fetch_recovery` is a no-op) governed by a
  `30`-attempt-starts-per-`10`-seconds rolling budget
  (`src/polymarket_insider_tracker/ingestor/acquisition.py:215,227-277`,
  `src/polymarket_insider_tracker/ingestor/v2_cursor_walk.py:49-50,136-160,200-220`,
  `src/polymarket_insider_tracker/ingestor/v2_page.py:25,96-107`,
  `src/polymarket_insider_tracker/ingestor/_attempt_budget.py:23-24,81-98,136-146`; v1 client at
  `src/polymarket_insider_tracker/ingestor/trades_source.py:215-237`), *verified*.

- **FR-033a** *(One-second polling minimum 5% request-rate budget claim)*: `README:L149-L150`
  claims that **"the configurable 1-second minimum stays at 5%"** of the published 200 requests per
  10 seconds limit (assuming one request per cycle). [Trade ingestion](../../docs/trade-ingestion.md) and the runtime request budget MUST
  agree for the default `/v2/trades` path at the 1-second minimum interval.
  Source: `README:L149-L150`. INV: NFR-01. State: OPEN; on the default `/v2/trades` endpoint a
  single cycle can walk up to `20` cursor pages
  (`src/polymarket_insider_tracker/ingestor/v2_cursor_walk.py:49,136-160`) under an `AttemptBudget`
  of `30` physical attempt starts per `10` seconds (`15%` of `200/10 s`,
  `src/polymarket_insider_tracker/ingestor/_attempt_budget.py:23-24,81-98,136-146`, wired at
  `src/polymarket_insider_tracker/ingestor/acquisition.py:215,261-269`), while
  `src/polymarket_insider_tracker/config.py:300` repeats the 5% claim, *verified*.

- **FR-033b** *(Five-to-seven-minute reachable-depth estimate)*: `README:L164-L165` claims that
  **"reachable depth is two 10,000-row pages (roughly five to seven minutes at observed rates), so
  an outage can produce a recorded loss event before it is 10 minutes old."** Public documentation
  MUST accurately state the v2 reachable depth and any rate-dependent time-window estimate.
  Source: `README:L164-L165`. INV: FR-06, NFR-03. State: OPEN; the default `/v2/trades` path caps
  each walk at `20` cursor pages of `1,000` rows (`20,000` raw observations total, not two
  10,000-row pages: `src/polymarket_insider_tracker/ingestor/v2_cursor_walk.py:49-50,200-220`,
  `src/polymarket_insider_tracker/ingestor/v2_page.py:25`), and while exhausting that cap can still
  produce a recorded loss event before the 10-minute horizon
  (`src/polymarket_insider_tracker/ingestor/trade_poller.py:558-570,654-671`), no checked-in
  measurement at `4380f24` substantiates the "five to seven minutes at observed rates" estimate
  under v2 cursor paging, *verified*.

- **FR-034** *(Client-side validation, sorting, composite identity deduplication, and ordered
  at-most-once delivery)*: The poller MUST sort and validate rows on the client, de-duplicate by a
  composite observation identity (preserving several distinct wallet rows per transaction while
  suppressing exact repeats), and deliver each new observation to the detection pipeline at most
  once, oldest first (`PIT-DEC-008`): a trade whose downstream callback fails is logged, counted,
  recorded as observed, and is not retried, and the boundary advances without stalling.
  Source: `README.md` (`Trade Ingestion`), `PIT-DEC-008`. INV: FR-03. State: delivered for
  client-side validation, composite identity deduplication, oldest-first ordering, duplicate
  suppression, and at-most-once delivery on callback failure
  (`src/polymarket_insider_tracker/ingestor/trade_rows.py:192-238,271-281,308-319` and
  `src/polymarket_insider_tracker/ingestor/trade_poller.py:742-780`): in `_deliver_one`
  (`:764-780`), when `self._on_trade` (`:766-767`) raises `Exception`, `:768-774` logs the error
  and increments `callback_errors` without re-raising, and `:776-780` still calls
  `self.boundary.record_identity(...)`, updates `last_trade_at`, and counts
  `RowDisposition.EMITTED`, while `_deliver` (`:755-762`) still adds the identity to `delivered`
  (`:761`) for boundary retention/advancement (`:640-649,731-739`), so a trade whose downstream
  callback fails is recorded as observed and is not retried (`PIT-DEC-008`).
  `tests/ingestor/test_trade_poller.py:376-396`
  (`test_callback_errors_are_counted_and_do_not_stop_the_cycle`) pins that callback exceptions are
  logged and counted in `callback_errors` while the poller stays `RUNNING` and advances
  `boundary_time` past the failed observations, and `README.md` plus
  `tests/test_cli_contract_drift.py` align and guard the at-most-once wording, *verified*.
  *Observed behavior beyond the README*: `src/polymarket_insider_tracker/ingestor/trade_rows.py:192-238` hashes
  `(transactionHash, lowercased proxyWallet, conditionId, asset, side, canonical price, canonical
  size, timestamp)` with SHA-256, and `src/polymarket_insider_tracker/ingestor/trade_poller.py:753` orders emitted rows by
  `(provider_timestamp, identity)`.

- **FR-035** *(Durable Redis boundary, continuity proof, and `possible-data-loss` state)*: The
  tracker MUST store a durable complete-through boundary, recent identity window, and loss events in
  Redis, with five distinct cycle outcomes:
  (1) on a first start with no saved boundary, the walk stops after the first page without a
  continuity proof and anchors at the newest eligible row (`first-start`) without emitting
  pre-start rows;
  (2) on a restart when the saved boundary is older than the recovery horizon, the walk stops after
  the first page without a continuity proof, writes a durable `restart-beyond-horizon` loss event,
  and re-anchors (`re-anchored`) without emitting pre-anchor rows;
  (3) on an empty response (zero eligible rows at or before the cycle cutoff), the poller updates
  `last_success_at`, increments `empty_responses`, and marks healthy without advancing the boundary
  or opening a new gap (preserving any already-open `possible-data-loss` gap and frozen boundary);
  (4) on a steady-state or within-horizon walk that proves cumulative continuity (oldest eligible
  row strictly older than the saved boundary AND every retained newer identity reappears), the walk
  stops, closes any open provisional gap, delivers new eligible observations oldest first, and
  atomically advances the boundary (`proven`);
  (5) on a non-empty walk that exhausts pagination or hits the 20-page (`20,000`-row) cap without
  proof, the tracker MUST enter (or remain in) the visible `possible-data-loss` state with a frozen
  durable boundary while new observations keep flowing provisionally until a later cycle proves
  continuity or the frozen boundary ages past the recovery horizon and writes durable loss events
  before re-anchoring.
  Source: `README.md` (`Trade Ingestion` and `Troubleshooting`). INV: FR-04. State: delivered;
  `src/polymarket_insider_tracker/ingestor/observation_boundary.py:259-292,304-352`,
  `src/polymarket_insider_tracker/ingestor/v2_cursor_walk.py:99-110,162-167,200-237`, and
  `src/polymarket_insider_tracker/ingestor/trade_poller.py:473-498,519-672,684-740,838-842`,
  *verified*.

- **FR-036** *(Durable loss-event recording and re-anchoring)*: A gap that ages past the recovery
  horizon, or a restart older than it, MUST be written as a durable, logged loss event
  (`horizon-expired`, `restart-beyond-horizon`, `continuity-mismatch`) before the boundary
  re-anchors.
  Source: `README:L161-L166, L308-L312`. INV: FR-04. State: delivered;
  `src/polymarket_insider_tracker/ingestor/trade_poller.py:528-556,598-617,654-682` and
  `src/polymarket_insider_tracker/ingestor/observation_boundary.py:304-338,380-384`, *verified*.
  *Observed behavior beyond the README*: `src/polymarket_insider_tracker/ingestor/trade_poller.py:674-675` also increments
  `polymarket_ingest_loss_events_total` labeled by loss reason.

- **FR-037** *(Metadata-independent startup and outcome repair)*: Trade acquisition MUST start
  before the market-metadata crawl finishes; market metadata MUST only repair missing outcomes and
  enrich detection.
  Source: `README:L166-L167`. INV: FR-08. State: delivered;
  `src/polymarket_insider_tracker/pipeline.py:421-432,466-475`,
  `src/polymarket_insider_tracker/ingestor/trade_poller.py:782-812`, and
  `src/polymarket_insider_tracker/ingestor/trade_rows.py:291-305`, *verified*.

- **FR-038** *(Ingestion status fields and `polymarket_ingest_*` metrics)*: Ingestion status MUST
  expose lifecycle state (`running`, `degraded`, `possible-data-loss`, `failed`), last success and
  last trade times, provider timestamp lag (freshness, not first-publication latency), duplicate and
  invalid-row counts, and recent loss events; Prometheus metrics MUST use the `polymarket_ingest_`
  prefix.
  Source: `README:L169-L171`. INV: FR-28, NFR-11. State: delivered; status assembled at
  `src/polymarket_insider_tracker/ingestor/trade_poller.py:138-160,328-352`, `polymarket_ingest_*`
  metrics declared at `src/polymarket_insider_tracker/ingestor/trade_poller.py:110-135`, updated at
  `src/polymarket_insider_tracker/ingestor/trade_poller.py:517,652,670,675,818,821,830,833-834,866`,
  and exported on `GET /metrics` at `src/polymarket_insider_tracker/ingestor/health.py:711-719,725`,
  *verified*.
  *Observed behavior beyond the README*: `src/polymarket_insider_tracker/ingestor/trade_poller.py:110-135` defines eight concrete metrics
  (`polymarket_ingest_state`, `polymarket_ingest_requests_total`, `polymarket_ingest_rows_total`,
  `polymarket_ingest_boundary_timestamp_seconds`, `polymarket_ingest_provider_lag_seconds`,
  `polymarket_ingest_page_span_seconds`, `polymarket_ingest_loss_events_total`,
  `polymarket_ingest_request_duration_seconds`).

- **FR-039** *(On-demand bounded aggregate-only live-safe smoke check)*: `scripts/trades_smoke.py`
  MUST provide an on-demand, bounded, aggregate-only live-safe smoke check
  (`--live --window-seconds 5 --json`) and MUST NEVER run in automated tests or CI.
  Source: `README:L175-L179`. INV: FR-31, NFR-16. State: delivered;
  `scripts/trades_smoke.py:371-430`, `scripts/_verify_policy.py:10-165` (absent from all profiles),
  and `.github/workflows/ci.yml:21-204` (absent from CI jobs), *verified*.
  *Observed behavior beyond the README*: `scripts/trades_smoke.py:404-411` refuses to make any
  network request unless `--live` is passed explicitly.

##### 9. What It Detects, Risk Scoring, Versioning, and Sample Alert (`README:L183-L213`)

- **FR-040** *(Size anomalies and non-operational order-book depth)*: Flag a trade whose notional is
  strictly greater (`>`) than `DETECTOR_SIZE_VOLUME_THRESHOLD` (default `2%`) of usable 24-hour
  Gamma USD volume (`0–600 s` recency window). Order-book depth impact MUST remain non-operational
  (slice 004 `FR-006`).
  Source: `README:L187`. INV: FR-09. State: delivered;
  `src/polymarket_insider_tracker/detector/size_anomaly.py:31,168-181,231,241,334-338`,
  `src/polymarket_insider_tracker/detector/volume_state.py:32,168-170,253-265`,
  `src/polymarket_insider_tracker/ingestor/gamma_volume_refresh.py:54-68`,
  `src/polymarket_insider_tracker/detector/scorer.py:274-279`,
  `src/polymarket_insider_tracker/detector/evidence_document.py:127-128`, and
  `src/polymarket_insider_tracker/pipeline.py:679-685`, *verified*.
  *Observed behavior beyond the README*: `src/polymarket_insider_tracker/detector/size_anomaly.py:231` writes `book_impact_measured = None`,
  `src/polymarket_insider_tracker/detector/scorer.py:279` sets `book_depth_available = False`, `src/polymarket_insider_tracker/detector/evidence_document.py:127-128` writes
  `book_state = "unavailable"` and `book_impact = None`, and `src/polymarket_insider_tracker/pipeline.py:679-685` never supplies
  `book_depth`.

- **FR-041** *(Niche market context modifier)*: Apply a `1.5x` multiplier to size confidence (or a
  `0.20` base confidence) when usable 24-hour volume is `< $50,000`, OR from a real niche-prone
  category (`science`, `tech`, `finance`, `other`) ONLY when no volume value was observed
  (`unavailable` or `missing`). Modifies the size group; MUST NEVER be counted as a separate
  detector group.
  Source: `README:L188`. INV: FR-11. State: delivered;
  `src/polymarket_insider_tracker/detector/volume_state.py:36-37,279-294`,
  `src/polymarket_insider_tracker/detector/size_anomaly.py:33,36,43,244-252,290-304`, and
  `src/polymarket_insider_tracker/detector/scorer.py:79-94`, *verified*.
  *Observed behavior beyond the README*: `src/polymarket_insider_tracker/detector/size_anomaly.py:36,244-252` suppresses niche-only signals
  when `trade.notional_value < $500` (`DEFAULT_NICHE_MIN_TRADE_SIZE`).

- **FR-042** *(Low-activity proxy wallets — non-scoring pre-T027 observation)*: On trades with
  notional `>= $1,000`, inspect the proxy wallet (`proxyWallet`) Polygon transaction count against
  the exclusive boundary `nonce < DETECTOR_FRESH_TRANSACTION_BOUNDARY` (default `5`). Live wallet
  age has no operational source (`age_state = unknown`); before T027 qualification
  (`wallet.group_status = unqualified_pre_T027`), observations MUST be recorded in the `004.1`
  evidence envelope with `confidence = null`, contribution `0`, and `signals_triggered` excluding
  the wallet group.
  Source: `README:L189`. INV: FR-12. State: delivered;
  `src/polymarket_insider_tracker/detector/fresh_wallet.py:30-31,97-101,216-263,289-293`,
  `src/polymarket_insider_tracker/profiler/chain.py:480-525`,
  `src/polymarket_insider_tracker/detector/scorer.py:366-369`, and
  `src/polymarket_insider_tracker/detector/evidence_document.py:77-96,151`, *verified*.
  *Observed behavior beyond the README*: `src/polymarket_insider_tracker/profiler/chain.py:480-525` (`get_first_transaction`) first
  checks Redis key `first_tx:<address>` (`:494-509`, returning a cached `Transaction` if non-null
  JSON were present in Redis or `None` if `"null"`) and returns `None` on every uncached lookup
  (`:512-525`, caching `"null"` for `nonce == 0` and logging that an indexer is required for
  `nonce > 0`); no production code in `src/` ever writes a non-null `first_tx` cache entry, so live
  wallet age has no operational source (`age_state = unknown`). `src/polymarket_insider_tracker/detector/evidence_document.py:94` also
  writes empty `factors: {}`.

- **FR-043** *(Funding chains — enrichment only)*: `README:L190` promises best-effort Polygon
  USDC/MATIC transfer tracing (`profiler/funding.py`) persisted as research context for candidate
  wallets; MUST NEVER affect risk score, signal count, or alert wording.
  Source: `README:L190`. INV: FR-13. State: OPEN wording mismatch (best-effort ERC20 USDC transfer
  tracing, research-context persistence, and zero effect on score/signal count/alert wording are
  delivered, but `FundingTracer` traces only ERC20 USDC transfers (`USDC_BRIDGED`, `USDC_NATIVE`)
  and does not trace native MATIC transfers);
  `src/polymarket_insider_tracker/profiler/funding.py:99-101,108-216,311`,
  `src/polymarket_insider_tracker/pipeline.py:553-555,608-669`,
  `src/polymarket_insider_tracker/detector/scorer.py:349-369`, and
  `src/polymarket_insider_tracker/alerter/formatter.py:96-135`, *verified*.

- **FR-044** *(Backtesting and calibration — deferred)*: Persisted `risk_assessments` rows provide
  future-compatible research records; no executable backtest or statistical calibration workflow
  exists in this release (slice 004 `FR-014`), and documentation MUST keep this capability labeled Deferred.
  Source: `README:L191`. INV: FR-33. State: deferred by `README:L191` and slice 004 FR-014;
  `src/polymarket_insider_tracker/__main__.py:53-104` and absence of `--backtest`/`--calibrate`
  checked by `tests/detector/test_capability_consistency.py:746-768`, *verified*.

- **FR-045** *(Risk scoring weights, multi-signal bonus, and threshold qualification)*: Risk scoring
  MUST combine signals with immutable default weights (`fresh_wallet: 0.40`, `size_anomaly: 0.35`,
  `niche_market: 0.25`), quantize to `0.001`, keep the two-group `1.2x` bonus applicable only
  post-T027 when both signal groups score (with the unreachable `3+` branch removed while retaining
  `multi_signal_bonus_3` in `scoring_config` as a neutral compatibility key), and decide
  `should_alert` via inclusive `>=` against `DETECTOR_ALERT_THRESHOLD`.
  Source: `README:L135, L193`. INV: FR-14. State: delivered for pre-T027 single-group scoring,
  immutable weights, quantization, `3+` removal / neutral `multi_signal_bonus_3`, and inclusive
  `>=` threshold qualification; **post-T027 two-group scoring is NOT delivered in current code**
  (gated on T027 qualification: `RiskScorer.calculate_weighted_score` at `src/polymarket_insider_tracker/detector/scorer.py:349-369` scores
  only `bundle.size_anomaly_signal` and ignores `bundle.fresh_wallet_signal`, and `size_group_score`
  at `src/polymarket_insider_tracker/detector/scorer.py:79-94` always passes signal count `1` to `apply_multi_signal_bonus` at
  `src/polymarket_insider_tracker/detector/scorer.py:71-76`, so the `count >= 2` `1.2x` branch is never reached by `RiskScorer.assess`
  today); `src/polymarket_insider_tracker/detector/scorer.py:38,47-58,63,66-94,207-232,306-312,349-369`,
  *verified*.

- **FR-046** *(Default alert-path posture and slice 004 alignment)*: The default alert threshold
  MUST remain `DETECTOR_ALERT_THRESHOLD=0.80`, preserving slice 004 `FR-002` and owner decision
  `D2 = R0` unchanged (`specs/004-truthful-detection-contract/spec.md:L110-L111, L349`). While only
  the size group scores in the default pre-T027 posture (maximum attainable score
  `0.450 = 0.75 * (0.35 + 0.25)`), the default alert path MUST remain unreachable and be disclosed
  as `unreachable` on the startup log, `--config-check`, and `/health` (`FR-047`). Operators opting
  into size-only alerts MUST be able to lower `DETECTOR_ALERT_THRESHOLD` to a reachable value
  (e.g., `0.40`), and the newcomer walkthrough (User Story 1) MUST demonstrate both the default
  unreachable disclosure and a dry run with `DETECTOR_ALERT_THRESHOLD=0.40`.
  - **Acceptance criteria**:
    1. With no threshold override, `DETECTOR_ALERT_THRESHOLD` resolves to `0.80`, the computed
       best-case pre-T027 ceiling is `0.450`, and the startup log, `--config-check` (`Alert Path:`),
       and `/health` (`alert_path`) all disclose `status="unreachable"` with `threshold=0.800`,
       `ceiling=0.450`, and `wallet_group_status="unqualified_pre_T027"`.
    2. With `DETECTOR_ALERT_THRESHOLD=0.40` and `--dry-run`, `--config-check` reports
       `status="reachable"` (`ceiling 0.450 >= threshold 0.400`), and a qualifying niche-market
       size-anomaly fixture trade produces a persisted `dry_run` assessment and formatted alert
       output with zero external sends and zero Redis deduplication writes.
    3. Slice 004 `FR-002`, owner decision `D2 = R0`, default weights, and the `0.80` default remain
       unmodified (no breaking change and no migration path required under Constitution Principle V).
  Source: `README:L9, L135, L193`; `specs/004-truthful-detection-contract/spec.md:L110-L111, L349`;
  owner clarification (2026-12-13, `PIT-DEC-006`). INV: FR-16. State: delivered for the unchanged `0.80` default
  and the three disclosure surfaces (confirmed unchanged by owner on 2026-12-13, `PIT-DEC-006`: default threshold
  `0.80` at `src/polymarket_insider_tracker/config.py:393-399` and
  `src/polymarket_insider_tracker/detector/scorer.py:38`, default weights `0.40`/`0.35`/`0.25` at
  `src/polymarket_insider_tracker/detector/scorer.py:47-53`, saturated size confidences
  `MAX_VOLUME_CONFIDENCE=0.5` / `MAX_NICHE_CONFIDENCE=0.75` at
  `src/polymarket_insider_tracker/detector/size_anomaly.py:41-45`, ceiling `0.450` vs `0.80` and
  `unreachable`/`reachable` reporting at `src/polymarket_insider_tracker/detector/scorer.py:79-94`
  and `src/polymarket_insider_tracker/detector/alert_path.py:37,61-84,87-127`, and the three
  disclosure surfaces — `--config-check` at
  `src/polymarket_insider_tracker/config_summary.py:47` and
  `src/polymarket_insider_tracker/__main__.py:314,797`, startup log at
  `src/polymarket_insider_tracker/pipeline.py:404` and
  `src/polymarket_insider_tracker/ingestor/alert_path_health.py:48-52`, and `/health` at
  `src/polymarket_insider_tracker/ingestor/alert_path_health.py:54-62`); **OPEN** for the newcomer
  walkthrough demonstrating the default unreachable disclosure and a dry run at
  `DETECTOR_ALERT_THRESHOLD=0.40` (not present in `README.md` today: `README.md:29-89` covers
  install, `.env` copy, Compose up, `runtime_services.py --phase all`, `alembic upgrade head`,
  `--config-check`, and live start without showing the default disclosure or a `0.40` `--dry-run`
  walkthrough; `README.md:135,193` mention `0.80`, `0.450`, and `0.40` only in reference prose),
  *verified*.

- **FR-047** *(Runtime alert-path reachability disclosure on three surfaces)*: The runtime MUST
  disclose `default alert path unreachable` on the startup log, `--config-check` (`Alert Path:`),
  and `/health` (`alert_path`).
  Source: `README:L193`. INV: FR-15. State: delivered;
  `src/polymarket_insider_tracker/detector/alert_path.py:61-84,100-127`,
  `src/polymarket_insider_tracker/config_summary.py:47`,
  `src/polymarket_insider_tracker/ingestor/alert_path_health.py:48-62`,
  `src/polymarket_insider_tracker/pipeline.py:404`, and
  `src/polymarket_insider_tracker/__main__.py:314,797`, *verified*.
  *Observed behavior beyond the README*: `src/polymarket_insider_tracker/detector/alert_path.py:61-84,124-127` reports both `reachable`
  (`INFO`) and `unreachable` (`WARNING`) along with `threshold`, `ceiling`, `wallet_group_status`,
  and `wallet_age_source`, prints `Alert Path:` on normal startup summary as well as
  `--config-check`, and keeps `/health` `alert_path` purely informational without altering HTTP
  status or `/ready`.

- **FR-048** *(Persisted assessment versioning and legacy row labeling)*: Every newly persisted risk
  assessment MUST record `scoring_algorithm_version = "004.1"` and its complete `004.1` evidence
  envelope; rows created before versioning existed MUST be labeled `legacy-unversioned`.
  Source: `README:L9, L193`. INV: FR-17. State: delivered;
  `src/polymarket_insider_tracker/detector/scoring_config.py:24-26`,
  `src/polymarket_insider_tracker/detector/models.py:30`,
  `src/polymarket_insider_tracker/detector/scorer.py:344-345`,
  `src/polymarket_insider_tracker/assessment_row.py:64-65`,
  `src/polymarket_insider_tracker/detector/evidence_document.py:183-211`, and
  `alembic/versions/rev_20260910_0000_safe_observable_operation.py:88-96`, *verified*.

- **FR-049** *(README sample alert fidelity)*: The plain-text sample alert block in `README.md` MUST
  equal the real `AlertFormatter` plain-text output for the pinned fixture assessment, verified by
  `tests/test_readme_sample.py`. When `FR-060` adds the research-only / non-financial-advice
  disclaimer to formatted alerts (including plain text), the `README.md` sample alert block
  (`README:L199-L213`) and its pinned test fixture (`tests/test_readme_sample.py`) MUST be updated
  together in the same change so `FR-049` and `FR-060` remain simultaneously satisfied.
  Source: `README:L195-L213`. INV: FR-23. State: delivered for current formatter output (co-update
  required when `FR-060` lands);
  `src/polymarket_insider_tracker/alerter/formatter.py:96-135,361-393` and
  `tests/test_readme_sample.py:95-131`, *verified*.
  *Observed behavior beyond the README*: `tests/test_readme_sample.py:96` pins
  `AlertFormatter(verbosity="detailed")`.

##### 10. Architecture, Components, and Graceful Shutdown (`README:L217-L237`)

- **FR-050** *(End-to-end component wiring and CLOB rate limiting)*: `pipeline.py` MUST wire
  `ingestor/` (near-real-time trade poller + CLOB REST client with rate limiting) → `profiler/`
  (on-chain Polygon wallet analysis, entity data, best-effort funding-chain enrichment) →
  `detector/` (size anomaly detection, risk scoring, pre-T027 low-activity proxy-wallet observation
  via `FreshWalletDetector`) → `alerter/` (multi-channel dispatch for Discord/Telegram with dedup)
  and `storage/` (SQLAlchemy ORM + Alembic migrations).
  Source: `README:L219-L235`. INV: RP-74, RP-75. State: delivered;
  `src/polymarket_insider_tracker/pipeline_components.py:140-242`,
  `src/polymarket_insider_tracker/pipeline.py:520-562`, and
  `src/polymarket_insider_tracker/ingestor/clob_client.py:35-66,190,231-248`, *verified*.

- **FR-051** *(Graceful SIGTERM/SIGINT shutdown)*: `shutdown.py` MUST provide graceful
  `SIGTERM`/`SIGINT` handling with cleanup callbacks.
  Source: `README:L236`. INV: FR-29. State: delivered;
  `src/polymarket_insider_tracker/shutdown.py:184-201,257-320` and
  `src/polymarket_insider_tracker/__main__.py:727-750`, *verified*.
  *Observed behavior beyond the README*: `src/polymarket_insider_tracker/shutdown.py:257-320` and `src/polymarket_insider_tracker/__main__.py:709,745-750` bound
  coroutine cleanup callbacks by the shutdown timeout (default `30.0 s`) and force-exit
  (`128 + sig.value`) on a second signal.

##### 11. Troubleshooting Promises (`README:L299-L330`)

- **FR-052** *(Transient bounded retries, terminal failure stop, and quiet-period visibility)*:
  - Transient trade-provider failures MUST retry with bounded backoff and report `degraded` in
    ingestion state/logs;
  - Terminal provider responses (HTTP 400/401/403/404/410 or an incompatible body) MUST stop
    acquisition and report `failed`;
  - During a quiet interval, `last_success_at` MUST advance while `last_trade_at` does not.
  Source: `README:L301-L306`. INV: NFR-04, NFR-02. State: delivered;
  `src/polymarket_insider_tracker/ingestor/_http_attempt.py:144-146,237-263`,
  `src/polymarket_insider_tracker/ingestor/_retry.py:18-21,36-60`,
  `src/polymarket_insider_tracker/ingestor/trades_source.py:239-258,300-313`,
  `src/polymarket_insider_tracker/ingestor/acquisition.py:278-293`,
  `src/polymarket_insider_tracker/ingestor/trade_poller.py:427-437,499-524,844-855`, and
  `src/polymarket_insider_tracker/pipeline.py:477-481`, *verified*.
  *Observed behavior beyond the README*: `src/polymarket_insider_tracker/ingestor/_retry.py:18-21,36-60` uses `MAX_RETRIES=4` with capped
  full-jitter exponential backoff (`1 s` base, `30 s` cap) plus `Retry-After` capped at `60 s`, and
  `src/polymarket_insider_tracker/pipeline.py:477-481` transitions pipeline state to `ERROR` when ingestion enters `FAILED`.

- **FR-052a** *(Public Polygon RPC rate-limit disclosure and dedicated-provider production advice)*:
  `README:L328-L329` advises that the default public Polygon RPC (`https://polygon-rpc.com`) has
  low rate limits and that production deployments should set `POLYGON_RPC_URL` to a dedicated
  provider (Alchemy, QuickNode, etc.). Public documentation MUST preserve that rate-limit warning
  and production recommendation, and the runtime MUST allow configuring `POLYGON_RPC_URL` to a
  dedicated provider endpoint.
  Source: `README:L328-L329`. State: delivered; advice published at `README.md:328-329`, override
  supported at `src/polymarket_insider_tracker/config.py:224-228`, and wired to `PolygonClient` at
  `src/polymarket_insider_tracker/pipeline_components.py:174-178`, *verified*.

  *(Note: Troubleshooting promises for `possible-data-loss` at `README:L308-L312`,
  `POLYMARKET_WS_URL` warning at `README:L314-L315`, `DATABASE_URL` normalization and asyncpg option
  rejection at `README:L320-L326`, and Polygon public RPC rate-limit advice at `README:L328-L329`
  are enumerated in FR-035, FR-036, FR-025, FR-017, and FR-052a above.)*

##### 12. Public Disclaimer and License (`README:L333-L344`)

- **FR-053** *(Public legal and financial disclaimer preservation)*: Public documentation MUST
  preserve the visible disclaimer stating all five points: (1) software is provided for educational
  and research purposes only, (2) heuristic research signals are evidence for investigation and not
  proof of illegal activity, (3) trading prediction markets involves significant financial risk and
  the tool does not constitute financial advice, (4) insider trading is illegal in regulated markets
  and the tool is for transparency and research, and (5) users are responsible for compliance with
  applicable laws.
  Source: `README:L193, L333-L340`; Constitution Principle I (`.specify/memory/constitution.md:L44-L50`).
  INV: NFR-21. State: delivered in `README.md:193,333-340`, *verified*.

- **FR-054** *(MIT License & Package Metadata)*: The repository MUST ship under the MIT License in
  `LICENSE` and declare the MIT license in `pyproject.toml` `[project]` package metadata
  (`PIT-NFR-024`, scheduled alongside the console script in `#285`).
  Source: `README:L7, L342-L344`; `docs/requirements/REGISTER.md` (`PIT-NFR-024`). INV: NFR-15.
  State: OPEN (split state: delivered in `LICENSE:1-21`; OPEN for `pyproject.toml:1-6`, which omits
  a `[project]` `license` metadata field), *verified*.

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
  runtime/pipeline error (`1`), configuration or CLI usage error (`2`), user interruption (`130`),
  broken output pipe (`141`), `SIGTERM` termination (`143`), and the standard POSIX `128 + N` rule
  for other unhandled OS signals, and CLI `--help`, [the CLI reference](../../docs/configuration.md#exit-codes), and the CLI interface
  contract MUST all document every defined exit code and its meaning identically.
  Source: New in feature 005 (codes implemented in code, undocumented in `README.md`). INV: FR-24.
  State: OPEN; exit codes `0`, `1`, `2`, `130` (and `128 + SIGINT` / `128 + SIGTERM` on second
  signal) are defined and returned at
  `src/polymarket_insider_tracker/__main__.py:47-50,331,349-354,748-756,783-784,800-801` and
  `src/polymarket_insider_tracker/shutdown.py:263-267`, `141` (`EPIPE`) is new in feature 005, and
  `README.md` does not list exit codes (`README:L90-L99`), *verified*.

- **FR-057** *(Complete option defaults, environment fallbacks, and precedence in help)*: The CLI's
  `--help` output MUST state every option's default value, corresponding environment-variable
  fallback, and CLI-over-environment precedence rule, and MUST match [the CLI reference](../../docs/configuration.md#cli-options)
  and the interface contract.
  Source: New in feature 005 (current `README:L90-L99` and `--help` omit environment fallbacks,
  defaults, and precedence). State: OPEN;
  `src/polymarket_insider_tracker/__main__.py:72-104` prints `"default: from settings"` without
  naming environment variables, defaults, or precedence, *verified*.

- **FR-058** *(CLI backward compatibility and owner-approved Principle V breaks)*: Command-line
  invocations, flags, environment variables, and programmatic helpers that work at revision
  `4380f24` MUST remain compatible unless this approved specification explicitly authorizes a
  breaking change AND supplies a documented migration path. Under the 2026-12-14 owner decision
  (`PIT-DEC-007`), this specification explicitly authorizes **three breaks with migration
  paths** and explicitly **preserves two behaviors**:
  - **Authorized Break #1 — `argparse` prefix abbreviations**: Abbreviated long flags (`--dry`,
    `--conf`, `--ver`, `--log`, `--hea`, `--hel`, `--he`, `--h`) MUST be treated as unknown flags
    (no ambiguous-prefix error class) per `contracts/cli.md §2.3`: in standalone pre-`--` flag
    position, when no eager `--help`/`-h` or `--version` fires (`#2`), no Stage 2 step 1 known-flag
    parse error (Classes 4–8, earlier or later in the pre-`--` slice, e.g. `--he --log-level INVALID`
    or `--log-level INVALID --he`) takes precedence, and no standalone pre-`--` banned directive
    (`--flagfile`/`--undefok`, Classes 1–2) is present, they fail with exit `2` and the fixed
    value-free Class 3 unknown-flag diagnostic on `stderr` (a higher-precedence Stage 2 known-flag
    or banned-directive error reports its own exit-`2` diagnostic first); when an eager `--help`/`-h`
    or `--version` fires (for example `--he --help` or `--help --he`), they are deferred as unknown
    flags and the eager action prints help/version and exits `0`. **Migration path**: pass full
    canonical flag names (`--dry-run`, `--config-check`, `--version`, `--log-level`,
    `--health-port`, `--help`, or `-h`), documented in [Migration notes](../../docs/migration-notes.md#cli-parser-migration),
    `CHANGELOG.md`, and
    `contracts/cli.md`.
  - **Authorized Break #3 — Python CLI helpers (`create_parser()` / `apply_cli_overrides()`) and
    parser defaults** & **Authorized Break #4 — `create_parser()` concrete return type (moot under
    #3)**: `create_parser()` and `import argparse` are removed from
    `src/polymarket_insider_tracker/__main__.py` (no `argparse` compatibility shim, no `CliParser`
    adapter, no second parser), and `apply_cli_overrides(settings, args: argparse.Namespace)` is
    replaced by `apply_cli_overrides(settings, parsed: ParsedCliFlags)` paired with the
    `polymarket_insider_tracker.cli_flags` API (`parse_cli_flags`, `ParsedCliFlags` with tri-state
    `dry_run: bool | None = None`, and `registered_flag_names`). **Migration path**:
    `polymarket_insider_tracker.__main__.main(argv)` callers remain unchanged; callers of
    `create_parser().parse_args(argv)` migrate to `parse_cli_flags(argv)` (handling tri-state
    `dry_run: bool | None`), callers inspecting `parser._actions` migrate to
    `registered_flag_names()`, and callers of `apply_cli_overrides(settings, namespace)` pass
    `ParsedCliFlags`; in-repo tests (`tests/test_main.py`,
    `tests/detector/test_capability_consistency.py`) migrate without weakening assertions, and the
    migration note is published in [Migration notes](../../docs/migration-notes.md#cli-parser-migration),
    `CHANGELOG.md`, and `contracts/cli.md`.
  - **Preserved Behavior #2 — Eager `--help` / `--version` ordering**: Left-to-right eager execution
    of `--help`/`-h` and `--version` with deferred unknown flags (including neutralized standalone
    `--flagfile`/`--undefok` directives — with zero files ever opened or read — and former
    abbreviated prefixes such as `--he --help`, which prints help and exits `0`) and deferred
    positionals MUST be preserved (`--version --help` prints version, `--help --version` prints
    help, and `--help`/`-h`/`--version` paired with `--flagfile`/`--undefok` before or after print
    help/version and exit `0` without opening any file; earlier invalid known-flag values,
    `--log-level -- --help`, and `--` before `--help`/`--version` still fail with exit `2`).
  - **Preserved Behavior #5 — Out-of-range `--health-port` diagnostic**: When no CLI usage error or
    eager `--help`/`-h` or `--version` fires, valid base-10 integer `--health-port` values outside
    `1–65535` MUST preserve today's exact `stderr` message
    (`health_port: Port must be between 1 and 65535, got <N>`, exit `2`), keeping
    `tests/stories/test_cli_lifecycle.py:243-251` and `tests/test_main.py:337-349` intact.
  - **Acceptance criteria**:
    1. Every canonical CLI flag invocation, environment variable, and `main(argv)` call working at
       `4380f24` continues to work identically (with authorized text updates for `--help` and
       value-free CLI usage errors).
    2. In standalone pre-`--` flag position, when no eager `--help`/`-h` or `--version` fires
       (`#2`), no Stage 2 step 1 known-flag parse error (Classes 4–8, earlier or later in the
       pre-`--` slice, e.g. `--he --log-level INVALID` or `--log-level INVALID --he`) takes
       precedence, and no standalone pre-`--` banned directive (`--flagfile`/`--undefok`, Classes
       1–2) is present (per `contracts/cli.md §2.3`), abbreviated long flags (`--dry`, `--conf`,
       `--ver`, `--log`, `--hea`, `--hel`, `--he`, `--h`) fail with exit `2` and the fixed
       value-free Class 3 unknown-flag message (higher-precedence Stage 2 known-flag or
       banned-directive errors report their own exit-`2` diagnostic first, while invocations where
       eager help/version fires, such as `--he --help` and `--help --he`, defer them as unknown
       flags, print help/version, and exit `0`), and [Migration notes](../../docs/migration-notes.md#cli-parser-migration),
       `CHANGELOG.md`, and `contracts/cli.md` document the migration to full flag names.
    3. `create_parser()` and `import argparse` do not exist in `__main__.py`; `cli_flags` exposes
       `parse_cli_flags`, `ParsedCliFlags` (`dry_run: bool | None = None`), and
       `registered_flag_names`; `apply_cli_overrides(settings, parsed)` accepts `ParsedCliFlags`;
       in-repo tests migrate without weakening assertions; and migration notes are published.
    4. Eager left-to-right `--help`/`-h` and `--version` ordering (`#2`, including paired with
       `--flagfile`/`--undefok` with zero file opens) and the integer-echoing out-of-range
       `--health-port` diagnostic (`#5`) remain preserved and tested.
  Source: Constitution Principle V (`.specify/memory/constitution.md:L76-L78`); owner decisions
  (2026-12-14, `PIT-DEC-007`). State: OPEN (clarified & approved; baseline parser,
  helpers, out-of-range diagnostic, and test callers at
  `src/polymarket_insider_tracker/__main__.py:53-104,265-268,280-286,759-801`,
  `tests/test_main.py:42-84,337-349`, `tests/detector/test_capability_consistency.py:29,746-768`,
  and `tests/stories/test_cli_lifecycle.py:243-251`), *verified*.

- **FR-059** *(Every runtime configuration key documented)*: Every environment variable read by
  runtime configuration MUST be documented in [the environment table](../../docs/configuration.md#environment-variables)
  and `.env.example` with its default, accepted range, and behavior.
  Source: New in feature 005; Constitution Principle II (`.specify/memory/constitution.md:L52-L54`).
  INV: FR-20. State: OPEN; `DETECTOR_DEDUP_WINDOW_SECONDS` (default `3600`, `ge=0`) is read at
  `src/polymarket_insider_tracker/config.py:400-405` and wired at
  `src/polymarket_insider_tracker/pipeline_components.py:217-218`, but is absent from
  `README:L118-L141` and `.env.example:1-54`, *verified*.

- **FR-060** *(Research-only statement inside every formatted alert)*: Every formatted alert (plain
  text, Discord embed, and Telegram MarkdownV2) MUST include a clear statement that heuristic
  signals are evidence for research and neither proof of illegal activity nor financial advice.
  Updating the plain-text alert format under this requirement MUST update the `README.md` sample
  alert block (`README:L199-L213`) and its pinned fixture/test (`tests/test_readme_sample.py`)
  together in the same change so `FR-049` and `FR-060` remain simultaneously satisfied.
  Source: Slice 004 FR-017 (`specs/004-truthful-detection-contract/spec.md:L187`) and Constitution
  Principle I (`.specify/memory/constitution.md:L46-L50`). *(Note: `README:L193, L333-L340` state
  the disclaimer in documentation, not as a promise on alert payloads.)* INV: FR-22. State: OPEN;
  `src/polymarket_insider_tracker/alerter/formatter.py:213-269,285-325,361-393` emits no
  research-only / non-advice disclaimer in any alert format, and `README.md:199-213` /
  `tests/test_readme_sample.py:95-131` pin the disclaimer-free sample, *verified*.

- **FR-061** *(Flat CLI command shape, library decision, and repository-script boundary)*: The CLI
  MUST be exposed as one flat installed command, `polymarket-insider-tracker`, that runs the exact
  same entry point as `python -m polymarket_insider_tracker`, with **no sub-commands**. Per the
  2026-12-13 and 2026-12-14 owner decisions (see Clarifications and Assumptions; `PIT-DEC-004`,
  `PIT-DEC-006`, `PIT-DEC-007`), the command-line library moves from `argparse` to `absl-py` with **no `argparse`
  compatibility shim or second parser** (`create_parser()` and `import argparse` are removed from
  `__main__.py` and replaced by the `cli_flags` API: `parse_cli_flags`, `ParsedCliFlags`,
  `registered_flag_names`, and `apply_cli_overrides(settings, parsed)`). The five current flags
  MUST keep their exact hyphenated spellings and meanings (`--version`, `--config-check`,
  `--log-level`, `--dry-run`, `--health-port`), alongside `--help`/`-h`; abbreviated long-flag
  prefixes are treated as unknown flags (`#1`: failing with exit `2` whenever no eager `--help`/`-h`
  or `--version` fires, and deferred when eager help/version fires per `#2`, e.g. `--he --help`
  prints help and exits `0`), eager left-to-right `--help`/`--version` ordering
  is preserved (`#2`), and today's out-of-range `--health-port` diagnostic message is preserved
  (`#5`). The operational repository utilities `scripts/runtime_services.py`,
  `scripts/trades_smoke.py`, and `scripts/verify.py` MUST remain separate repository scripts rather
  than sub-commands of `polymarket-insider-tracker`.
  - **Acceptance criteria**:
    1. A locked installation exposes the console command `polymarket-insider-tracker`, and invoking
       `polymarket-insider-tracker` or `python -m polymarket_insider_tracker` with identical
       arguments and environment produces identical behavior and exit codes.
    2. All five existing flags retain their exact hyphenated spellings and meanings: `--version`
       prints version and exits `0` before configuration validation; `--config-check` validates
       offline configuration and exits without running the pipeline; `--log-level <level>` overrides
       `LOG_LEVEL`; `--dry-run` overrides `DRY_RUN` without sending alerts or writing deduplication
       keys; `--health-port <port>` overrides `HEALTH_PORT`. Abbreviated prefixes (`--dry`,
       `--conf`, `--he`, etc.) are treated as unknown flags (`FR-058` Break #1, `PIT-DEC-007`): per
       `contracts/cli.md §2.3`, in standalone pre-`--` flag position they fail with exit `2` and the
       value-free Class 3 unknown-flag diagnostic when no eager `--help`/`-h` or `--version` fires
       (`#2`), no Stage 2 step 1 known-flag parse error (Classes 4–8, earlier or later in the
       pre-`--` slice, e.g. `--he --log-level INVALID` or `--log-level INVALID --he`) takes
       precedence, and no standalone pre-`--` banned directive (`--flagfile`/`--undefok`, Classes
       1–2) is present (higher-precedence Stage 2 known-flag or banned-directive errors report their
       own exit-`2` diagnostic first), and are deferred when eager help/version fires (`#2`, so
       `--he --help` prints help and exits `0`).
    3. No sub-commands are defined; whenever no eager `--help`/`-h` or `--version` fires (`#2`),
       unexpected positional arguments in standalone argument position (not consumed as the value of
       `--log-level` or `--health-port`) fail with a configuration/usage error (`FR-056`, exit `2`).
    4. `scripts/runtime_services.py`, `scripts/trades_smoke.py`, and `scripts/verify.py` remain
       separate repository scripts invoked as documented in `README.md` (`README:L70, L178,
       L243-L246`).
    5. The CLI uses `absl-py` exclusively (owner decisions, 2026-12-13 and 2026-12-14,
       `PIT-DEC-004`, `PIT-DEC-006`, `PIT-DEC-007`), with
       `cli_flags` (`parse_cli_flags`, `ParsedCliFlags`, `registered_flag_names`) and
       `apply_cli_overrides(settings, parsed)` replacing `create_parser()` / `argparse.Namespace`
       (zero `import argparse` or compatibility shim in `__main__.py`), preserving eager
       `--help`/`--version` ordering (`#2`) and the out-of-range `--health-port` message (`#5`),
       and verified against `absl-py` documentation and probes in the plan.
  Source: New in feature 005; owner clarifications (2026-12-13 `PIT-DEC-004`/`PIT-DEC-006`,
  2026-12-14 `PIT-DEC-007`);
  context at `README:L70, L83-L99, L178, L243-L246`. State: OPEN (clarified & approved; at
  `4380f24`, `pyproject.toml:1-20` neither defines a `[project.scripts]` console entry point for
  `polymarket-insider-tracker` nor declares `absl-py`, while
  `src/polymarket_insider_tracker/__main__.py:12,53-104,759-805` implements the flat five-flag
  entry point with `argparse` and `scripts/runtime_services.py:337-389`,
  `scripts/trades_smoke.py:371-434`, and `scripts/verify.py:347-387` exist as standalone repository
  scripts), *verified*.

---

### Non-Functional Requirements

#### Part I — README Promises (`README.md` at `4380f24`)

- **NFR-001** *(Security — centralized credential redaction in health output and logs)*: URLs and
  error text MUST be centrally redacted so credentials never appear in `/health` output or logs.
  Source: `README:L107`. INV: NFR-08. State: delivered;
  `src/polymarket_insider_tracker/redaction.py:144-169,310-372,408-417`,
  `src/polymarket_insider_tracker/__main__.py:120-142,408-413`, and
  `src/polymarket_insider_tracker/ingestor/health.py:87-93,251-258,306,670`, *verified*.
  *Observed behavior beyond the README*: Centralized redaction and value-free sanitization also
  protect `--config-check` summaries (`src/polymarket_insider_tracker/config.py:483-500`, `src/polymarket_insider_tracker/config_summary.py:17-31`) and
  configuration validation errors (`src/polymarket_insider_tracker/__main__.py:176-263`).

- **NFR-002** *(Compatibility — supported Python versions and platforms)*: Support CPython `3.11`,
  `3.12`, and `3.13` and reject Python `3.10` and `3.14+` via project metadata; treat Ubuntu 24.04
  `x86_64` as the blocking Linux reference environment and Apple Silicon macOS (`arm64`) as
  advisory CI compatibility plus local release evidence.
  Source: `README:L15-L20`. INV: NFR-14. State: delivered;
  `pyproject.toml:6` (`requires-python = ">=3.11,<3.14"`) and
  `.github/workflows/ci.yml:24,43-48,123-145,185-204`, *verified*.

- **NFR-003** *(Reproducibility — locked installation with uv)*: Reproducible installation MUST be
  governed by `uv >=0.11,<0.12` (CI pinned to `0.11.26`) and `uv sync --locked --all-extras` against
  the checked-in `uv.lock`.
  Source: `README:L21-L22, L41-L45`. INV: NFR-13. State: delivered; `pyproject.toml:63-64` enforces
  `required-version = ">=0.11,<0.12"`, `.github/workflows/ci.yml:28-37,62,107,143,162,181` pins
  `uv` `0.11.26` and runs `uv sync --locked --all-extras --python ...`, and
  `scripts/_verify_policy.py:11` verifies lockfile consistency via `uv lock --check` (separate from
  `uv sync`), *verified*.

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
  `.github/workflows/ci.yml:21-204` (never invokes `trades_smoke.py`), *verified*.

- **NFR-006** *(Test quality — no `unittest.mock`)*: Unit tests MUST use working fakes and real
  values instead of `unittest.mock`, enforced by an AST policy test rejecting any spelling of that
  framework.
  Source: `README:L251-L253`. INV: NFR-17. State: delivered; scope (`TESTS_DIR`, `REPOSITORY_ROOT`,
  `FORBIDDEN_MODULES`), AST scanner (`find_mock_usage`), file enumeration (`policed_files`), and
  enforcing test (`test_no_test_code_uses_unittest_mock`) live at
  `tests/tooling/test_test_quality.py:16-18,103-132`, run by pytest in `compatibility` at
  `scripts/_verify_policy.py:122,160`, *verified*.
  *Observed behavior beyond the README*: `tests/tooling/test_test_quality.py:16-18,116-118` scans
  every Python file under `tests/` and root `conftest.py` and rejects both `unittest.mock` and the
  `mock` backport.

- **NFR-007** *(Observability — `/health` and `/metrics` consistency)*: The exported Prometheus
  `polymarket_health_status` gauge MUST be derived from the exact same combined snapshot as
  `/health` so the two can never disagree about the same state.
  Source: `README:L108`. INV: NFR-12. State: delivered;
  `src/polymarket_insider_tracker/ingestor/health.py:448-454,564-577,698-719`, *verified*.

- **NFR-008** *(Reliability — per-trade error isolation and surfacing)*: Recoverable worker or
  per-trade processing errors MUST be surfaced in `/health` top-level `last_error` (`null` when
  none) rather than crashing the monitoring loop.
  Source: `README:L107`. INV: NFR-06. State: delivered;
  `src/polymarket_insider_tracker/pipeline.py:249,433-438,536-541` and
  `src/polymarket_insider_tracker/ingestor/health.py:247-258,694`, *verified*.

- **NFR-009** *(Reliability — bounded trade-source retry and concurrency safety)*: Transient
  trade-provider failures MUST be retried with bounded backoff, and two concurrent alert dispatches
  of one wallet/market identity MUST NEVER both deliver.
  Source: `README:L114, L302-L303`. INV: NFR-04, NFR-05. State: delivered;
  `src/polymarket_insider_tracker/ingestor/_retry.py:18-21,36-60`,
  `src/polymarket_insider_tracker/ingestor/v2_cursor_walk.py:169-183`,
  `src/polymarket_insider_tracker/ingestor/trades_source.py:239-250`, and
  `src/polymarket_insider_tracker/alerter/dispatcher.py:493-522`, *verified*.
  *Observed behavior beyond the README*: `src/polymarket_insider_tracker/ingestor/_retry.py:18-21,36-60` implements `MAX_RETRIES=4` with
  capped full-jitter exponential backoff (`1 s` base, `30 s` cap) and `Retry-After` capped at
  `60 s`.

#### Part II — Proposed New Non-Functional Requirements (Feature 005 & Constitutional Boundaries)

*These requirements are proposed by feature 005 or grounded in the constitution rather than stated
as promises in `README.md`.*

- **NFR-010** *(Scope — read-only monitoring, no order placement)*: The software MUST remain a
  read-only research and monitoring tool with zero order-placement, trade-execution, or account-
  creation functionality.
  Source: Constitution Principle I (`.specify/memory/constitution.md:L44-L50`). *(Note:
  `README:L333-L340` states the research/non-advice disclaimer but does not itself assert absence of
  order placement.)* INV: NFR-21. State: delivered; no order-placement code exists in `src/`
  (`src/polymarket_insider_tracker/ingestor/clob_client.py:162-391` performs read-only
  metadata/orderbook/price queries with no auth or order calls, and `grep` over `src/` finds zero
  `place_order`/`create_order`/`post_order`/`cancel_order` symbols), *verified*.

- **NFR-011** *(Test isolation — deterministic test suite)*: Automated tests MUST NOT contact
  Polymarket, Polygon, Discord, or Telegram, and MUST be isolated from any contributor `.env` file
  or application environment variables.
  Source: Constitution Principle IV (`.specify/memory/constitution.md:L68-L70`). *(Note:
  `README:L31-L33` covers the foundation path and `README:L175` covers the live smoke check; neither
  alone states the full test-suite guarantee.)* INV: NFR-16. State: delivered for deterministic
  gates; `tests/conftest.py:24-36` isolates working directory from `.env`,
  `tests/test_harness_isolation.py:10-19` verifies isolation, and `scripts/verify.py:56-68,95-115`
  scrubs application/service environment variables for `tests` and `stories`, *verified*.

- **NFR-012** *(Security — health server bind interface disclosure or configurability)*: The network
  interface the unauthenticated health HTTP server binds MUST be either configurable (defaulting
  safely) or explicitly documented in [Service checks](../../docs/service-checks.md#health-and-observability-endpoints).
  Source: New in feature 005 (exposure gap identified in audit). INV: NFR-09. State: OPEN;
  `src/polymarket_insider_tracker/ingestor/health.py:746` binds `0.0.0.0` unconditionally with no
  authentication and `README:L103-L108` does not state the bind address, *verified*.

- **NFR-013** *(Privacy — outbound alert payload disclosure)*:
  [Alert delivery and data](../../docs/alert-data.md#outbound-alert-data) MUST state which fields leave the host when Discord or Telegram alerts are enabled (wallet address, Polygonscan link,
  market title/link, trade side/outcome/price/notional, volume comparison, and risk score).
  Source: New in feature 005 (privacy gap identified in audit). INV: NFR-10. State: OPEN;
  `AlertFormatter` constructs Discord embed and Telegram MarkdownV2 payloads carrying those fields at
  `src/polymarket_insider_tracker/alerter/formatter.py:137-148,213-269,285-325` and the channel
  clients POST those payloads outbound at
  `src/polymarket_insider_tracker/alerter/channels/discord.py:80-86,144-150` and
  `src/polymarket_insider_tracker/alerter/channels/telegram.py:103-113,175-183`, while `README.md`
  contains no outbound-data disclosure, *verified*.

- **NFR-014** *(Usability — non-colliding default local ports)*: Default local ports documented for
  the tracker and its Docker Compose services MUST NOT collide.
  Source: New in feature 005 (usability gap). INV: NFR-20. Originally OPEN because both defaulted to
  `8080`; resolved by #295: `HEALTH_PORT` remains `8080` (`config.py:468-471`) and Compose Adminer
  defaults to `8081` (`docker-compose.yml:42`, `.env.example:17`,
  [Service checks](../../docs/service-checks.md#docker-services)), with parity and
  pairwise-distinct coverage in `tests/test_default_ports.py:22-59`.

- **NFR-015** *(Interface stability — automated drift gate)*: An automated verification check MUST
  enforce that the CLI help output, [the CLI reference](../../docs/configuration.md), and the CLI
  interface contract agree on every option, default, environment fallback, precedence rule, and exit code.
  Source: New in feature 005. State: OPEN; no such check exists in `scripts/_verify_policy.py:10-165`
  or `tests/test_readme_sample.py:122-163`, *verified*.

- **NFR-016** *(Reliability — non-blocking assessment persistence)*: Assessment persistence failures
  MUST be recorded and surfaced in `/health` `last_error` without blocking the monitoring pipeline
  or an otherwise authorized alert attempt.
  Source: Constitution Principle IV (`.specify/memory/constitution.md:L73-L74`). *(Note:
  `README:L138` describes `DETECTOR_PERSIST_ASSESSMENTS` and `README:L107` describes `/health`
  `last_error`, without promising non-blocking persistence on write failure.)* INV: NFR-06. State:
  delivered; `src/polymarket_insider_tracker/pipeline.py:750-762,800-822`, *verified*.

### Key Entities

- **Command**: The installed flat CLI entry point (`polymarket-insider-tracker`, no sub-commands),
  its flags, defaults, environment-variable fallbacks, precedence rules, human-readable output, and
  exit codes.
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
  5 minutes, observes the default unreachable-alert-path disclosure, and verifies end-to-end alert
  formatting in a dry run with the alert threshold lowered to `0.40`.
- **SC-002**: 100% of options, defaults, environment-variable fallbacks, precedence rules, and exit
  codes displayed by the command-line help appear identically in the public documentation and the
  interface contract, with zero unlisted or contradictory entries.
- **SC-003**: The public headline, matching package and command-line short descriptions, and 100% of
  capabilities listed in the public "What It Detects" table state only verified capabilities, and
  every listed capability has at least one executable acceptance scenario whose observed runtime
  behavior and status label match the published description and qualifiers.
- **SC-004**: 100% of configuration settings read by the application are documented with matching
  defaults, accepted ranges, and behaviors (zero undocumented settings and zero range mismatches).
- **SC-005**: 100% of pre-existing command-line invocations and programmatic helper behaviors remain
  compatible, except where this approved specification explicitly authorizes a breaking change
  (abbreviated option prefixes and replaced parser helper signatures) and supplies a documented
  migration path; explicitly preserved help/version ordering and out-of-range port diagnostics
  remain unchanged.
- **SC-006**: 100% of formatted alerts across every supported delivery channel include the
  research-only, non-accusatory, non-financial-advice statement, and 0% of logs, health outputs,
  configuration checks, or error messages expose credentials or credential-bearing URLs.
- **SC-007**: A developer starting all documented local services including optional tooling encounters
  zero default port collisions.

## Assumptions

- The command line is a supported product client, not only an internal worker launcher
  (Patrick, 2026-12-13, `PIT-DEC-005`).
- "Labeled capabilities" refers to the README "What It Detects" table and the headline/summary
  claims; capabilities explicitly labeled `Deferred` (Backtesting & Calibration) remain deferred.
- Slice 004's `FR-002` and owner decision `D2 = R0`
  (`specs/004-truthful-detection-contract/spec.md:L110-L111, L349`) keeping
  `DETECTOR_ALERT_THRESHOLD=0.80` and the unreachable-default-path disclosure stand unchanged
  (affirmed by the owner on 2026-12-13 during clarification of `FR-046`, `PIT-DEC-006`).
- The command-line library moves from `argparse` to `absl-py` (owner decision, 2026-12-13,
  `PIT-DEC-004`, `PIT-DEC-006`;
  referenced by `FR-061`), and under the 2026-12-14 owner decisions (`PIT-DEC-007`,
  `FR-058` and `FR-061`) breaks `#1` (treating abbreviated long-flag prefixes as unknown flags —
  exiting `2` whenever no eager `--help`/`-h` or `--version` fires, and deferred when eager
  help/version fires per `#2`),
  `#3` (replacing `create_parser()` and `argparse.Namespace`-based `apply_cli_overrides()` with the
  `cli_flags` API), and `#4` (`create_parser()` concrete return type, moot under `#3`, with zero
  `argparse` compatibility shim or second parser) are explicitly authorized with migration paths,
  while `#2` (eager left-to-right `--help`/`--version` ordering) and `#5` (unchanged out-of-range
  `--health-port` diagnostic echoing `<N>`) are explicitly preserved.
- Slices 001 through 004 retain their own requirement IDs; feature 005 cross-references them without
  renumbering existing slices.
- No web UI, no trading execution, no financial advice, and no account creation are in scope.
