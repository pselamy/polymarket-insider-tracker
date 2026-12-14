# Feature Specification: Command Line That Delivers the README's Labeled Capabilities

**Feature Branch**: `005-readme-promised-cli`

**Created**: 2026-12-13

**Status**: Draft (not yet clarified; three questions open for Patrick)

**Input**: User description: "It's a CLI. It should do what we promised in the README. Lots of people
are starring our project. That's why we need to deliver on the labeled capabilities. Before we do
anything, enumerate and cite every last functional and non-functional requirement. Then a PRD, then a
design document that states, in great detail and with no ambiguity, what every single piece of the CLI
interface looks like."

**Citation convention**: `README:L<n>` is a line of `README.md` at revision `4380f24` (main after #258).
`code:` paths are relative to `src/polymarket_insider_tracker/` at the same revision. `INV:` is the id
of the matching row in `docs/requirements/REQUIREMENTS.md`, which was audited at the older revision
`49f8770`; where this spec and that inventory disagree, this spec was checked against `4380f24`.

**Verification status of this draft**: rows marked *verified* were checked against the source on
2026-12-13 and the cited lines show the stated behavior or gap. Rows marked *located* have their
implementing code found at the cited line, but the behavior was not re-read or re-run. Rows marked
*carried* repeat the older inventory unchecked. A row is not a requirement of record until it is verified.

## User Scenarios & Testing *(mandatory)*

### User Story 1 - A newcomer installs it and sees a real alert path (Priority: P1)

Someone who starred the repository follows the README, starts the tracker, and wants proof that it can
do the headline thing: notice a suspicious trade and tell them.

**Why this priority**: The README's headline and its "What It Detects" table are the product's public
promise. Today the default configuration cannot raise an alert at all (README:L135, README:L193), so a
newcomer who follows the README sees nothing happen.

**Independent Test**: From a clean checkout, follow only the README, feed one qualifying trade through a
dry run, and observe that the tool reports it would alert, with the same text as the README sample.

**Acceptance Scenarios**:

1. **Given** a clean checkout and the default configuration, **When** a trade meets the documented size
   rule in a niche market, **Then** the tracker produces an alert decision that the operator can see.
2. **Given** the default configuration, **When** the operator asks the tool to check its configuration,
   **Then** the output states plainly whether any trade can raise an alert and why.
3. **Given** no Discord or Telegram settings, **When** an alert decision is made, **Then** the operator
   still sees the alert text locally and is told that no channel is configured.

---

### User Story 2 - An operator runs it unattended and trusts its status (Priority: P1)

An operator runs the tracker as a long-lived process and relies on its exit codes, health endpoints and
logs to know whether it is working.

**Why this priority**: Every labeled capability depends on the process running correctly and reporting
its own state truthfully.

**Independent Test**: Start the tracker against local services, stop a dependency, and confirm the
documented readiness, health and exit behavior.

**Acceptance Scenarios**:

1. **Given** a running tracker, **When** PostgreSQL or Redis becomes unavailable, **Then** readiness
   reports not ready and health names the failed component without exposing credentials.
2. **Given** a running tracker, **When** it receives an interrupt or terminate signal, **Then** it runs
   its cleanup steps and exits with the documented code.
3. **Given** an invalid configuration, **When** the tracker starts, **Then** it exits with the documented
   configuration-error code and a message that names the setting without printing secrets.

---

### User Story 3 - A researcher reads what was detected and why (Priority: P2)

A researcher wants to see which labeled capability fired for a trade and the evidence behind it.

**Why this priority**: The README labels each capability with a status (operational, observation only,
enrichment only, deferred). The tool must make that status visible in its output, so a reader never
mistakes an observation for a scored signal.

**Independent Test**: Process fixture trades that exercise each labeled capability and compare the
recorded evidence with the README's description of that capability.

**Acceptance Scenarios**:

1. **Given** a trade above the size rule, **When** it is assessed, **Then** the record shows the size
   signal, the volume it was compared with, and the score.
2. **Given** a low-activity wallet on a large trade, **When** it is assessed, **Then** the record shows
   the observation with no score contribution, as the README states.
3. **Given** any alert, **When** it is formatted, **Then** it says the signal is evidence for research
   and neither proof of illegal activity nor financial advice.

---

### User Story 4 - A user discovers every command and flag from the tool itself (Priority: P2)

A user types the command with a help flag and learns every option, its default, its environment
fallback and its exit codes, without reading source code.

**Why this priority**: Patrick requires that every piece of the interface be specified with no
ambiguity. Today exit codes and the startup banner are undocumented, and there is no installed command.

**Independent Test**: Compare the tool's help output, line by line, with the interface contract and with
the README's "CLI Options" block.

**Acceptance Scenarios**:

1. **Given** an installed checkout, **When** the user runs the documented command name, **Then** it
   starts, without needing the `python -m` spelling.
2. **Given** the help output, **When** it is compared with the README and the interface contract,
   **Then** all three list the same options, defaults and exit codes.
3. **Given** a command line that worked before this feature, **When** it is run after this feature,
   **Then** it behaves the same or prints a migration message, as the constitution's principle V requires.

### Edge Cases

- The configured alert threshold is above the highest attainable score.
- A setting is supplied both as a flag and as an environment variable.
- An unknown flag, a flag with a missing value, or a health port outside 1-65535 is supplied.
- A deprecated setting (`POLYMARKET_WS_URL`, `POLYMARKET_API_KEY`) is present.
- Output is piped or redirected, so no terminal is attached.
- The health port is already in use (Adminer also defaults to 8080, README:L141 and README:L294).

## Requirements *(mandatory)*

### Functional Requirements

Each row gives the requirement, its source, and the state at `4380f24`.

**A. Command surface**

- **FR-001**: The tool MUST start the monitoring pipeline when run with no options and keep running
  until interrupted. Source: README:L84. INV: FR-24. State: delivered, `code:__main__.py:706,772`, *located*.
- **FR-002**: The tool MUST offer the five documented options with the documented meanings: version,
  configuration check, log level, dry run, health port. Source: README:L92-L98. INV: FR-24. State:
  delivered; all five present in `code:__main__.py:72-104`, *verified*.
- **FR-003**: The tool MUST be runnable under an installed command name, not only as a Python module.
  Source: README:L93 shows only the module spelling; the help text names the program
  `polymarket-insider-tracker` (`code:__main__.py:60`). State: OPEN; `pyproject.toml` has no scripts
  entry, *verified*.
- **FR-004**: The tool MUST exit with a documented code for success, error, configuration error and
  interruption, and the README MUST list them. Source: `code:__main__.py:47-50` (0, 1, 2, 130). State:
  codes exist, *verified*; README does not list them, OPEN.
- **FR-005**: Every option, its default, its environment fallback and its precedence MUST be stated in
  the help output and match the README. Source: README:L92-L98, README:L139-L141. State: OPEN until the
  interface contract exists.
- **FR-006**: Command lines that work at `4380f24` MUST keep working or print a migration message.
  Source: constitution principle V. State: applies to this feature's change of command-line library.

**B. Labeled capabilities (README "What It Detects", README:L185-L191)**

- **FR-007**: Size anomalies: flag a trade whose notional is strictly above the configured share
  (default 2%) of usable 24-hour volume observed within 600 seconds. Source: README:L187. INV: FR-09.
  State: delivered, `code:detector/size_anomaly.py:61`, *located*.
- **FR-008**: Niche market context: apply the 1.5x size modifier (or 0.20 base) below $50,000 of 24-hour
  volume, or by category only when no volume was observed. Source: README:L188. INV: FR-11. State:
  delivered, `code:detector/size_anomaly.py:33-45`, *located*.
- **FR-009**: Low-activity proxy wallets: record the observation (transaction count below 5 on trades of
  $1,000 or more) with no score contribution. Source: README:L189. INV: FR-12. State: delivered,
  `code:detector/fresh_wallet.py:30,227-235`, *located*.
- **FR-010**: Funding chains: trace and store funding transfers as research context that never changes
  score, signal count or alert wording. Source: README:L190. INV: FR-13. State: delivered, `code:profiler/funding.py:60,158`, *located*.
- **FR-011**: Backtesting and calibration: labeled Deferred. This feature MUST NOT claim it and MUST
  keep the label. Source: README:L191. INV: FR-33. State: deferred by the README.
- **FR-012**: Risk scoring MUST use the documented weights and decide alerts with an inclusive
  comparison against the alert threshold. Source: README:L193. INV: FR-14. State: delivered, `code:detector/scorer.py:49-51; detector/alert_path.py:109`, *located*.
- **FR-013**: With the default configuration a qualifying trade MUST be able to raise an alert
  [NEEDS CLARIFICATION: the README itself says the default threshold 0.80 is above the highest
  attainable score 0.450 (README:L135, README:L193). Lower the default, or keep it and change what the
  README promises?] Source: README:L3, README:L9. INV: FR-16. State: OPEN.
- **FR-014**: "Detect informed money before the market moves" [NEEDS CLARIFICATION: nothing measures
  lead time over price moves, and the one recorded recall run failed (INV: FR-32). Keep the headline and
  add a measurement, or reword the headline?] Source: README:L3. State: OPEN.

**C. Alerts**

- **FR-015**: Deliver alerts to Discord and Telegram when configured. Source: README:L132-L134,
  README:L233. INV: FR-18. State: delivered (mechanism), `code:alerter/channels/discord.py:43`, *located*.
- **FR-016**: Per-channel deduplication and the ambiguity window MUST behave as documented. Source:
  README:L113-L114. INV: FR-19. State: delivered, `code:alerter/history.py:49,81`, *located*.
- **FR-017**: A dry run MUST process and record assessments, send nothing and write no deduplication
  key. Source: README:L97, README:L112. INV: FR-21. State: delivered, `code:alerter/dispatcher.py:80-135`, *located*.
- **FR-018**: Every alert MUST carry the research-only statement. Source: README:L193, README:L333-L340,
  constitution principle I. State: OPEN; no such text in `code:alerter/`, *verified*.
- **FR-019**: The README sample alert MUST equal the formatter's real output. Source: README:L197-L213.
  INV: FR-23. State: delivered, `code:tests/test_readme_sample.py:27 (repository root)`, *located*.

**D. Configuration**

- **FR-020**: The README MUST document every setting the code reads. Source: README:L118-L141. State:
  OPEN; `DETECTOR_DEDUP_WINDOW_SECONDS` is read (`code:config.py:400-402`) and appears in neither the
  README nor `.env.example`, *verified*.
- **FR-021**: The README's range for the size threshold MUST match the code. Source: README:L137 says
  (0.0, 1.0]. State: OPEN; the code accepts any finite value above 0 (`code:config.py:418-424`),
  *verified*.
- **FR-022**: The configuration check MUST validate settings and print a redacted summary without
  starting the pipeline. Source: README:L83, README:L95. INV: FR-25. State: delivered, `code:__main__.py:299; config_summary.py:11`, *located*.
- **FR-023**: The tool MUST report whether the alert threshold is reachable at startup, in the
  configuration check and in health. Source: README:L193. INV: FR-15. State: delivered, `code:config_summary.py:47; detector/alert_path.py:109`, *located*.
- **FR-024**: Deprecated settings MUST be accepted with a warning and never used. Source: README:L130-L131,
  README:L172-L173. INV: FR-26. State: delivered, `code:config.py:244-317`, *located*.

**E. Acquisition**

- **FR-025**: Acquire public trades by polling without sending a credential. Source: README:L143-L149.
  INV: FR-01. State: delivered, *carried*.
- **FR-026**: The README's description of acquisition MUST match what runs by default. Source:
  README:L149-L165 describes one 10,000-row page and a recovery page at offset 10,000. State: OPEN; the
  default v2 path uses 1,000-row pages (`code:ingestor/v2_page.py:25`), and the 10,000-row constants
  belong to the older path (`code:ingestor/trades_source.py:85-86`), *verified*.
- **FR-027**: Loss of continuity MUST be recorded and visible, never hidden. Source: README:L157-L163.
  INV: FR-04. State: delivered, `code:ingestor/observation_boundary.py:56-58`, *located*.

**F. Operation**

- **FR-028**: Serve liveness, readiness, health and metrics as documented. Source: README:L103-L108.
  INV: FR-28. State: delivered, `code:ingestor/health.py:724-727`, *located*.
- **FR-029**: Stop cleanly on interrupt and terminate signals. Source: README:L236. INV: FR-29. State:
  delivered, `code:shutdown.py:44`, *located*.
- **FR-030**: The shape of the command [NEEDS CLARIFICATION: one command that only runs the pipeline, as
  today, or one command with sub-commands for the things the README shows as separate scripts (service
  check, live smoke check, configuration check)?] Source: README:L70, README:L83-L84, README:L178.

### Non-Functional Requirements

- **NFR-001** (security): Credentials and credential-bearing addresses MUST never appear in logs,
  health output, the configuration check or error messages. Source: README:L107. INV: NFR-08. State:
  delivered, `code:redaction.py:144,310,326`, *located*.
- **NFR-002** (security): The interface the health server listens on MUST be documented or configurable.
  State: OPEN; it binds every interface (`code:ingestor/health.py:746`) and the README does not say so,
  *verified*. INV: NFR-09.
- **NFR-003** (privacy): The README MUST state which data leaves the host in alerts. State: OPEN. INV:
  NFR-10, *carried*.
- **NFR-004** (compatibility): CPython 3.11, 3.12 and 3.13 on the documented platforms. Source:
  README:L15-L22. INV: NFR-14. State: delivered, `code:pyproject.toml:6 (repository root)`, *located*.
- **NFR-005** (reproducibility): Installation from the lock file as documented. Source: README:L41-L45.
  INV: NFR-13. State: delivered, *carried*.
- **NFR-006** (usability): The quick start completes in under five minutes, measured end to end. Source:
  README:L29-L33. State: OPEN; no end-to-end timing is recorded. INV: NFR-19, *carried*.
- **NFR-007** (usability): Default local ports MUST NOT collide. Source: README:L141, README:L294 (both
  8080). State: OPEN. INV: NFR-20.
- **NFR-008** (scope): Read-only research and monitoring; no order placement. Source: README:L333-L340,
  constitution principle I. INV: NFR-21. State: delivered, *carried*.
- **NFR-009** (test isolation): Tests never contact Polymarket, Polygon, Discord or Telegram. Source:
  README:L31-L33, README:L175. INV: NFR-16. State: delivered, `code:scripts/trades_smoke.py:375,406 (repository root)`, *located*.
- **NFR-010** (interface stability): The help output, the README and the interface contract MUST be
  kept identical by an automated check. State: OPEN; new in this feature.

### Key Entities

- **Command**: the installed program name, its options, their defaults, environment fallbacks,
  precedence, output and exit codes.
- **Labeled capability**: a row of the README's "What It Detects" table with its status label.
- **Risk assessment**: the stored record of one evaluated trade, its evidence and its delivery outcome.
- **Alert**: the text sent to a channel, including the research-only statement.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: A person following only the README sees an alert decision for a qualifying fixture trade
  within five minutes of a clean checkout, excluding the first image download.
- **SC-002**: 100% of options shown in the tool's help appear in the README and in the interface
  contract with the same default and meaning, and no option appears in only one of the three.
- **SC-003**: 100% of rows in the README's "What It Detects" table have at least one executable
  acceptance scenario whose observed status equals the row's label.
- **SC-004**: Zero settings are read by the tool without being documented.
- **SC-005**: Every command line that worked at `4380f24` either behaves the same or prints a migration
  message.
- **SC-006**: Every requirement row in this spec is marked *verified* against a named revision before
  planning begins.

## Assumptions

- The command line is a supported product client, not only a worker launcher (Patrick, 2026-12-13).
- "Labeled capabilities" means the README's "What It Detects" table and the headline sentence; a row
  labeled Deferred stays deferred.
- The command-line library changes to absl-py (Patrick, 2026-12-13). That choice belongs in the
  constitution and the plan, not in this spec.
- Slices 001 to 004 keep their own requirement ids; this spec cites them through the README and the
  inventory and does not renumber them.
- No new web interface, no trading, no account creation.
