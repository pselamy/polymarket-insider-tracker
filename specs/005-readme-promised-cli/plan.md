# Implementation Plan: Command Line That Delivers the README's Labeled Capabilities

**Branch**: `005-readme-promised-cli` (planning PR branch `bot/005-plan`) | **Date**: 2026-12-14 | **Spec**: [spec.md](spec.md)

**Input**: Clarified feature specification from `specs/005-readme-promised-cli/spec.md` (owner clarifications recorded 2026-12-13; baseline repository revision `4380f24`).

---

## Summary

Deliver an unambiguous, truthful, fully verified flat command-line product (`polymarket-insider-tracker`, matching `python -m polymarket_insider_tracker`) that satisfies every OPEN functional and non-functional requirement in `spec.md`:

1. Expose the installed console script `polymarket-insider-tracker` via `[project.scripts]` (`FR-055`, `FR-061`) and migrate CLI flag parsing from `argparse` to `absl-py 2.5.1` (`absl.flags` on an isolated `FlagValues` instance, without `absl.app.run` or `absl.logging.use_absl_handler()`) while preserving all five hyphenated flags, `-h`/`--help`, `--version`, exit codes (`0`, `1`, `2`, `130`), centralized log redaction, and `GracefulShutdown` (`FR-056`, `FR-057`, `FR-058`, `FR-061`).
2. Reword the README headline, `pyproject.toml` `project.description`, package docstring, and CLI `--help` description to the exact verified monitoring statement (`FR-001`).
3. Enforce the Data API v2 `{data, pagination}` envelope across **every** accepted HTTP(S) `POLYMARKET_TRADES_URL` (including custom proxies on any path) in both production acquisition and the live smoke check, failing closed with terminal `incompatible-schema` on v1 JSON-array responses without advancing the Redis boundary, while keeping the retired official v1 URL rejected at configuration load (`FR-021`).
4. Add the canonical research-only / non-financial-advice disclaimer to every formatted alert surface (`plain_text`, `discord_embed`, `telegram_markdown`, `body`), co-update the pinned README sample alert and tests without weakening prohibited-term guards, and disclose outbound alert payload fields (`FR-049`, `FR-060`, `NFR-013`).
5. Close every documentation-vs-runtime mismatch: `DETECTOR_DEDUP_WINDOW_SECONDS` (`FR-059`), `DETECTOR_SIZE_VOLUME_THRESHOLD` `> 0.0` range (`FR-030`), dry-run persistence condition (`FR-014`), v2 trade-ingestion page depth / `30/10 s` budget / `taker_only` parameter / at-most-once callback-error semantics (`FR-022`, `FR-033`, `FR-033a`, `FR-033b`, `FR-034`), ERC20 USDC funding-chain wording (`FR-043`), newcomer walkthrough showing the unchanged `0.80` default disclosure plus a `0.40` dry run (`FR-046`), configurable and documented `HEALTH_HOST` (`0.0.0.0` default, `NFR-012`), and non-colliding optional `ADMINER_PORT=8081` (`NFR-014`).
6. Enforce help / README / contract / settings / port parity through ordinary pytest and Hypothesis property-based tests (zero new homemade gate scripts, `NFR-015`) and capture a clean-checkout foundation timing receipt (`< 5 minutes`, `NFR-004`).

---

## Technical Context

**Language/Version**: CPython 3.11, 3.12, and 3.13 (`requires-python = ">=3.11,<3.14"`, syntax baseline 3.11; `pyproject.toml:6`).

**Primary Dependencies**:
- Existing runtime stack (`pyproject.toml:7-20`): `py-clob-client`, `web3`, `httpx`, `redis`, `sqlalchemy[asyncio]`, `psycopg[binary]`, `alembic`, `pydantic`, `pydantic-settings`, `python-dotenv`, `prometheus-client`, `aiohttp`.
- **New runtime dependency**: `absl-py>=2.5.1,<3.0` locked to `absl-py==2.5.1` in `uv.lock` (Apache-2.0, `Requires-Python: >=3.10`, zero transitive dependencies, ships `py.typed`; verified in [research.md](research.md)).
- Existing test/doc tools reused without new dev dependencies (`pyproject.toml:23-57`): `pytest`, `pytest-asyncio`, `hypothesis==6.170.1`, `markdown-it-py==4.2.0`, `fakeredis==2.38.0`, `pyyaml`.

**Storage**: No database schema or Redis key schema changes. Existing PostgreSQL `risk_assessments` (`004.1` evidence envelope) and Redis boundary / dedup / ambiguity keys remain unchanged.

**Testing**: `pytest` + `pytest-asyncio` + `hypothesis` (property-based CLI parsing, precedence, and error invariants) + ordinary drift tests (`tests/test_cli_contract_drift.py`, `tests/test_cli_properties.py`) using `markdown-it-py`. Strict AST policy forbidding `unittest.mock` (`tests/tooling/test_test_quality.py`). No new homemade checker or gate scripts.

**Target Platform**: Ubuntu 24.04 `x86_64` (blocking Linux reference environment) and Apple Silicon macOS `arm64` (advisory CI + local release evidence).

**Project Type**: Installed flat CLI monitoring service (`polymarket-insider-tracker` / `python -m polymarket_insider_tracker`) plus existing repository operational scripts (`scripts/runtime_services.py`, `scripts/trades_smoke.py`, `scripts/verify.py`).

**Performance Goals**:
- `--help` and `--version` execute without loading `.env` or contacting services (`< 200 ms` cold CLI invocation).
- Clean-checkout foundation verification path completes in `< 300 s` (`NFR-004`, excluding initial Postgres/Redis image pull).

**Constraints**:
- Maximum cognitive complexity `<= 5` via `scripts/complexipy_gate.py` across `src tests scripts alembic conftest.py quality` (zero ignores/exclusions).
- Native Ruff cyclomatic complexity `C901 <= 10`.
- Strict `mypy` and strict `pyright` (`enableTypeIgnoreComments = false`), zero new `# type: ignore` or `typings/` bypasses.
- Vulture clean at default confidence with zero baselines/allowlists.
- Black (100 columns) and Ruff lint/import clean.
- Zero external calls to Polymarket, Polygon, Discord, or Telegram in automated tests, `--config-check`, or dry-run mode.
- Centralized `_RedactingLogFilter` on the single stdout `StreamHandler` must remain uninterrupted (`ABSLHandler` never attached).

**Scale/Scope**: Closes all 23 OPEN requirement rows in `specs/005-readme-promised-cli/spec.md` (`FR-001`, `FR-014`, `FR-021`, `FR-030`, `FR-033`, `FR-033a`, `FR-033b`, `FR-034`, `FR-043`, `FR-046`, `FR-049`, `FR-055`–`FR-061`, `NFR-004`, `NFR-012`–`NFR-015`).

---

## Constitution Check

*GATE: Checked before Phase 0 research and re-checked after Phase 1 design.*

| Principle | Assessment | Verdict |
|---|---|---|
| I. Research and Monitoring Only | Strengthens read-only research posture: `FR-001` removes predictive/accusatory claims from headline, metadata, and `--help`; `FR-060` embeds the canonical research-only / non-financial-advice disclaimer inside every alert format (`plain_text`, `discord_embed`, `telegram_markdown`, `body`); zero trading or advice capabilities added. | **Pass** |
| II. Truthful, Source-Grounded Contracts | Reconciles every audited drift between `README.md`, `.env.example`, `--help`, and runtime code (`FR-001`, `FR-014`, `FR-021`, `FR-022`, `FR-030`, `FR-033`/`a`/`b`, `FR-034`, `FR-043`, `FR-046`, `FR-049`, `FR-057`, `FR-059`, `NFR-012`, `NFR-013`, `NFR-015`), and pins `absl-py 2.5.1` behavior to verified source and live probes in [research.md](research.md). | **Pass** |
| III. End-to-End Evidence Over Isolated Coverage | Preserves all existing deterministic end-to-end, HTTP story, and service tests (`tests/stories/test_cli_lifecycle.py`, `tests/integration/test_end_to_end.py`, `tests/integration/test_redis_contract.py`), adds Hypothesis property-based CLI tests and ordinary drift tests, and defines the clean-checkout timing receipt (`NFR-004`). | **Pass** |
| IV. Safe Effects and Durable Research Records | Dry-run safety, non-blocking persistence, and centralized log redaction are preserved untouched. Avoiding `absl.app.run` / `absl.logging.use_absl_handler()` prevents any unredacted `ABSLHandler` window before `configure_logging()` (`NFR-001`). | **Pass** |
| V. Compatibility, Reproducibility, and Reviewability | **Migration paths required and supplied (see explicit statement below).** All supported Python 3.11–3.13 versions, `uv.lock`, Black/Ruff/mypy/Pyright/Vulture/Complexipy gates remain blocking and green with zero suppressions or homemade gate scripts. | **Pass (with required migration paths)** |

### Plain Statement on Principle V Migration Paths and Constitutional Amendment

1. **Migration paths required by Principle V**:
   - **Moving the CLI from `argparse` to `absl-py` (`FR-058`, `FR-061`, owner decision 2026-12-13)** requires a migration path because, even though all five hyphenated CLI flags, `-h`/`--help`, `--version`, and exit codes (`0`, `1`, `2`, `130`) remain compatible, four narrow surfaces change: (a) invalid/unknown flag error prose switches from `argparse` wording (e.g., `"invalid choice"`) to `absl.flags` wording; (b) implicit `argparse` prefix abbreviations (`--dry`, `--conf`) are no longer accepted; (c) invalid flags alongside `--help`/`--version` now fail closed with exit `2`; and (d) the internal `argparse` helper `create_parser() -> argparse.ArgumentParser` in `__main__.py` is replaced by `cli_flags.py` (`parse_cli_flags`, `registered_flag_names`, `render_help_text`). The full compatibility table and migration notes live in [contracts/cli.md §9](contracts/cli.md#9-compatibility-table--principle-v-migration-notes-4380f24--feature-005).
   - **Enforcing the Data API v2 `{data, pagination}` envelope on every accepted custom HTTP(S) `POLYMARKET_TRADES_URL` (`FR-021`, owner clarification 2026-12-13)** is a breaking change for any operator running a private proxy serving the retired v1 JSON-array schema on a non-`/v2/trades` path. The fail-closed `incompatible-schema` behavior (leaving the Redis boundary unadvanced) and upgrade path live in [contracts/trades-url-envelope.md §1.3](contracts/trades-url-envelope.md#13-principle-v-migration-note-custom-v1-proxies) and will be published in `README.md` / `CHANGELOG.md`.
   - **Changing optional Compose `ADMINER_PORT` default from `8080` to `8081` (`NFR-014`)** eliminates the collision with `HEALTH_PORT=8080`. The migration note (use `http://localhost:8081` or override `ADMINER_PORT` in `.env`) lives in [contracts/configuration-and-operations.md §3](contracts/configuration-and-operations.md#3-non-colliding-default-local-ports-nfr-014).
2. **Does the constitution need an amendment?** **No.** Constitution v2.0.0 Principle V (`.specify/memory/constitution.md:54-56`) explicitly permits compatible-breaking changes when an approved specification authorizes the break and supplies a migration path. Clarified `spec.md` (`FR-021`, `FR-058`, `FR-061`, `NFR-014`) provides that authorization, and this plan plus its contracts supply every required migration path. `.specify/memory/constitution.md` is **not** modified.

---

## Project Structure

### Documentation (this feature)

```text
specs/005-readme-promised-cli/
├── spec.md                                     # Clarified specification (input)
├── plan.md                                     # This file
├── research.md                                 # Phase 0: verified absl-py 2.5.1 & open-row findings
├── data-model.md                               # Phase 1: typed CLI/config/alert/lifecycle models
├── quickstart.md                               # Phase 1: validation & newcomer walkthrough guide
├── contracts/
│   ├── cli.md                                  # Complete CLI contract (flags, help, exits, compat)
│   ├── trades-url-envelope.md                  # FR-021 v2-envelope contract & ingestion doc alignment
│   ├── alert-formatting.md                     # FR-060/FR-049 disclaimer, README sample & NFR-013
│   └── configuration-and-operations.md         # FR-059/030/014/046, NFR-004/012/014/015 contracts
├── checklists/
│   └── requirements.md                         # Author-owned spec-quality checklist
└── tasks.md                                    # Phase 2 output (not created in plan step)
```

### Source Code, Configuration & Tests (planned implementation targets)

```text
pyproject.toml                                  # [project.scripts], description (FR-001), absl-py dep
uv.lock                                         # Locked resolution adding absl-py==2.5.1
README.md                                       # Headline, CLI options/exit codes, walkthrough, disclosures
.env.example                                    # DETECTOR_DEDUP_WINDOW_SECONDS, HEALTH_HOST, ADMINER_PORT=8081, range fix
docker-compose.yml                              # ADMINER_PORT default 8080 -> 8081 (NFR-014)
CHANGELOG.md                                    # Principle V migration notes (absl-py, v2 proxy, Adminer port)

src/polymarket_insider_tracker/
├── __init__.py                                 # Truthful module docstring (FR-001)
├── cli_flags.py                                # NEW: isolated absl.flags registry, ParsedCliFlags, render_help_text()
├── __main__.py                                 # Replace argparse with cli_flags, preserve exit/logging/banner/config flows
├── config.py                                   # Add HEALTH_HOST (default 0.0.0.0); fix poll interval description (FR-033a)
├── config_summary.py                           # Surface Health Host alongside Health Port
├── pipeline.py                                 # Pass settings.health_host to HealthMonitor.start_http_server
├── ingestor/
│   ├── acquisition.py                          # Unconditional V2TradesSource for all accepted URLs (FR-021)
│   ├── v2_smoke.py                             # Unconditional V2SmokeSource + V2_PAGE_LIMIT (FR-021)
│   └── health.py                               # start_http_server(port=..., host="0.0.0.0") (NFR-012)
└── alerter/
    └── formatter.py                            # RESEARCH_DISCLAIMER in plain_text, discord_embed, telegram_markdown, body

tests/
├── test_main.py                                # Update TestCreateParser & invalid log-level diagnostic for absl-py; add --nodry-run
├── test_main_edges.py                          # Keep runpy & redaction tests green; add pre-loop KeyboardInterrupt / EPIPE tests
├── test_cli_contract_drift.py                  # NEW: ordinary drift tests (NFR-015, FR-001, FR-030, FR-059, NFR-012..014)
├── test_cli_properties.py                      # NEW: Hypothesis property-based CLI parsing/precedence/error tests
├── test_readme_sample.py                       # Remains green against co-updated README sample alert (FR-049/FR-060)
├── test_config.py                              # Add HEALTH_HOST validation & default tests
├── alerter/test_formatter.py                   # Verify RESEARCH_DISCLAIMER across all 4 surfaces & both verbosities
├── detector/test_capability_consistency.py     # Update backtest/calibrate flag check to cli_flags; strengthen PROHIBITED_TERMS check
├── ingestor/test_v2_smoke.py                   # Update custom-path proxy test to assert V2SmokeSource & incompatible-schema
└── ingestor/test_v2_acquisition.py             # Add custom-path proxy V2TradesSource + v1-array fail-closed test
```

**Structure Decision**: Single-package layout under `src/polymarket_insider_tracker/` matching the existing repository. Isolating `absl.flags` registration, parsing, and fixed-width help rendering into `src/polymarket_insider_tracker/cli_flags.py` keeps `__main__.py` well within `complexipy <= 5`, prevents `runpy.run_module("polymarket_insider_tracker.__main__", run_name="__main__")` from re-defining flags (`tests/test_main_edges.py:166`), and keeps global `absl.flags.FLAGS` completely untouched.

---

## Design by OPEN Requirement ID

Every OPEN row in `specs/005-readme-promised-cli/spec.md` is mapped below to its concrete design, authoritative contract, and verification tests.

### `FR-001` — Truthful Headline and Short Descriptions
- **Design**: Set `README.md:3` to `**Monitor public Polymarket trades for size anomalies, niche-market context, and wallet observations.**`, `pyproject.toml:4` `project.description` to `"Monitor public Polymarket trades for size anomalies, niche-market context, and wallet observations."`, `src/polymarket_insider_tracker/__init__.py:1` to the matching docstring, and `cli_flags.py` `--help` description to the exact same sentence ([contracts/cli.md §3.1](contracts/cli.md#31-literal---help---h-output-stdout-exit-0)).
- **Verification**: `tests/test_cli_contract_drift.py` asserts exact text match across all three surfaces and rejects `"before the market moves"`, `"informed money"`, and `"detect insider"`.

### `FR-014` — Dry-Run Persistence Documentation Nuance
- **Design**: Runtime behavior is unchanged (`alerter/dispatcher.py:206-216`, `pipeline.py:711-721,739-762`). Update `README.md:112` to state that `--dry-run` / `DRY_RUN=true` persists qualifying risk assessments with `delivery_disposition="dry_run"` when `DETECTOR_PERSIST_ASSESSMENTS=true` (the default) and skips persistence when `false`, while always performing zero external notification calls and writing zero Redis dedup/claim keys ([contracts/configuration-and-operations.md §4](contracts/configuration-and-operations.md#4-dry-run-persistence-nuance-fr-014--newcomer-walkthrough-fr-046)).
- **Verification**: Existing channel-scoped dry-run tests (`tests/alerter/test_deduplication.py`, `tests/integration/test_end_to_end.py`) plus README assertion in `tests/test_cli_contract_drift.py`.

### `FR-021` — Custom HTTP(S) `POLYMARKET_TRADES_URL` v2-Envelope Contract
- **Design**: Remove the `path.rstrip("/") == "/v2/trades"` gate in `src/polymarket_insider_tracker/ingestor/acquisition.py:76,85-87,349-378` and `src/polymarket_insider_tracker/ingestor/v2_smoke.py:94-135` so **every** accepted HTTP(S) `POLYMARKET_TRADES_URL` constructs `V2TradesSource` (production) and `(V2SmokeSource, V2_PAGE_LIMIT)` (live smoke). Keep `reject_v1_trades_url` (`endpoints.py:60-68`) unchanged so the retired official v1 route still fails at config validation with its value-free migration message. Remove unreferenced `V2_TRADES_PATH` if unused so Vulture stays clean; `TradesSourceClient` remains used as `V2SmokeSource`'s base class. Document the Principle V migration note in `README.md` and `CHANGELOG.md`. See [contracts/trades-url-envelope.md §1](contracts/trades-url-envelope.md#1-polymarket_trades_url-v2-envelope-contract-fr-021).
- **Verification**: Update `tests/ingestor/test_v2_smoke.py:49-54` to verify custom non-`/v2/trades` paths select `V2SmokeSource` and `V2_PAGE_LIMIT`; add production poller test proving a custom proxy returning a v1 JSON array fails closed with terminal `incompatible-schema`, transitions `IngestionState.FAILED`, and leaves the Redis boundary unadvanced.

### `FR-030` — `DETECTOR_SIZE_VOLUME_THRESHOLD` Range Alignment
- **Design**: Preserve `config.py:418-424` (`gt=0.0`, `allow_inf_nan=False`, ratios `> 1.0` allowed per `tests/test_config.py:690-696`). Update `README.md:137` and `.env.example:51` from `(0.0, 1.0]` to `> 0.0` (finite float, strict `>` comparison). See [contracts/configuration-and-operations.md §1](contracts/configuration-and-operations.md#1-documented-settings-completeness-rule-fr-059--fr-030).
- **Verification**: `tests/test_cli_contract_drift.py` asserts neither `README.md` nor `.env.example` claims `(0.0, 1.0]` for `DETECTOR_SIZE_VOLUME_THRESHOLD`.

### `FR-033`, `FR-033a`, `FR-033b`, `FR-034` (plus `FR-022` note) — Truthful Trade-Ingestion Documentation
- **Design**: Update `README.md:148-167,308-312`, `.env.example:32`, and `config.py:300` to match the verified v2 cursor-walk implementation:
  - Up to `20` cursor pages of `1,000` rows (`20,000` raw observations per cycle; no `offset=10000` recovery page; remove the unsubstantiated "five to seven minutes at observed rates" claim) (`FR-033`, `FR-033b`).
  - Rolling `30`-attempt-starts-per-`10`-seconds `AttemptBudget` (`15%` of `200/10 s`), alongside steady-state single-page rates (`1%` at 5 s default, `5%` at 1 s minimum) (`FR-033`, `FR-033a`).
  - Query parameter spelling `taker_only=false` (`FR-022` alignment with `v2_page.py:98-99`).
  - **At-most-once** delivery oldest first on downstream callback failure (`FR-034`, matching `trade_poller.py:742-780` and `tests/ingestor/test_trade_poller.py:345-365`).
  See [contracts/trades-url-envelope.md §2](contracts/trades-url-envelope.md#2-truthful-trade-ingestion-documentation-alignment-fr-033-fr-033a-fr-033b-fr-034-fr-022).
- **Verification**: Ordinary README text checks in `tests/test_cli_contract_drift.py` (no stale `10,000-row page`, `offset=10000`, `five to seven minutes`, `takerOnly=false`, or `exactly once` ingestion claims).

### `FR-043` — Funding Chains Wording Alignment
- **Design**: Update `README.md:190` from `"Polygon USDC/MATIC transfer tracing"` to `"Polygon ERC20 USDC transfer tracing (bridged USDC.e and native USDC via profiler/funding.py)"`, matching `src/polymarket_insider_tracker/profiler/funding.py:99-101,108-216,311` ([contracts/alert-formatting.md §4](contracts/alert-formatting.md#4-funding-chains-wording-alignment-fr-043)).
- **Verification**: `tests/test_cli_contract_drift.py` verifies `README.md` does not claim MATIC transfer tracing.

### `FR-046` — Default Alert-Path Posture & Newcomer Walkthrough
- **Design**: Preserve `DETECTOR_ALERT_THRESHOLD=0.80`, slice 004 `FR-002`, owner decision `D2 = R0`, the `0.450` ceiling, and all three disclosure surfaces (`--config-check`, startup log, `/health`) completely unchanged. Add the newcomer walkthrough to `README.md` (mirroring [quickstart.md §2–§3](quickstart.md#2-newcomer-walkthrough--default-unreachable-disclosure-fr-046)) demonstrating: (1) default `--config-check` disclosing `Alert Path: unreachable (threshold 0.800, best-case score 0.450, wallet group unqualified_pre_T027)`, and (2) `DETECTOR_ALERT_THRESHOLD=0.40` `--config-check` + `--dry-run` demonstrating `reachable`, persisted `dry_run` assessment, zero sends/dedup writes, and sample alert output.
- **Verification**: Existing slice-004 alert-path tests (`tests/detector/test_alert_path.py`, `tests/detector/test_reachability.py`) plus end-to-end walkthrough verification test using `DETECTOR_ALERT_THRESHOLD=0.40` and `--dry-run`.

### `FR-049` & `FR-060` — Research-Only Statement in Every Formatted Alert & Sample Co-Update
- **Design**: Define `RESEARCH_DISCLAIMER = "Heuristic research signals are evidence for investigation, not proof of illegal activity or financial advice."` in `src/polymarket_insider_tracker/alerter/formatter.py` and render it in `plain_text`, `discord_embed["footer"]["text"]`, `telegram_markdown` (MarkdownV2-escaped italic), and `body` across both `"compact"` and `"detailed"` verbosity modes. Update `README.md:199-213` sample alert block in the same commit so `tests/test_readme_sample.py` stays green. Strengthen `tests/detector/test_capability_consistency.py:817-832` so it asserts `RESEARCH_DISCLAIMER` is present on every surface AND asserts zero `PROHIBITED_TERMS` appear outside the exact disclaimer text. See [contracts/alert-formatting.md §1–§2](contracts/alert-formatting.md#1-canonical-research-only-disclaimer-fr-060).
- **Verification**: `tests/test_readme_sample.py`, `tests/alerter/test_formatter.py` (all 4 surfaces × both verbosities), and strengthened `tests/detector/test_capability_consistency.py`.

### `FR-055`, `FR-056`, `FR-057`, `FR-058`, `FR-061` — Installed Flat CLI on `absl-py`
- **Design**:
  - Add `[project.scripts]` entry `polymarket-insider-tracker = "polymarket_insider_tracker.__main__:main"` and `"absl-py>=2.5.1,<3.0"` in `pyproject.toml`, locked to `absl-py==2.5.1` in `uv.lock`.
  - Create `src/polymarket_insider_tracker/cli_flags.py` defining an isolated `FlagValues` template (`copy.deepcopy(flags.FLAGS)` + `remove_flag_values(list(fv))`, verified `0` errors under `mypy --strict` and `pyright` strict in [research.md §1](research.md#1-proposed-absl-py-dependency--metadata)), registering ONLY the 6 supported flags (`-h`/`--help`, `--version`, `--config-check`, `--log-level`, `--dry-run`, `--health-port`), and exposing:
    - `ParsedCliFlags` (frozen dataclass),
    - `parse_cli_flags(argv: Sequence[str]) -> ParsedCliFlags` (deep-copies template per call, runs `FlagValues.__call__`, catches `(flags.Error, ValueError)`, rejects unexpected positional arguments, raises a typed `CliUsageError` carrying the safe message),
    - `registered_flag_names() -> frozenset[str]`,
    - `render_help_text() -> str` (returns the exact fixed-width literal block in [contracts/cli.md §3.1](contracts/cli.md#31-literal---help---h-output-stdout-exit-0)).
  - Update `src/polymarket_insider_tracker/__main__.py`:
    - `main(argv: Sequence[str] | None = None) -> NoReturn` uses `parse_cli_flags(sys.argv[1:] if argv is None else argv)`.
    - On `CliUsageError`: writes `polymarket-insider-tracker: error: <msg>\nRun 'polymarket-insider-tracker --help' for usage.\n` to `sys.stderr`, exits `EXIT_CONFIG_ERROR` (`2`).
    - If `parsed.help`: writes `render_help_text()` to `sys.stdout` (suppressing `BrokenPipeError`), exits `EXIT_SUCCESS` (`0`).
    - If `parsed.version`: writes `f"{PROG_NAME} {APP_VERSION}\n"` to `sys.stdout` (suppressing `BrokenPipeError`), exits `EXIT_SUCCESS` (`0`).
    - Calls `validate_config(health_port=parsed.health_port)` (preserving exact out-of-range `health_port` error message and exit `2`), `apply_cli_overrides(settings, parsed)` (applying `dry_run` when `parsed.dry_run is not None`, enabling `--nodry-run` to override `DRY_RUN=true`, and `log_level` when `parsed.log_level is not None`), `configure_logging(settings.log_level)`, `print_banner()`, then `--config-check` or `asyncio.run(run_pipeline(...))` wrapped with `except KeyboardInterrupt: sys.exit(EXIT_INTERRUPTED)`.
  - Never import `absl.app` or `absl.logging`, guaranteeing zero `ABSLHandler` interference (`NFR-001`) and zero exposure of `absl.app`/`absl.logging` flags (`--pdb`, `--verbosity`, `--logtostderr`, etc.).
  - Document complete options, defaults, env fallbacks, precedence, and exit codes (`0`, `1`, `2`, `130`, `143`) in `--help`, `README.md`, and [contracts/cli.md](contracts/cli.md).
- **Verification**: Updated `tests/test_main.py`, `tests/test_main_edges.py`, `tests/stories/test_cli_lifecycle.py`, `tests/detector/test_capability_consistency.py`, plus new `tests/test_cli_contract_drift.py` and `tests/test_cli_properties.py` (Hypothesis), plus subprocess smoke of both `polymarket-insider-tracker` and `python -m polymarket_insider_tracker`.

### `FR-059` — Every Runtime Configuration Key Documented
- **Design**: Add `DETECTOR_DEDUP_WINDOW_SECONDS` (`3600`, `>= 0`) and `HEALTH_HOST` (`0.0.0.0`) to `README.md`'s Environment Variables table and `.env.example`, and add the `POLYMARKET_API_KEY` deprecation comment to `.env.example`. See [contracts/configuration-and-operations.md §1](contracts/configuration-and-operations.md#1-documented-settings-completeness-rule-fr-059--fr-030).
- **Verification**: `tests/test_cli_contract_drift.py` reflects over every `BaseSettings` field alias in `config.py` and asserts 100% coverage in both `README.md` and `.env.example`.

### `NFR-004` — Foundation Quick-Start Duration Under 5 Minutes
- **Design**: Execute and record the clean-checkout timing protocol ([contracts/configuration-and-operations.md §5](contracts/configuration-and-operations.md#5-clean-checkout-foundation-quick-start-timing-protocol-nfr-004)) during implementation/convergence into `specs/005-readme-promised-cli/evidence/verification.md`, proving `< 300 s` end-to-end with zero external network contacts.

### `NFR-012` — Health Server Bind Interface Configurability & Security Disclosure
- **Design**: Add optional `HEALTH_HOST` (`Settings.health_host`, default `"0.0.0.0"`, non-blank validator) in `config.py`, accept optional `host: str = "0.0.0.0"` in `HealthMonitor.start_http_server` (`ingestor/health.py:730-750`), pass `host=self._settings.health_host` from `Pipeline._start_health_server` (`pipeline.py:412`), include `Health Host` in `config_summary.py`, and explicitly document the unauthenticated `0.0.0.0` default and `HEALTH_HOST=127.0.0.1` hardening option in `README.md`. See [contracts/configuration-and-operations.md §2](contracts/configuration-and-operations.md#2-health-http-server-bind-address--security-disclosure-nfr-012).
- **Verification**: Unit tests in `tests/test_config.py` and `tests/ingestor/test_health_server.py` (binding `127.0.0.1` and default `0.0.0.0`, rejecting blank host), plus README check in `tests/test_cli_contract_drift.py`.

### `NFR-013` — Outbound Alert Payload Disclosure
- **Design**: Add the explicit "Outbound Alert Data" disclosure table to `README.md` enumerating every field sent to Discord/Telegram and every sensitive/enrichment class never sent ([contracts/alert-formatting.md §3](contracts/alert-formatting.md#3-outbound-alert-payload-disclosure-nfr-013)).
- **Verification**: `tests/test_cli_contract_drift.py` verifies presence of the outbound payload disclosure and key field mentions in `README.md`.

### `NFR-014` — Non-Colliding Default Local Ports
- **Design**: Keep `HEALTH_PORT=8080` unchanged; change optional Compose `ADMINER_PORT` default from `8080` to `8081` in `docker-compose.yml:42`, `.env.example:17`, and `README.md:294`, with Principle V migration note ([contracts/configuration-and-operations.md §3](contracts/configuration-and-operations.md#3-non-colliding-default-local-ports-nfr-014)).
- **Verification**: `tests/test_cli_contract_drift.py` parses all five default ports across `config.py`, `docker-compose.yml`, `.env.example`, and `README.md`, asserting agreement and pairwise uniqueness.

### `NFR-015` — Automated Help / README / Contract Drift Check
- **Design**: Ordinary pytest tests in `tests/test_cli_contract_drift.py` (using `markdown-it-py`) and property-based tests in `tests/test_cli_properties.py` (using `hypothesis`), automatically run under `scripts/verify.py --profile compatibility` and CI. Zero new homemade checker or gate scripts ([contracts/configuration-and-operations.md §6](contracts/configuration-and-operations.md#6-automated-help--readme--contract-drift-check-nfr-015)).

---

## Complexity Tracking & Technical Risks

No constitutional violations exist. Key technical risks identified in [research.md](research.md) and their planned mitigations:

| Risk / Constraint | Root Cause (Verified) | Mitigation in This Plan |
|---|---|---|
| `mypy --strict` rejects `flags.FlagValues()` with `[no-untyped-call]` | `absl/flags/_flagvalues.py:111` omits `-> None` on `__init__` in `absl-py 2.5.1`. | Create the isolated template once via `copy.deepcopy(flags.FLAGS)` + `remove_flag_values(list(fv))` and read values strictly via `FlagHolder[T].value`; verified `0` errors in both `mypy --strict` and `pyright` strict. |
| `--no<bool>=<value>` raises raw `ValueError`, not `flags.Error` | `absl/flags/_flagvalues.py:861-862` raises `ValueError`. | Catch `(flags.Error, ValueError)` in `parse_cli_flags()` and map to `CliUsageError` → `stderr`, exit `2`. |
| `complexipy <= 5` cognitive complexity gate across all files | Adding CLI flag parsing + dispatch inside `__main__.py` could exceed complexity 5 if combined in one function. | Place flag registration, parsing, and help rendering in `cli_flags.py` as small single-purpose functions (`<= 3` cognitive complexity each). |
| `absl-py 2.5.1` on CPython 3.12 and 3.13 | Probes executed locally on CPython 3.11; 3.12/3.13 attested by `METADATA` classifiers. | Verified during implementation by running `scripts/verify.py --profile compatibility` across 3.11, 3.12, and 3.13 in CI. |
| Existing story gate `CLI-06.AC-1` expects `"Port must be between 1 and 65535, got 70000"` | `tests/stories/test_cli_lifecycle.py:243-251` and `tests/test_main.py:337-349`. | Register `DEFINE_integer("health-port", None, ...)` without absl bounds and preserve `validate_config(health_port=...)` as the range validator. |
| `PROHIBITED_TERMS` substring check collides with negated disclaimer words | `tests/detector/test_capability_consistency.py:63-69,817-832`. | Strengthen test to assert `RESEARCH_DISCLAIMER` presence on all surfaces, then verify zero `PROHIBITED_TERMS` remain outside the exact disclaimer text. |
