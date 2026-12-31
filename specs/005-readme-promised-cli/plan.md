# Implementation Plan: Command Line That Delivers the README's Labeled Capabilities

**Branch**: `005-readme-promised-cli` (planning PR branch `bot/005-plan`) | **Date**: 2026-12-14 | **Spec**: [spec.md](spec.md)

**Input**: Clarified and owner-approved feature specification from `specs/005-readme-promised-cli/spec.md` (owner clarifications recorded 2026-12-13, `PIT-DEC-004`, `PIT-DEC-005`, `PIT-DEC-006`; owner Principle V CLI compatibility decisions recorded 2026-12-14, `PIT-DEC-007`; at-most-once callback documentation decision `PIT-DEC-008`; baseline repository revision `4380f24`).

---

**2026-12-18 amendment (PIT-DEC-032, #330):** The deduplication window now requires a positive integer; zero is rejected at configuration load. Historical `ge=0` descriptions below describe the earlier baseline and are superseded by the [configuration contract](contracts/configuration-and-operations.md).

## Summary

Deliver an unambiguous, truthful, fully verified flat command-line product (`polymarket-insider-tracker`, matching `python -m polymarket_insider_tracker`) that closes all **23 OPEN** functional and non-functional requirement rows in `spec.md` (matching [checklists/requirements.md](checklists/requirements.md)) plus the mandatory co-update to delivered row `FR-049` (and `FR-022` spelling alignment):

1. Expose the installed console script `polymarket-insider-tracker` via `[project.scripts]` (`FR-055`, `FR-061`), declare the MIT license in `pyproject.toml` `[project]` package metadata (`FR-054`, `PIT-NFR-024`, scheduled alongside the console script in `#285`), and migrate CLI flag parsing completely from `argparse` to pinned `absl-py==2.5.1` (`absl.flags` on an isolated `FlagValues` instance, without `absl.app.run`, `absl.logging.use_absl_handler()`, or any `argparse` compatibility shim or second parser). Close 100% of routes to `--flagfile` and `--undefok` by neutralizing them in Stage 1 before `absl.flags` parses (zero files ever opened or read under any invocation, while preserving eager `--help`/`-h` and `--version` exit-`0` behavior when paired with `--flagfile`/`--undefok`); reject undocumented `argparse` prefix abbreviations (`--dry`, `--conf`, `--he`, etc.) as unknown flags (`#1`, break approved); preserve eager left-to-right `--help`/`--version` ordering (`#2`, preserved); replace `create_parser()` and `argparse.Namespace`-based `apply_cli_overrides()` with the `cli_flags` API (`parse_cli_flags`, `ParsedCliFlags`, `registered_flag_names`, `apply_cli_overrides(settings, parsed)`) with zero `import argparse` in `__main__.py` (`#3`/`#4`, breaks approved); preserve exact Python `int()` base-10 integer rules on `--health-port` (matching `argparse` `type=int` at `__main__.py:99`) and today's unchanged out-of-range `--health-port` configuration message (`#5`, preserved); guarantee 100% value-free parser/flag/positional diagnostics; apply CLI overrides before `Settings` validation so valid flags override invalid environment/`.env` values; and preserve `GracefulShutdown` and centralized log redaction (`FR-056`, `FR-057`, `FR-058`, `FR-061`).
2. Reword the README headline, `pyproject.toml` `project.description`, package docstring, and CLI `--help` description to the exact verified monitoring statement (`FR-001`).
3. Enforce the Data API v2 `{data, pagination}` envelope across **every** accepted HTTP(S) `POLYMARKET_TRADES_URL` (including custom proxies on any path) in both production acquisition and the live smoke check, failing closed with terminal `incompatible-schema` on v1 JSON-array responses without advancing the Redis boundary, while keeping the retired official v1 URL rejected at configuration load (`FR-021`).
4. Add the canonical research-only / non-financial-advice disclaimer to every formatted alert surface (`plain_text`, `discord_embed`, `telegram_markdown`, `body`), co-update the pinned README sample alert and tests without weakening prohibited-term guards, and disclose outbound alert payload fields (`FR-049` co-update, `FR-060`, `NFR-013`).
5. Close every documentation-vs-runtime mismatch: `DETECTOR_DEDUP_WINDOW_SECONDS` (`FR-059`), `DETECTOR_SIZE_VOLUME_THRESHOLD` `> 0.0` range (`FR-030`), dry-run persistence condition (`FR-014`), v2 trade-ingestion page depth / `30/10 s` budget / `taker_only` parameter / at-most-once callback-error semantics (`FR-022`, `FR-033`, `FR-033a`, `FR-033b`, `FR-034`), ERC20 USDC funding-chain wording (`FR-043`), newcomer walkthrough showing the unchanged `0.80` default disclosure plus a deterministic `0.40` dry-run walkthrough test (`FR-046`), configurable and documented `HEALTH_HOST` (`0.0.0.0` default, `NFR-012`), and non-colliding optional `ADMINER_PORT=8081` (`NFR-014`).
6. Enforce exact-byte help / version / banner parity and README / contract / settings / exit-code / port parity through ordinary pytest and Hypothesis property-based tests (zero new homemade gate scripts, `NFR-015`) and capture a clean-checkout foundation timing receipt (`< 5 minutes`, `NFR-004`).

---

## Technical Context

**Language/Version**: CPython 3.11, 3.12, and 3.13 (`requires-python = ">=3.11,<3.14"`, syntax baseline 3.11; `pyproject.toml:6`).

**Primary Dependencies**:
- Existing runtime stack (`pyproject.toml:7-20`): `py-clob-client`, `web3`, `httpx`, `redis`, `sqlalchemy[asyncio]`, `psycopg[binary]`, `alembic`, `pydantic`, `pydantic-settings`, `python-dotenv`, `prometheus-client`, `aiohttp`.
- **New runtime dependency**: **`absl-py==2.5.1`** pinned explicitly in both `pyproject.toml` `[project].dependencies` and `uv.lock` (Apache-2.0, `Requires-Python: >=3.10`, zero transitive dependencies, ships `py.typed`; verified in [research.md §1](research.md#1-proposed-absl-py-dependency-exact-pinning--strict-typing)). Exact pinning prevents downstream resolvers from installing an unverified `2.x` minor version whose internal `FlagValues` parsing paths or directives differ from those audited in `research.md`.
- Existing test/doc tools reused without new dev dependencies (`pyproject.toml:23-57`): `pytest`, `pytest-asyncio`, `hypothesis==6.170.1`, `markdown-it-py==4.2.0`, `fakeredis==2.38.0`, `pyyaml`.

**Storage**: No database schema or Redis key schema changes. Existing PostgreSQL `risk_assessments` (`004.1` evidence envelope) and Redis boundary / dedup / ambiguity keys remain unchanged.

**Testing**: `pytest` + `pytest-asyncio` + `hypothesis` (property-based CLI parsing, unconditional precedence, value-free secret non-echo, and error invariants) + ordinary byte-level drift tests (`tests/test_cli_contract_drift.py`, `tests/test_cli_properties.py`) + deterministic newcomer walkthrough test (`tests/integration/test_newcomer_walkthrough.py`). Strict AST policy forbidding `unittest.mock` (`tests/tooling/test_test_quality.py`). No new homemade checker or gate scripts.

**Target Platform**: Ubuntu 24.04 `x86_64` (blocking Linux reference environment) and Apple Silicon macOS `arm64` (local release evidence; advisory CI removed by owner decision in issue #324).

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
- Centralized `_RedactingLogFilter` on the single stdout `StreamHandler` must remain uninterrupted (`ABSLHandler` never attached), and all CLI parser/flag/positional errors must be 100% value-free (while the unchanged out-of-range `--health-port` configuration message echoes `<N>` per owner decision `#5`, 2026-12-14, `PIT-DEC-007`).

**Scale/Scope**: Closes all **23 OPEN** requirement rows in `specs/005-readme-promised-cli/spec.md` (18 FR + 5 NFR, matching `checklists/requirements.md:80-90`: `FR-001`, `FR-014`, `FR-021`, `FR-030`, `FR-033`, `FR-033a`, `FR-033b`, `FR-034`, `FR-043`, `FR-046`, `FR-054` [split state: `pyproject.toml` MIT `license` metadata, `PIT-NFR-024`], `FR-055`–`FR-061`, `NFR-004`, `NFR-012`–`NFR-015`), **plus** the mandatory co-update to delivered row `FR-049` (required when `FR-060` lands, `spec.md:922-931`) and the `FR-022` `taker_only=false` spelling alignment.

---

## Constitution Check

*GATE: Checked against Constitution **v2.1.0** (`.specify/memory/constitution.md`, amended 2026-12-14 per `PIT-DEC-013`) before Phase 0 research and re-checked after Phase 1 design.*

| Principle / Standing Rule (Constitution v2.1.0) | Assessment | Verdict |
|---|---|---|
| I. Research and Monitoring Only (`.specify/memory/constitution.md:44-50`) | Strengthens read-only research posture: `FR-001` (`PIT-DEC-006`) removes predictive/accusatory claims from headline, metadata, and `--help`; `FR-060` embeds the canonical research-only / non-financial-advice disclaimer inside every alert format (`plain_text`, `discord_embed`, `telegram_markdown`, `body`); zero trading or advice capabilities added. | **Pass** |
| II. Truthful, Source-Grounded Contracts (`.specify/memory/constitution.md:52-58`) | Reconciles every audited drift between `README.md`, `.env.example`, `--help`, and runtime code (`FR-001`, `FR-014`, `FR-021`, `FR-022`, `FR-030`, `FR-033`/`a`/`b`, `FR-034` per `PIT-DEC-008`, `FR-043`, `FR-046`, `FR-049`, `FR-057`, `FR-059`, `NFR-012`, `NFR-013`, `NFR-015`), and verifies every `absl-py==2.5.1` claim with reproducible probes in [research.md](research.md). | **Pass** |
| III. End-to-End Evidence Over Isolated Coverage (`.specify/memory/constitution.md:60-66`) | Preserves all existing deterministic end-to-end, HTTP story, and service tests (`tests/stories/test_cli_lifecycle.py`, `tests/integration/test_end_to_end.py`, `tests/integration/test_redis_contract.py`), adds `tests/integration/test_newcomer_walkthrough.py`, Hypothesis CLI tests, and ordinary byte-level drift tests, and defines the clean-checkout timing receipt (`NFR-004`). | **Pass** |
| IV. Safe Effects and Durable Research Records (`.specify/memory/constitution.md:68-74`) | Dry-run safety, non-blocking persistence, value-free CLI diagnostics, and centralized log redaction are enforced. Avoiding `absl.app.run` / `absl.logging.use_absl_handler()` prevents any unredacted `ABSLHandler` window before `configure_logging()` (`NFR-001`), and neutralizing `--flagfile` in Stage 1 before `absl.flags` parses prevents unrequested file reads under every invocation (including paired with eager `--help`/`--version`). | **Pass** |
| V. Compatibility, Reproducibility, and Reviewability (`.specify/memory/constitution.md:76-82`) | **All breaking changes (`FR-021` custom v1 proxies per `PIT-DEC-006`, `NFR-014` Adminer port `8081`, and `FR-058`/`FR-061` CLI breaks `#1`, `#3`, and `#4` per `PIT-DEC-007`) are explicitly authorized by `spec.md` (owner decisions 2026-12-13 `PIT-DEC-004`/`PIT-DEC-006` and 2026-12-14 `PIT-DEC-007`) with documented migration paths; `#2` (including eager `--help`/`--version` alongside `--flagfile`/`--undefok`) and `#5` are explicitly preserved.** All supported Python 3.11–3.13 versions, `uv.lock`, and quality gates remain blocking and green with zero suppressions. | **Pass** |
| Product & Operational Boundaries — `absl-py` CLI (`.specify/memory/constitution.md:98-100`, `PIT-DEC-004`, `PIT-DEC-006`, `PIT-DEC-007`) | Migrates the CLI completely from `argparse` to pinned `absl-py==2.5.1` (`absl.flags` on an isolated `FlagValues` instance in `src/polymarket_insider_tracker/cli_flags.py`), removing `create_parser()` and `import argparse` from `__main__.py` with zero `argparse` compatibility shim, preserving flat hyphenated flags, and documenting all Principle V migration notes ([contracts/cli.md §8–§9](contracts/cli.md#8-abseil-flags--directives--zero-reachable-unsupported-surfaces)). | **Pass** |
| Quality Gate Rule 10 — No bespoke ratchet or checker scripts (`.specify/memory/constitution.md:130-136`, `PIT-DEC-003`, `PIT-DEC-015`) | Adds **zero** new scripts under `scripts/` or `quality/`, adds zero bespoke counting/baselining/ratchet logic to `scripts/_verify_policy.py` or `scripts/verify.py`, and enforces all help/README/contract/settings/port parity and CLI invariants via ordinary `pytest` and `hypothesis` tests (`tests/test_cli_contract_drift.py`, `tests/test_cli_properties.py`) alongside existing standard tools (`ruff`, `black`, `mypy`, `pyright`, `vulture`, `complexipy`) configured at target values ([contracts/configuration-and-operations.md §6](contracts/configuration-and-operations.md#6-automated-help--readme--contract-drift-check-nfr-015)). | **Pass** |
| Quality Gate Rule 11 — Issue `#240` test standard (`.specify/memory/constitution.md:137-140`, `PIT-DEC-013`) | All new and migrated Feature 005 tests follow **arrange-act-assert** with **one assertion per test case** (multi-check workflows such as the `FR-046` newcomer walkthrough and `NFR-015` drift checks decompose into focused single-assertion test cases sharing fixtures/helpers during task breakdown and implementation); **property-based tests** using `hypothesis` (`tests/test_cli_properties.py`) verify CLI precedence, `int()` port parity, out-of-range diagnostics, fail-closed syntax/Abseil invariants, eager help/version ordering, and secret non-echo; **mutation testing** (governed by `#240` and `PIT-DEC-015`) verifies test effectiveness on the new/changed CLI modules (`cli_flags.py` and `__main__.py` CLI paths); and **zero existing tests are weakened or deleted** (`contracts/cli.md §8.3`, `contracts/alert-formatting.md §1`). | **Pass** |

### Plain Statement on Principle V Migration Paths and Constitutional Amendment

1. **Breaking changes explicitly authorized by `spec.md` (all with migration paths supplied)**:
   - **Enforcing the Data API v2 `{data, pagination}` envelope on every accepted custom HTTP(S) `POLYMARKET_TRADES_URL` (`FR-021`, owner clarification 2026-12-13, `PIT-DEC-006`, `spec.md:44`)**: Breaking change for private proxies serving the retired v1 JSON-array schema on non-`/v2/trades` paths. Fail-closed `incompatible-schema` behavior and upgrade path live in [contracts/trades-url-envelope.md §1.3](contracts/trades-url-envelope.md#13-principle-v-migration-note-custom-v1-proxies) and will be published in `README.md` and `CHANGELOG.md`.
   - **Moving CLI flag parsing from `argparse` to `absl-py` (`FR-061`, owner decision 2026-12-13, `PIT-DEC-004`, `PIT-DEC-006`) and updating `--help` prose (`FR-001`, `FR-056`, `FR-057`)**: Changes CLI usage error wording to fixed value-free diagnostics (preventing secret echo) and updates `--help` prose to match verified capabilities. Migration notes live in [contracts/cli.md §9](contracts/cli.md#9-compatibility-table--principle-v-migration-notes-4380f24--feature-005).
   - **Rejecting `argparse` prefix abbreviations (`#1`, owner decision 2026-12-14, `PIT-DEC-007`, `spec.md` `FR-058`/`FR-061`)**: Abbreviated long flags (`--dry`, `--conf`, `--ver`, `--log`, `--hea`, `--hel`, `--he`, `--h`) in standalone pre-`--` flag position now fail as unknown flags (exit `2`, value-free Class 3) when no eager `--help`/`-h` or `--version` fires, no Stage 2 step 1 known-flag parse error (Classes 4–8, earlier or later in the pre-`--` slice) takes precedence, and no standalone pre-`--` banned directive (`--flagfile`/`--undefok`, Classes 1–2) is present (`contracts/cli.md §2.3`). Migration path (switch to full canonical flag names or `-h`) is documented in [contracts/cli.md §9](contracts/cli.md#9-compatibility-table--principle-v-migration-notes-4380f24--feature-005) and will be published in `README.md` and `CHANGELOG.md`.
   - **Removing `create_parser()` / `import argparse` and replacing `apply_cli_overrides(settings, args: argparse.Namespace)` with the `cli_flags` API (`#3` & `#4`, owner decision 2026-12-14, `PIT-DEC-007`, `spec.md` `FR-058`/`FR-061`)**: `create_parser()` is removed completely (making `#4` moot with zero `argparse` compatibility shim and zero second parser), and callers migrate to `parse_cli_flags`, `ParsedCliFlags` (`dry_run: bool | None = None`), `registered_flag_names`, and `apply_cli_overrides(settings, parsed: ParsedCliFlags)`. Migration notes and non-weakening in-repo test migration plans (`tests/test_main.py`, `tests/detector/test_capability_consistency.py`) live in [contracts/cli.md §8 & §9](contracts/cli.md#9-compatibility-table--principle-v-migration-notes-4380f24--feature-005) and will be published in `README.md` and `CHANGELOG.md`.
   - **Changing optional Compose `ADMINER_PORT` default from `8080` to `8081` (`NFR-014`)**: Eliminates the collision with `HEALTH_PORT=8080`; migration note lives in [contracts/configuration-and-operations.md §3](contracts/configuration-and-operations.md#3-non-colliding-default-local-ports-nfr-014).
2. **Behaviors explicitly preserved per owner decision (2026-12-14, `PIT-DEC-007`)**:
   - **`#2` Eager left-to-right `--help` / `--version` ordering** and interaction with deferred unknown flags, neutralized `--flagfile`/`--undefok` directives (zero file opens), and positionals (`spec.md` `FR-058`/`FR-061`, [contracts/cli.md §2.3 & §9](contracts/cli.md#23-exact-syntax-edge-cases--multi-error-selection-rules)).
   - **`#5` Out-of-range `--health-port` diagnostic text** (`health_port: Port must be between 1 and 65535, got <N>`, exit `2`), keeping pinned tests `tests/stories/test_cli_lifecycle.py:243-251` (`CLI-06.AC-1`) and `tests/test_main.py:337-349` completely intact.
3. **Does the constitution need an amendment?** **No.** Constitution **v2.1.0** Principle V (`.specify/memory/constitution.md:76-82`) permits breaking changes when an approved specification authorizes the break and supplies a migration path, and Constitution v2.1.0 already codifies `absl-py` for the CLI (`.specify/memory/constitution.md:98-100`, `PIT-DEC-013`), the ban on bespoke ratchet/checker scripts (`:130-136`), and the `#240` test standard (`:137-140`). Every breaking change in feature 005 is explicitly authorized in `spec.md` with a documented migration path. `.specify/memory/constitution.md` is **not** modified.

---

## Owner Decision Record — CLI Compatibility & Diagnostics

Recorded **2026-12-14** (`PIT-DEC-007`, codified in `spec.md` Clarifications, `FR-058`, and `FR-061`) under Constitution Principle V:

### #1 — `argparse` Prefix Abbreviations (`--dry`, `--conf`, `--ver`, `--log`, `--hea`, `--hel`, `--he`, `--h`)

- **Decision**: **BREAK APPROVED** (2026-12-14, `PIT-DEC-007`; authorized in `spec.md` `FR-058`, `FR-061`).
- **Chosen design**: Do not expand flag prefixes. Stock `absl.flags` rejects `--dry`, `--conf`, `--ver`, `--log`, `--hea`, `--hel`, `--he`, etc. as unknown flags, and Stage 1 maps `--h` / `--h=...` (which `absl.flags` would otherwise match against `short_name="h"`) to an unmatchable unknown-flag sentinel. Per [contracts/cli.md §2.3](contracts/cli.md#23-exact-syntax-edge-cases--multi-error-selection-rules), in standalone pre-`--` flag position, abbreviated long flags fail closed with the fixed value-free Class 3 unknown-flag message on `stderr`, empty `stdout`, and exit `2` when no eager `--help`/`-h` or `--version` fires (`#2`), no Stage 2 step 1 known-flag parse error (Classes 4–8, earlier or later in the pre-`--` slice, e.g. `--he --log-level INVALID` or `--log-level INVALID --he`) takes precedence, and no standalone pre-`--` banned directive (`--flagfile`/`--undefok`, Classes 1–2) is present (higher-precedence Stage 2 known-flag or banned-directive errors report their own exit-`2` diagnostic first; when paired with an eager `--help`/`-h` or `--version` that fires, abbreviated flags are deferred as unknown flags per `#2`). The "ambiguous prefix" error class is removed entirely.
- **Migration note**: Scripts and operators relying on undocumented `argparse` prefix abbreviations must pass full canonical flag names (`--dry-run`, `--config-check`, `--version`, `--log-level`, `--health-port`, `--help`, or `-h`).
- **Alternative not taken**: Pre-parse prefix expansion plus a separate ambiguous-prefix error class (`--h`/`--he`).

### #2 — `--help` / `--version` Eager Left-to-Right Ordering and Interaction with Invalid Arguments

- **Decision**: **PRESERVED — keep today's behavior** (2026-12-14, `PIT-DEC-007`; codified in `spec.md` `FR-058`, `FR-061`).
- **Chosen design**: Register `-h`/`--help` and `--version` on the isolated `FlagValues` instance via `flags.Flag(_EagerBoolParser(_EarlyHelp/_EarlyVersion), flags.ArgumentSerializer(), ..., boolean=True)` (verified `0` errors in `mypy --strict` and `pyright 1.1.411` in [research.md §1 & §3](research.md#1-proposed-absl-py-dependency-exact-pinning--strict-typing)). When parsed as `True`, `_EagerBoolParser.parse()` raises a private internal signal exception caught inside `parse_cli_flags()` (zero I/O or `sys.exit` inside `parse()`), returning `ParsedCliFlags(help=True)` or `ParsedCliFlags(version=True)`. Stage 1 splits at `--` and neutralizes every pre-`--` `--flagfile`/`-flagfile`/`--undefok`/`-undefok` token into an internal sentinel before `FlagValues.__call__` runs (so **no file is ever opened or read** and `undefok` can never suppress unknown flags). Because `FlagValues._parse_args` (`absl/flags/_flagvalues.py:803-913`) parses known flags left-to-right while deferring unknown flags (`:894`) and positionals (`:814-816`), `--version --help` prints version (exit `0`), `--help --version` prints help (exit `0`), `--help`/`-h`/`--version` paired with `--flagfile`/`--undefok` (before or after, e.g. `--help --flagfile=x`, `--flagfile=x --help`, `--version --flagfile=x`, `--flagfile=x --version`, `--help --undefok=foo`, `--help -- --flagfile=x`), unknown flags, positionals, or trailing `--` (including `--help --log-level --`) prints help/version and exits `0` with zero files opened, and earlier invalid known-flag values (`--log-level INVALID --help`, `--flagfile=x --log-level INVALID --help`, `--log-level --flagfile=x --help`, `--log-level --help`, `--health-port --version`, `--nodry-run=true --help`), `--log-level -- --help` (Class 4 via Stage 1's unconditional `--` split), `--flagfile=x -- --help` (Class 1), and `-- --help` / `-- --flagfile=x --help` (Class 10) exit `2` with zero files opened. Because `#1` removed prefix abbreviations, `--he` and `--h` are now ordinary unknown flags deferred by `_parse_args`, so `--he --help`, `--help --he`, `--h --help`, and `--help --h` print help and exit `0` (verified in [research.md §6](research.md#6-providing---version--eager-helpversion-ordering-without-abbreviations)).
- **Alternative not taken**: Fail-closed post-parse help/version with fixed `--help`-over-`--version` precedence.

### #3 — Python Helper API `create_parser()` / `apply_cli_overrides()` and Parser Defaults

- **Decision**: **BREAK APPROVED** (2026-12-14, `PIT-DEC-007`; authorized in `spec.md` `FR-058`, `FR-061`).
- **Chosen design**: Remove `create_parser()` and `import argparse` from `src/polymarket_insider_tracker/__main__.py`. Expose the typed `cli_flags` API in `src/polymarket_insider_tracker/cli_flags.py`:
  - `ParsedCliFlags` (frozen dataclass: `help: bool = False`, `version: bool = False`, `config_check: bool = False`, `log_level: LogLevelName | None = None`, `dry_run: bool | None = None` [tri-state], `health_port: int | None = None`)
  - `CliUsageError(Exception)` (fixed value-free message from [contracts/cli.md §5.1](contracts/cli.md#51-exact-value-free-cli-usage-error-messages-stderr-exit-2--new-in-005))
  - `parse_cli_flags(argv: Sequence[str]) -> ParsedCliFlags`
  - `registered_flag_names() -> frozenset[str]` (`frozenset({"-h", "--help", "--version", "--config-check", "--log-level", "--dry-run", "--nodry-run", "--health-port"})`)
  - `render_help_text() -> str`
  Update `src/polymarket_insider_tracker/__main__.py` to narrow `apply_cli_overrides(settings: Settings, parsed: ParsedCliFlags) -> None` (honoring `parsed.dry_run is not None`, `parsed.log_level is not None`, and `parsed.health_port is not None`).
- **Migration note**: External callers invoking `polymarket_insider_tracker.__main__.main(argv)` remain unchanged (`validate_config`, `run_config_check`, `configure_logging`, `print_banner`, `run_pipeline`, and `EXIT_*` constants remain unchanged). Callers previously using `create_parser().parse_args(argv)` migrate to `parse_cli_flags(argv)` (handling tri-state `dry_run: bool | None` defaulting to `None`), callers inspecting `parser._actions` migrate to `registered_flag_names()`, and callers of `apply_cli_overrides(settings, namespace)` pass `ParsedCliFlags`. Exact non-weakening migrations for both in-repo test callers (`tests/test_main.py:42-84` and `tests/detector/test_capability_consistency.py:29,746-768`; zero in-repo test callers of `apply_cli_overrides`) are specified in [contracts/cli.md §8.3 & §9](contracts/cli.md#83-python-cli-api-contract--in-repo-test-migration-3--4).
- **Alternative not taken**: Retaining `create_parser()` and `argparse.Namespace` dual-shape compatibility helpers in `__main__.py`.

### #4 — `create_parser()` Concrete Return Type (`argparse.ArgumentParser`)

- **Decision**: **BREAK APPROVED and moot** (2026-12-14, `PIT-DEC-007`; authorized in `spec.md` `FR-058`, `FR-061`), because `#3` removes `create_parser()` entirely.
- **Chosen design**: Zero `argparse` compatibility shim, zero `_CompatArgumentParser`, zero `CliParser` adapter, zero second parser, and zero `import argparse` in `src/polymarket_insider_tracker/__main__.py`.
- **Migration note**: Callers previously asserting `isinstance(create_parser(), argparse.ArgumentParser)` or calling `.add_argument(...)` must construct their own `argparse.ArgumentParser` or wrap `main(argv)` / `parse_cli_flags(argv)` directly.
- **Alternative not taken**: Maintaining a `_CompatArgumentParser` subclass shim or a non-`ArgumentParser` `CliParser` adapter.

### #5 — Out-of-Range `--health-port` Diagnostic Text

- **Decision**: **PRESERVED — keep today's message** (2026-12-14, `PIT-DEC-007`; codified in `spec.md` `FR-058`, `FR-061`).
- **Chosen design**: Preserve `Configuration validation failed:\n  health_port: Port must be between 1 and 65535, got <N>\n` unchanged in `validate_config` (`src/polymarket_insider_tracker/__main__.py:265-268,280-286`, exit `2`, `stderr`). State plainly in [contracts/cli.md §5.1](contracts/cli.md#51-exact-value-free-cli-usage-error-messages-stderr-exit-2--new-in-005) that this one configuration-validation diagnostic echoes the supplied integer `<N>` and is unchanged from today. Both pinned tests (`tests/stories/test_cli_lifecycle.py:243-251` `CLI-06.AC-1` and `tests/test_main.py:337-349`) remain intact with zero weakening or modification.
- **Alternative not taken**: Dropping `, got <N>` from `validate_config` and changing the pinned `CLI-06.AC-1` story test.

---

## Project Structure

### Documentation (this feature)

```text
specs/005-readme-promised-cli/
├── spec.md                                     # Clarified specification (input)
├── plan.md                                     # This file
├── research.md                                 # Phase 0: verified absl-py==2.5.1 probes & open-row notes
├── data-model.md                               # Phase 1: typed CLI/config/alert/lifecycle models
├── quickstart.md                               # Phase 1: validation & newcomer walkthrough guide
├── contracts/
│   ├── cli.md                                  # Complete CLI contract (flags, bytes, errors, compat)
│   ├── trades-url-envelope.md                  # FR-021 v2-envelope contract & ingestion doc alignment
│   ├── alert-formatting.md                     # FR-060/FR-049 disclaimer, README sample & NFR-013
│   └── configuration-and-operations.md         # FR-059/030/014/046, NFR-004/012/014/015 contracts
├── checklists/
│   └── requirements.md                         # Author-owned spec-quality checklist (23 OPEN rows)
└── tasks.md                                    # Phase 2 output (not created in plan step)
```

### Source Code, Configuration & Tests (planned implementation targets)

```text
pyproject.toml                                  # [project.scripts], license="MIT"/license-files (FR-054 / PIT-NFR-024),
                                                #   description (FR-001), absl-py==2.5.1, setuptools>=77.0.3 (PEP 639)
uv.lock                                         # Locked resolution adding absl-py==2.5.1
README.md                                       # Goal, capabilities, sample alert and links to docs/
docs/                                           # CLI/configuration, walkthrough and operational references
.env.example                                    # DETECTOR_DEDUP_WINDOW_SECONDS, HEALTH_HOST, ADMINER_PORT=8081, range fix
docker-compose.yml                              # ADMINER_PORT default 8080 -> 8081 (NFR-014)
CHANGELOG.md                                    # Principle V migration notes (absl-py, v2 proxy, Adminer port)

src/polymarket_insider_tracker/
├── __init__.py                                 # Truthful module docstring (FR-001)
├── cli_flags.py                                # NEW: isolated absl.flags registry, pre-parse guard, _Base10IntParser (int() rules),
│                                               #      _EagerBoolParser, ParsedCliFlags, CliUsageError, parse_cli_flags,
│                                               #      registered_flag_names, render_help_text (value-free Class 1-11 errors)
├── __main__.py                                 # Wire cli_flags, remove create_parser() & import argparse, narrow
│                                               #      apply_cli_overrides(settings, parsed), unconditional CLI-over-env
│                                               #      validate_config, EPIPE flush->141, pre-loop KeyboardInterrupt->130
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
├── test_main.py                                # Migrate TestCreateParser (42-84) to parse_cli_flags/ParsedCliFlags without weakening;
│                                               #   update invalid log-level check to value-free; add invalid-env precedence,
│                                               #   --nodry-run, --flagfile/--undefok, abbreviation rejection (#1), eager help/version (#2), secret non-echo
├── test_main_edges.py                          # Keep runpy & redaction green; add closed-stdin, pre-loop KeyboardInterrupt, EPIPE->141
├── test_cli_contract_drift.py                  # NEW: byte-level --help/--version/banner drift + README/settings/ports/exits + zero-argparse check (NFR-015)
├── test_cli_properties.py                      # NEW: Hypothesis CLI precedence (incl. invalid env), int() port parity, secret non-echo & fail-closed properties
├── test_readme_sample.py                       # Remains green against co-updated README sample alert (FR-049/FR-060)
├── test_config.py                              # Add HEALTH_HOST validation & default tests + process-env-over-invalid-dotenv test
├── integration/
│   └── test_newcomer_walkthrough.py            # NEW: deterministic FR-046 walkthrough (0.80 disclosure + 0.40 dry-run sample receipt)
├── alerter/test_formatter.py                   # Verify RESEARCH_DISCLAIMER across all 4 surfaces & both verbosities
├── detector/test_capability_consistency.py     # Strengthen PROHIBITED_TERMS check; migrate --backtest/--calibrate checks to registered_flag_names() + parse_cli_flags() without weakening
├── ingestor/test_v2_smoke.py                   # Update custom-path proxy test to assert V2SmokeSource & incompatible-schema
└── ingestor/test_v2_acquisition.py             # Add custom-path proxy V2TradesSource + v1-array fail-closed test
```

**Structure Decision**: Single-package layout under `src/polymarket_insider_tracker/` matching the existing repository. Isolating `absl.flags` registration, pre-parse token guarding, custom parsers, value-free error classification, and fixed-width help rendering into `src/polymarket_insider_tracker/cli_flags.py` keeps `__main__.py` well within `complexipy <= 5`, prevents `runpy.run_module("polymarket_insider_tracker.__main__", run_name="__main__")` from re-defining flags (`tests/test_main_edges.py:166`), and keeps global `absl.flags.FLAGS` completely untouched.

---

## Design by OPEN Requirement ID

Every one of the **23 OPEN** rows in `specs/005-readme-promised-cli/spec.md` (plus the mandatory co-update to delivered row `FR-049` and `FR-022` spelling alignment) is mapped below to its concrete design, authoritative contract, and verification tests.

### `FR-001` — Truthful Headline and Short Descriptions
- **Design**: Set `README.md:3` to `**Monitor public Polymarket trades for size anomalies, niche-market context, and wallet observations.**`, `pyproject.toml:4` `project.description` to `"Monitor public Polymarket trades for size anomalies, niche-market context, and wallet observations."`, `src/polymarket_insider_tracker/__init__.py:1` to the matching docstring, and `cli_flags.py` `--help` description to the exact same sentence ([contracts/cli.md §3.1](contracts/cli.md#31-literal---help---h-output-stdout-exit-0)).
- **Verification**: `tests/test_cli_contract_drift.py` asserts exact text match across all three surfaces and rejects `"before the market moves"`, `"informed money"`, and `"detect insider"`.

### `FR-014` — Dry-Run Persistence Documentation Nuance
- **Design**: Runtime behavior is unchanged (`alerter/dispatcher.py:206-216`, `pipeline.py:711-721,739-762`). Document in [Safe alert delivery](../../docs/alert-data.md#safe-alert-delivery-and-deduplication) that `--dry-run` / `DRY_RUN=true` persists qualifying risk assessments with `delivery_disposition="dry_run"` when `DETECTOR_PERSIST_ASSESSMENTS=true` (the default) and skips persistence when `false`, while always performing zero external notification calls and writing zero Redis dedup/claim keys ([contracts/configuration-and-operations.md §4](contracts/configuration-and-operations.md#4-dry-run-persistence-nuance-fr-014--deterministic-newcomer-walkthrough-fr-046)).
- **Verification**: Existing channel-scoped dry-run tests (`tests/alerter/test_deduplication.py`, `tests/integration/test_end_to_end.py`) plus the [walkthrough witness](contracts/configuration-and-operations.md#7-readme-and-reference-page-protections).

### `FR-021` — Custom HTTP(S) `POLYMARKET_TRADES_URL` v2-Envelope Contract
- **Design**: Remove the `path.rstrip("/") == "/v2/trades"` gate in `src/polymarket_insider_tracker/ingestor/acquisition.py:76,85-87,349-378` and `src/polymarket_insider_tracker/ingestor/v2_smoke.py:94-135` so **every** accepted HTTP(S) `POLYMARKET_TRADES_URL` constructs `V2TradesSource` (production) and `(V2SmokeSource, V2_PAGE_LIMIT)` (live smoke). Keep `reject_v1_trades_url` (`endpoints.py:60-68`) unchanged so the retired official v1 route still fails at config validation with its value-free migration message. Remove unreferenced `V2_TRADES_PATH` if unused so Vulture stays clean; `TradesSourceClient` remains used as `V2SmokeSource`'s base class. Document the Principle V migration note in `README.md` and `CHANGELOG.md`. See [contracts/trades-url-envelope.md §1](contracts/trades-url-envelope.md#1-polymarket_trades_url-v2-envelope-contract-fr-021).
- **Verification**: Update `tests/ingestor/test_v2_smoke.py:49-54` to verify custom non-`/v2/trades` paths select `V2SmokeSource` and `V2_PAGE_LIMIT`; add production poller test proving a custom proxy returning a v1 JSON array fails closed with terminal `incompatible-schema`, transitions `IngestionState.FAILED`, and leaves the Redis boundary unadvanced.

### `FR-030` — `DETECTOR_SIZE_VOLUME_THRESHOLD` Range Alignment
- **Design**: Preserve `config.py:418-424` (`gt=0.0`, `allow_inf_nan=False`, ratios `> 1.0` allowed per `tests/test_config.py:690-696`). Update [the environment table](../../docs/configuration.md#environment-variables) and `.env.example:51` from `(0.0, 1.0]` to `> 0.0` (finite float, strict `>` comparison). See [contracts/configuration-and-operations.md §1](contracts/configuration-and-operations.md#1-documented-settings-completeness-rule-fr-059--fr-030).
- **Verification**: `tests/test_cli_contract_drift.py` asserts neither the environment table nor `.env.example` claims `(0.0, 1.0]` for `DETECTOR_SIZE_VOLUME_THRESHOLD`.

### `FR-033`, `FR-033a`, `FR-033b`, `FR-034` (plus `FR-022` alignment) — Truthful Trade-Ingestion Documentation
- **Design**: Update [Trade ingestion](../../docs/trade-ingestion.md), `.env.example:32`, and `config.py:300` to match the verified v2 cursor-walk implementation:
  - Up to `20` cursor pages of `1,000` rows (`20,000` raw observations per cycle; no `offset=10000` recovery page; remove the unsubstantiated "five to seven minutes at observed rates" claim) (`FR-033`, `FR-033b`).
  - Rolling `30`-attempt-starts-per-`10`-seconds `AttemptBudget` (`15%` of `200/10 s`), alongside steady-state single-page rates (`1%` at 5 s default, `5%` at 1 s minimum) (`FR-033`, `FR-033a`).
  - Query parameter spelling `taker_only=false` (`FR-022` alignment with `v2_page.py:98-99`).
  - **At-most-once** delivery oldest first on downstream callback failure (`FR-034`, `PIT-DEC-008`, matching `trade_poller.py:742-780` and `tests/ingestor/test_trade_poller.py:345-365`).
  See [contracts/trades-url-envelope.md §2](contracts/trades-url-envelope.md#2-truthful-trade-ingestion-documentation-alignment-fr-033-fr-033a-fr-033b-fr-034-fr-022).
- **Verification**: Ordinary public-documentation checks in `tests/test_cli_contract_drift.py` (no stale `10,000-row page`, `offset=10000`, `five to seven minutes`, `takerOnly=false`, or `exactly once` ingestion claims).

### `FR-043` — Funding Chains Wording Alignment
- **Design**: Update `README.md:190` from `"Polygon USDC/MATIC transfer tracing"` to `"Polygon ERC20 USDC transfer tracing (bridged USDC.e and native USDC via profiler/funding.py)"`, matching `src/polymarket_insider_tracker/profiler/funding.py:99-101,108-216,311` ([contracts/alert-formatting.md §4](contracts/alert-formatting.md#4-funding-chains-wording-alignment-fr-043)).
- **Verification**: `tests/test_cli_contract_drift.py` verifies `README.md` does not claim MATIC transfer tracing.

### `FR-046` — Default Alert-Path Posture & Deterministic Newcomer Walkthrough
- **Design**: Preserve `DETECTOR_ALERT_THRESHOLD=0.80`, slice 004 `FR-002`, owner decision `D2 = R0` (affirmed in `PIT-DEC-006`), the `0.450` ceiling, and all three disclosure surfaces (`--config-check`, startup log, `/health`) completely unchanged. Publish the [newcomer walkthrough](../../docs/walkthrough.md) linked from the README and add a dedicated deterministic walkthrough test **`tests/integration/test_newcomer_walkthrough.py::test_newcomer_walkthrough_default_disclosure_and_040_dry_run`** sharing the named pinned fixture **`README_WALKTHROUGH_TRADE`** and **`README_WALKTHROUGH_MARKET`** (extracted from / shared with `tests/test_readme_sample.py::_fixture_assessment`: wallet `0x7a3c9e2f0d4b8a61c5e7f3b2d9a0c4e8f1a2f91d`, market `"Will X announce Y by March 2026?"`, category `"science"`, fresh stamped 24h volume `$10,000`, trade `BUY Yes`, `5000` shares @ `$0.65` = `$3,250.00`):
  1. Invokes `main(["--config-check"])` at default `DETECTOR_ALERT_THRESHOLD=0.80` → asserts exit `0` and `Alert Path: unreachable (threshold 0.800, best-case score 0.450, wallet group unqualified_pre_T027)` on `stdout`.
  2. Invokes `main(["--config-check", "--dry-run"])` with `DETECTOR_ALERT_THRESHOLD=0.40` → asserts exit `0`, `Dry Run: True`, and `Alert Path: reachable (threshold 0.400, best-case score 0.450, wallet group unqualified_pre_T027)`.
  3. Runs the deterministic v2-default dry-run pipeline (`wire_journey_pipeline` + `seeded_v2_server` + `FakeAsyncRedis` + local `DatabaseManager` + `FakeAlertChannel`s + real `AlertFormatter(verbosity="detailed")`) with `DETECTOR_ALERT_THRESHOLD=0.40`, `dry_run=True`, `DETECTOR_PERSIST_ASSESSMENTS=true`, feeding `README_WALKTHROUGH_TRADE` against `README_WALKTHROUGH_MARKET`, and asserts together in one test: persisted `risk_assessments` row (`weighted_score == Decimal("0.450")`, `signals_triggered == 1`, `should_alert is True`, `delivery_disposition == "dry_run"`, valid `004.1` evidence envelope), `0` Discord deliveries, `0` Telegram deliveries, `0` Redis `alert:dedup:*` / `alert:ambiguous:*` keys, and the formatter's rendered `plain_text` alert (also printed as the visible walkthrough receipt when invoked with `-s`) matching the `README.md` `<!-- sample-alert:start -->`...`<!-- sample-alert:end -->` block byte-for-byte (including the `FR-060` disclaimer).
- **Verification**: `uv run pytest tests/integration/test_newcomer_walkthrough.py -v -s`, alongside existing `tests/detector/test_alert_path.py` and `tests/detector/test_reachability.py`.

### `FR-060` (and Mandatory Co-Update to Delivered `FR-049`) — Research-Only Statement in Every Formatted Alert & Sample Co-Update
- **Design**: Define `RESEARCH_DISCLAIMER = "Heuristic research signals are evidence for investigation, not proof of illegal activity or financial advice."` in `src/polymarket_insider_tracker/alerter/formatter.py` and render it in `plain_text`, `discord_embed["footer"]["text"]`, `telegram_markdown` (MarkdownV2-escaped italic), and `body` across both `"compact"` and `"detailed"` verbosity modes. Update `README.md:199-213` sample alert block in the same commit so `tests/test_readme_sample.py` stays green. Strengthen `tests/detector/test_capability_consistency.py:817-832` so it asserts `RESEARCH_DISCLAIMER` is present on every surface AND asserts zero `PROHIBITED_TERMS` appear outside the exact disclaimer text. See [contracts/alert-formatting.md §1–§2](contracts/alert-formatting.md#1-canonical-research-only-disclaimer-fr-060).
- **Verification**: `tests/test_readme_sample.py`, `tests/alerter/test_formatter.py` (all 4 surfaces × both verbosities), and strengthened `tests/detector/test_capability_consistency.py`.

### `FR-054` — MIT License Metadata in `pyproject.toml` (`PIT-NFR-024`)
- **Design**: Preserve root `LICENSE:1-21` (MIT) and declare PEP 639 MIT license metadata in `pyproject.toml` `[project]` (`license = "MIT"` and `license-files = ["LICENSE"]`, updating `[build-system]` `requires` from `setuptools>=61.0` to `setuptools>=77.0.3` so wheel metadata builds with `License-Expression: MIT`, `License-File: LICENSE`, and zero deprecation warnings under locked `setuptools 84.2.1`) in the same `pyproject.toml` edit that adds `[project.scripts]` (`#285`).
- **Verification**: `tests/test_cli_contract_drift.py` parses `pyproject.toml` with `tomllib` and asserts `[project].license == "MIT"` and `"LICENSE"` in `[project].license-files` ([contracts/configuration-and-operations.md §6](contracts/configuration-and-operations.md#6-automated-help--readme--contract-drift-check-nfr-015)); `uv lock --check` and `scripts/verify.py --profile static` remain green.

### `FR-055`, `FR-056`, `FR-057`, `FR-058`, `FR-061` — Installed Flat CLI on `absl-py==2.5.1`
- **Design**:
  - Add `[project.scripts]` entry `polymarket-insider-tracker = "polymarket_insider_tracker.__main__:main"`, `"absl-py==2.5.1"`, and PEP 639 MIT `license` metadata (`FR-054` / `PIT-NFR-024`) in `pyproject.toml`, locked to `absl-py==2.5.1` in `uv.lock`.
  - Create `src/polymarket_insider_tracker/cli_flags.py` implementing:
    - Isolated `_FlagBundle` template (`copy.deepcopy(flags.FLAGS)` + `remove_flag_values(list(fv))`, zero mutation of global `flags.FLAGS`, verified `0` errors under `mypy --strict` and `pyright 1.1.411` in [research.md §1](research.md#1-proposed-absl-py-dependency-exact-pinning--strict-typing)), registering ONLY the 6 supported flags (`-h`/`--help` and `--version` via `_EagerBoolParser` on `flags.Flag(..., boolean=True)` preserving eager left-to-right ordering per `#2`, `--config-check`, `--log-level`, `--dry-run`, and `--health-port` via `_Base10IntParser` calling Python `int(argument)` directly so every base-10 string accepted by `argparse` `type=int` at `__main__.py:99` works identically and `0x`/`0o`/`0b`/empty/float tokens fail closed).
    - **Stage 1 pre-parse `--` split, banned-directive neutralization & token normalization**: first splits unconditionally at the first standalone `--` token in `argv` (recording `saw_double_dash = True` and stopping before `--`; the token position immediately after exact `--log-level` or exact `--health-port` is **not** exempt from the `--` split, so `--log-level --`, `--health-port --`, `--log-level -- --help`, and `--log-level -- INFO` leave a missing value and fail Stage 2 with Class 4, exit `2`, `stderr`, empty `stdout`, matching `argparse` at `4380f24`, while `-- --help` / `-- --flagfile=x` exit `2` with Class 10 and `--help --` / `--help --log-level --` / `--help -- --flagfile=x` fire eager `--help`, exit `0`); for every pre-`--` token matching `--flagfile`/`-flagfile`/`--undefok`/`-undefok` (exact or `=...`), neutralizes it unconditionally before `FlagValues.__call__` runs — replacing value-position directives (after `--log-level`/`--health-port`) with an unparseable non-directive sentinel (zero file opens, Class 5/6) and replacing standalone directives with an unmatchable unknown-flag sentinel while recording `first_banned_directive` (closing 100% of Abseil routes with zero file opens under any invocation while preserving eager `--help`/`-h`/`--version` exit-`0` behavior per `#2`, verified in [research.md §4 & §6](research.md#4-closing-every-route-to---flagfile-and---undefok-plus-unknown-flags--positionals)); passes other non-`--` space-separated value tokens immediately following exact `--log-level`/`--health-port` unchanged (so `--health-port -1` stays valid base-10 integer input), performs no prefix expansion (`#1` — abbreviated long flags such as `--dry`, `--conf`, `--ver`, `--log`, `--hea`, `--hel`, `--he` pass through untouched to `FlagValues._parse_args`, which defers them as unknown flags), and maps forbidden single-dash forms (anything starting with `-` other than exact `-h`, bare `-`, or `--...`) plus `--h`/`--h=...`/`--noh`/`--noh=...` to an unmatchable unknown-flag sentinel so `-dry-run --help` / `--h --help` preserve eager `--help` per `#2`.
    - **Stage 2 & 3 value-free error classification**: catches `_EarlyHelp`/`_EarlyVersion` (exit `0`, zero files opened) and `(flags.Error, ValueError)` in Stage 2 (step 1 known-flag Classes 4–8 before step 2 deferred `UnrecognizedFlagError`, which maps `first_banned_directive` to Class 1/2 and otherwise Class 3 — reporting pre-`--` banned directives/unknown flags such as `--flagfile=x --` and `--unknown --` before Stage 3 runs), and **only after Stage 2 succeeds without eager help/version** checks `saw_double_dash` (Stage 3 step 1, Class 10) then non-empty `remaining[1:]` (Stage 3 step 2, Class 9), mapping every failure to the exact value-free `CliUsageError` message table (Classes 1–11) in [contracts/cli.md §5.1](contracts/cli.md#51-exact-value-free-cli-usage-error-messages-stderr-exit-2--new-in-005) — NEVER echoing supplied values, raw unknown tokens, positional args, or `str(exc)`.
    - Exact public API in `polymarket_insider_tracker.cli_flags`: `LogLevelName`, `ParsedCliFlags`, `CliUsageError`, `parse_cli_flags(argv: Sequence[str]) -> ParsedCliFlags`, `registered_flag_names() -> frozenset[str]`, `render_help_text() -> str`.
  - Update `src/polymarket_insider_tracker/__main__.py`:
    - **Unconditional CLI-over-environment precedence**: `validate_config(health_port=None, *, log_level=None, dry_run=None) -> Settings | None` checks `_validate_health_port(health_port)` first (preserving exact `CLI-06.AC-1` out-of-range message echoing `<N>` per `#5`, citing `tests/stories/test_cli_lifecycle.py:243-251` and `tests/test_main.py:337-349`), clears settings cache, and when any CLI override is supplied constructs `Settings(**overrides)` via typed `_SettingsOverrides` (`HEALTH_PORT`, `LOG_LEVEL`, `DRY_RUN`) so valid CLI flags win **before** `pydantic-settings` validates invalid process-env or `.env` values (when no overrides are supplied, calls `get_settings()` so existing `monkeypatch.setattr(cli, "get_settings", ...)` tests stay green).
    - **Direct `cli_flags` wiring (`#3` & `#4`, breaks approved)**: Remove `create_parser()` and `import argparse` completely from `__main__.py` (zero `argparse` compatibility shim, zero `CliParser` adapter, zero second parser). `main()` calls `cli_flags.parse_cli_flags()`, and `apply_cli_overrides(settings: Settings, parsed: ParsedCliFlags) -> None` applies explicit non-`None` overrides (`dry_run: bool | None`, `log_level`, `health_port`).
    - **Clean `BrokenPipeError` (`EPIPE`) stdout helper**: `_write_stdout_and_exit(text: str) -> NoReturn` writes and calls `sys.stdout.flush()`; on `BrokenPipeError`, safely redirects fd `1` to `os.devnull` (when backed by a real OS fd) so CPython interpreter shutdown emits zero `Exception ignored` messages on `stderr`, and exits `EXIT_BROKEN_PIPE` (`141`, `128 + SIGPIPE`).
    - **Pre-loop `KeyboardInterrupt`**: wrap `main()` body in `except KeyboardInterrupt: sys.exit(EXIT_INTERRUPTED)` (`130`).
    - Never import `absl.app` or `absl.logging`, guaranteeing zero `ABSLHandler` interference (`NFR-001`) and zero exposure of `absl.app`/`absl.logging` flags.
    - Document complete options, defaults, env fallbacks, precedence, and every defined exit code (`0`, `1`, `2`, `130`, `141`, `143`, and the `128 + N` unhandled-signal rule) identically in `--help`, [the CLI reference](../../docs/configuration.md), and [contracts/cli.md](contracts/cli.md).
- **Verification**: Updated `tests/test_main.py`, `tests/test_main_edges.py`, `tests/stories/test_cli_lifecycle.py`, `tests/detector/test_capability_consistency.py`, plus new `tests/test_cli_contract_drift.py` (raw `bytes` parity) and `tests/test_cli_properties.py` (Hypothesis precedence over valid+invalid env, value-free secret non-echo, banned directives, syntax edge cases), plus subprocess smoke of both `polymarket-insider-tracker` and `python -m polymarket_insider_tracker`.

### `FR-059` — Every Runtime Configuration Key Documented
- **Design**: Add `DETECTOR_DEDUP_WINDOW_SECONDS` (`3600`, `>= 0`) and `HEALTH_HOST` (`0.0.0.0`) to [the environment table](../../docs/configuration.md#environment-variables) and `.env.example`, and add the `POLYMARKET_API_KEY` deprecation comment to `.env.example`. See [contracts/configuration-and-operations.md §1](contracts/configuration-and-operations.md#1-documented-settings-completeness-rule-fr-059--fr-030).
- **Verification**: `tests/test_cli_contract_drift.py` reflects over every `BaseSettings` field alias in `config.py` and asserts 100% coverage in both the environment table and `.env.example`.

### `NFR-004` — Foundation Quick-Start Duration Under 5 Minutes
- **Design**: Execute and record the clean-checkout timing protocol ([contracts/configuration-and-operations.md §5](contracts/configuration-and-operations.md#5-clean-checkout-foundation-quick-start-timing-protocol-nfr-004)) during implementation/convergence into `specs/005-readme-promised-cli/evidence/verification.md`, proving `< 300 s` end-to-end with zero external network contacts.

### `NFR-012` — Health Server Bind Interface Configurability & Security Disclosure
- **Design**: Add optional `HEALTH_HOST` (`Settings.health_host`, default `"0.0.0.0"`, non-blank validator) in `config.py`, accept optional `host: str = "0.0.0.0"` in `HealthMonitor.start_http_server` (`ingestor/health.py:730-750`), pass `host=self._settings.health_host` from `Pipeline._start_health_server` (`pipeline.py:412`), include `Health Host` in `config_summary.py`, and explicitly document the unauthenticated `0.0.0.0` default and `HEALTH_HOST=127.0.0.1` hardening option in [Service checks](../../docs/service-checks.md#health-and-observability-endpoints). See [contracts/configuration-and-operations.md §2](contracts/configuration-and-operations.md#2-health-http-server-bind-address--security-disclosure-nfr-012).
- **Verification**: Unit tests in `tests/test_config.py` and `tests/ingestor/test_health_server.py` (binding `127.0.0.1` and default `0.0.0.0`, rejecting blank host), plus the disclosure test in `tests/test_health_host.py`.

### `NFR-013` — Outbound Alert Payload Disclosure
- **Design**: Add the explicit "Outbound Alert Data" disclosure table in [Alert delivery and data](../../docs/alert-data.md#outbound-alert-data) enumerating every field sent to Discord/Telegram and every sensitive/enrichment class never sent ([contracts/alert-formatting.md §3](contracts/alert-formatting.md#3-outbound-alert-payload-disclosure-nfr-013)).
- **Verification**: `tests/test_cli_contract_drift.py` verifies presence of the outbound payload disclosure and key field mentions in the alert-data reference.

### `NFR-014` — Non-Colliding Default Local Ports
- **Design**: Keep `HEALTH_PORT=8080` unchanged; change optional Compose `ADMINER_PORT` default from `8080` to `8081` in `docker-compose.yml:42`, `.env.example:17`, and [Service checks](../../docs/service-checks.md#docker-services), with a Principle V migration note ([contracts/configuration-and-operations.md §3](contracts/configuration-and-operations.md#3-non-colliding-default-local-ports-nfr-014)).
- **Verification**: `tests/test_default_ports.py` compares all five default ports across `config.py`, `docker-compose.yml`, `.env.example`, and the service and configuration references, asserting agreement and pairwise uniqueness.

### `NFR-015` — Automated Help / README / Contract Drift Check
- **Design**: Ordinary pytest tests in `tests/test_cli_contract_drift.py` (comparing raw UTF-8 `bytes` for `--help` [2,404 bytes], `--version` [33 bytes], and `print_banner()` [664 bytes], and checking the public CLI options, every defined exit code [`0`, `1`, `2`, `130`, `141`, `143`, and the `128 + N` rule], `pyproject.toml` MIT `license` metadata [`FR-054`/`PIT-NFR-024`], settings, and ports via `markdown-it-py` and `tomllib`) and property-based tests in `tests/test_cli_properties.py` (`hypothesis`), automatically run under `scripts/verify.py --profile compatibility` and CI. Zero new homemade checker or gate scripts (`PIT-DEC-003`; [contracts/configuration-and-operations.md §6](contracts/configuration-and-operations.md#6-automated-help--readme--contract-drift-check-nfr-015)).

---

## Requirement Register Traceability (`docs/requirements/REGISTER.md`)

Verification of the ten open canonical register rows assigned to Feature 005 against [docs/requirements/REGISTER.md](../../docs/requirements/REGISTER.md):

| Register ID | Register Requirement Summary (`docs/requirements/REGISTER.md`) | Slice 005 ID(s) | Coverage Status | Covering Plan Section & Contract |
|---|---|---|---|---|
| `PIT-FR-040` | Expose an installed `[project.scripts]` console command `polymarket-insider-tracker` invoking the same flat entry point as `python -m polymarket_insider_tracker` (no sub-commands). | `005:FR-007`, `005:FR-055`, `005:FR-061` | **Covered** | [Design: `FR-055`–`FR-061`](#fr-055-fr-056-fr-057-fr-058-fr-061--installed-flat-cli-on-absl-py251); [contracts/cli.md §1](contracts/cli.md#1-entry-points--synopsis) |
| `PIT-FR-043` | Preserve backward compatibility for pre-existing CLI invocations, flags, and environment variables unless an approved specification authorizes a break with a documented migration path. | `005:FR-058`, `005:SC-005` | **Covered** | [Constitution Check (Principle V)](#constitution-check), [Owner Decision Record (`PIT-DEC-007`)](#owner-decision-record--cli-compatibility--diagnostics), [Design: `FR-055`–`FR-061`](#fr-055-fr-056-fr-057-fr-058-fr-061--installed-flat-cli-on-absl-py251); [contracts/cli.md §2, §8.3, §9](contracts/cli.md#9-compatibility-table--principle-v-migration-notes-4380f24--feature-005) |
| `PIT-FR-126` | Migrate the CLI flag parser in `__main__.py` from `argparse` to `absl-py` (isolated `FlagValues`) while preserving flat hyphenated flag syntax. | `005:FR-061` | **Covered** | [Technical Context](#technical-context), [Constitution Check (`absl-py` rule)](#constitution-check), [Design: `FR-055`–`FR-061`](#fr-055-fr-056-fr-057-fr-058-fr-061--installed-flat-cli-on-absl-py251); [contracts/cli.md §2, §8](contracts/cli.md#8-abseil-flags--directives--zero-reachable-unsupported-surfaces) |
| `PIT-FR-042` | State every CLI option's default value, corresponding environment-variable fallback, and CLI-over-environment precedence rule in `--help` output. | `005:FR-057`, `005:SC-002` | **Covered** | [Design: `FR-055`–`FR-061`](#fr-055-fr-056-fr-057-fr-058-fr-061--installed-flat-cli-on-absl-py251); [contracts/cli.md §2.1–§2.2, §3.1](contracts/cli.md#31-literal---help---h-output-stdout-exit-0) |
| `PIT-FR-129` | Document every CLI exit code (`0`, `1`, `2`, `130`) and its meaning in the CLI reference and the CLI interface contract. | `005:FR-056`, `005:SC-002` | **Covered** | [Design: `FR-055`–`FR-061`](#fr-055-fr-056-fr-057-fr-058-fr-061--installed-flat-cli-on-absl-py251), [`NFR-015`](#nfr-015--automated-help--readme--contract-drift-check); [contracts/cli.md §3.1, §4](contracts/cli.md#4-exit-codes--signal-termination-outcomes); [contracts/configuration-and-operations.md §6](contracts/configuration-and-operations.md#6-automated-help--readme--contract-drift-check-nfr-015) |
| `PIT-FR-130` | Document every CLI option's default value, environment-variable fallback, and CLI-over-environment precedence rule in the CLI reference matching `--help` and the CLI interface contract identically. | `005:FR-057`, `005:SC-002` | **Covered** | [Design: `FR-055`–`FR-061`](#fr-055-fr-056-fr-057-fr-058-fr-061--installed-flat-cli-on-absl-py251), [`NFR-015`](#nfr-015--automated-help--readme--contract-drift-check); [contracts/cli.md §2.1–§2.2, §3.1](contracts/cli.md#31-literal---help---h-output-stdout-exit-0); [contracts/configuration-and-operations.md §6](contracts/configuration-and-operations.md#6-automated-help--readme--contract-drift-check-nfr-015) |
| `PIT-FR-001` | State the verified public headline `"Monitor public Polymarket trades for size anomalies, niche-market context, and wallet observations."` in `README.md` without unverified lead-time or insider-detection claims. | `005:FR-001`, `005:SC-003` | **Covered** | [Design: `FR-001`](#fr-001--truthful-headline-and-short-descriptions); [contracts/configuration-and-operations.md §6](contracts/configuration-and-operations.md#6-automated-help--readme--contract-drift-check-nfr-015) |
| `PIT-FR-065` | Keep package metadata (`pyproject.toml` `description`) and CLI `--help` short description limited to verified capabilities without unverified lead-time or insider-detection claims. | `005:FR-001`, `005:SC-003` | **Covered** | [Design: `FR-001`](#fr-001--truthful-headline-and-short-descriptions); [contracts/cli.md §3.1](contracts/cli.md#31-literal---help---h-output-stdout-exit-0); [contracts/configuration-and-operations.md §6](contracts/configuration-and-operations.md#6-automated-help--readme--contract-drift-check-nfr-015) |
| `PIT-NFR-023` | Enforce an automated drift gate verifying that CLI `--help` output, the public CLI reference, and the CLI interface contract agree on every option, default, environment fallback, precedence rule, and exit code. | `005:NFR-015` | **Covered** | [Design: `NFR-015`](#nfr-015--automated-help--readme--contract-drift-check); [contracts/configuration-and-operations.md §6](contracts/configuration-and-operations.md#6-automated-help--readme--contract-drift-check-nfr-015) |
| `PIT-NFR-024` | Declare the MIT license in `pyproject.toml` `[project]` package metadata. | `005:FR-054` | **Covered** | [Design: `FR-054`](#fr-054--mit-license-metadata-in-pyprojecttoml-pit-nfr-024); [contracts/configuration-and-operations.md §6](contracts/configuration-and-operations.md#6-automated-help--readme--contract-drift-check-nfr-015) *(scheduled in `#285` alongside `[project.scripts]`)* |

---

## Complexity Tracking & Technical Risks

No constitutional violations exist. Key technical risks identified in [research.md](research.md) and their planned mitigations:

| Risk / Constraint | Root Cause (Verified) | Mitigation in This Plan |
|---|---|---|
| `mypy --strict` rejects `flags.FlagValues()` with `[no-untyped-call]` | `absl/flags/_flagvalues.py:111` omits `-> None` on `__init__` in `absl-py==2.5.1`. | Create the isolated template once via `copy.deepcopy(flags.FLAGS)` + `remove_flag_values(list(fv))` and read values via `FlagHolder[T].value`; verified `0` errors in both `mypy --strict` and `pyright 1.1.411` (`research.md §1`). |
| Subclassing `flags.BooleanFlag` fails Pyright strict (`reportUnknownMemberType`) | `BooleanFlag.__init__` accepts untyped `**args` in `absl-py==2.5.1`. | Use `_EagerBoolParser(flags.BooleanParser)` passed into `flags.Flag(..., boolean=True)`; verified `0` errors in both `mypy --strict` and `pyright 1.1.411` (`research.md §1`). |
| `--log-level --flagfile=<path>` still opens `<path>` in stock `absl.flags` | `read_flags_from_files` (`_flagvalues.py:1286-1299`) only skips non-`-`-prefixed value tokens. | Stage 1 pre-parse pass strips everything at/after `--` and neutralizes every pre-`--` `--flagfile`/`-flagfile`/`--undefok`/`-undefok` token (both standalone and in value position after `--log-level`/`--health-port`) into a safe sentinel before `FlagValues.__call__` runs — guaranteeing zero file opens under any invocation while preserving eager `--help`/`--version` ordering (`research.md §4 & §6`). |
| `--no<bool>=<value>` raises raw `ValueError`, not `flags.Error`, and `absl.flags` exceptions echo raw user input | `absl/flags/_flagvalues.py:861-862` raises `ValueError`; `IllegalFlagValueError` / `UnrecognizedFlagError` interpolate supplied tokens. | Catch `(flags.Error, ValueError)` in `parse_cli_flags()` and map strictly to fixed value-free messages (`contracts/cli.md §5.1`), never emitting `str(exc)` or user input. |
| Today's `validate_config` rejects invalid env/`.env` values before applying CLI overrides | `__main__.py:271-296,759-786` calls `get_settings()` before setting `health_port`/`dry_run`/`log_level`. | Pass CLI overrides via `_SettingsOverrides` `TypedDict` into `Settings(**overrides)` before field validation (`research.md §9.1`). |
| `BrokenPipeError` during shutdown flush prints `Exception ignored` to `stderr` | CPython flushes buffered `sys.stdout` during interpreter teardown even if `write()` caught `BrokenPipeError`. | Explicitly `flush()` inside `try`, redirect fd `1` to `os.devnull` on `BrokenPipeError` (when OS-fd-backed), and exit `141` (`research.md §9.3`). |
| `complexipy <= 5` cognitive complexity gate across all files | Combining pre-parse checks, `absl.flags` parsing, and value-free error classification in large functions would exceed complexity 5. | Split `cli_flags.py` stages and `__main__.py` helpers into small single-purpose functions (`<= 3` cognitive complexity each). |
| `absl-py==2.5.1` on CPython 3.12 and 3.13 | Probes executed locally on CPython 3.11; 3.12/3.13 attested by `METADATA` classifiers. | Verified during implementation by running `scripts/verify.py --profile compatibility` across 3.11, 3.12, and 3.13 in CI. |
| Existing story gate `CLI-06.AC-1` expects `"Port must be between 1 and 65535, got 70000"` | `tests/stories/test_cli_lifecycle.py:243-251` and `tests/test_main.py:337-349`. | Use `_Base10IntParser` calling Python `int(argument)` directly without absl range bounds (preserving exact `argparse` `type=int` rules at `__main__.py:99`, rejecting `0x`/`0o`/`0b`/empty/float tokens as value-free Class 6) and preserve `validate_config(health_port=...)` as the `1–65535` range validator (preserved per owner decision `#5`, 2026-12-14, `PIT-DEC-007`). |
| `PROHIBITED_TERMS` substring check collides with negated disclaimer words | `tests/detector/test_capability_consistency.py:63-69,817-832`. | Strengthen test to assert `RESEARCH_DISCLAIMER` presence on all surfaces, then verify zero `PROHIBITED_TERMS` remain outside the exact disclaimer text. |
