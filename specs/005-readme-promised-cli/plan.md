# Implementation Plan: Command Line That Delivers the README's Labeled Capabilities

**Branch**: `005-readme-promised-cli` (planning PR branch `bot/005-plan`) | **Date**: 2026-12-14 | **Spec**: [spec.md](spec.md)

**Input**: Clarified feature specification from `specs/005-readme-promised-cli/spec.md` (owner clarifications recorded 2026-12-13; baseline repository revision `4380f24`).

---

## Summary

Deliver an unambiguous, truthful, fully verified flat command-line product (`polymarket-insider-tracker`, matching `python -m polymarket_insider_tracker`) that closes all **22 OPEN** functional and non-functional requirement rows in `spec.md` (matching [checklists/requirements.md](checklists/requirements.md)) plus the mandatory co-update to delivered row `FR-049` (and `FR-022` spelling alignment):

1. Expose the installed console script `polymarket-insider-tracker` via `[project.scripts]` (`FR-055`, `FR-061`) and migrate CLI flag parsing from `argparse` to pinned `absl-py==2.5.1` (`absl.flags` on an isolated `FlagValues` instance, without `absl.app.run` or `absl.logging.use_absl_handler()`). Close every route to `--flagfile` and `--undefok` before `absl.flags` parses, preserve exact Python `int()` base-10 integer rules on `--health-port` (matching `argparse` `type=int` at `__main__.py:99`) and canonical double-dash long flags (plus `-h`), guarantee 100% value-free parser/flag/positional diagnostics (while preserving the unchanged out-of-range `--health-port` config message by default under Break #5), apply CLI overrides before `Settings` validation so valid flags override invalid environment/`.env` values, preserve `GracefulShutdown` and centralized log redaction, and preserve `argparse` compatibility behaviors by default unless the owner approves a break (`FR-056`, `FR-057`, `FR-058`, `FR-061`).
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
- Centralized `_RedactingLogFilter` on the single stdout `StreamHandler` must remain uninterrupted (`ABSLHandler` never attached), and all CLI parser/flag/positional errors must be 100% value-free (while the unchanged out-of-range `--health-port` configuration message is explicitly documented under Break #5).

**Scale/Scope**: Closes all **22 OPEN** requirement rows in `specs/005-readme-promised-cli/spec.md` (17 FR + 5 NFR, matching `checklists/requirements.md:73-81`: `FR-001`, `FR-014`, `FR-021`, `FR-030`, `FR-033`, `FR-033a`, `FR-033b`, `FR-034`, `FR-043`, `FR-046`, `FR-055`–`FR-061`, `NFR-004`, `NFR-012`–`NFR-015`), **plus** the mandatory co-update to delivered row `FR-049` (required when `FR-060` lands, `spec.md:922-931`) and the `FR-022` `taker_only=false` spelling alignment.

---

## Constitution Check

*GATE: Checked before Phase 0 research and re-checked after Phase 1 design.*

| Principle | Assessment | Verdict |
|---|---|---|
| I. Research and Monitoring Only | Strengthens read-only research posture: `FR-001` removes predictive/accusatory claims from headline, metadata, and `--help`; `FR-060` embeds the canonical research-only / non-financial-advice disclaimer inside every alert format (`plain_text`, `discord_embed`, `telegram_markdown`, `body`); zero trading or advice capabilities added. | **Pass** |
| II. Truthful, Source-Grounded Contracts | Reconciles every audited drift between `README.md`, `.env.example`, `--help`, and runtime code (`FR-001`, `FR-014`, `FR-021`, `FR-022`, `FR-030`, `FR-033`/`a`/`b`, `FR-034`, `FR-043`, `FR-046`, `FR-049`, `FR-057`, `FR-059`, `NFR-012`, `NFR-013`, `NFR-015`), and verifies every `absl-py==2.5.1` claim with reproducible probes in [research.md](research.md). | **Pass** |
| III. End-to-End Evidence Over Isolated Coverage | Preserves all existing deterministic end-to-end, HTTP story, and service tests (`tests/stories/test_cli_lifecycle.py`, `tests/integration/test_end_to_end.py`, `tests/integration/test_redis_contract.py`), adds `tests/integration/test_newcomer_walkthrough.py`, Hypothesis CLI tests, and ordinary byte-level drift tests, and defines the clean-checkout timing receipt (`NFR-004`). | **Pass** |
| IV. Safe Effects and Durable Research Records | Dry-run safety, non-blocking persistence, value-free CLI diagnostics, and centralized log redaction are enforced. Avoiding `absl.app.run` / `absl.logging.use_absl_handler()` prevents any unredacted `ABSLHandler` window before `configure_logging()` (`NFR-001`), and rejecting `--flagfile` before `absl.flags` parses prevents unrequested file reads. | **Pass** |
| V. Compatibility, Reproducibility, and Reviewability | **Migration paths supplied for authorized breaks; unauthorized CLI compatibility breaks preserved by default unless explicitly approved by the owner (see dedicated approval section below).** All supported Python 3.11–3.13 versions, `uv.lock`, and quality gates remain blocking and green with zero suppressions or homemade gate scripts. | **Pass (with owner-approval options for Breaks #1–#5)** |

### Plain Statement on Principle V Migration Paths and Constitutional Amendment

1. **Changes already authorized by clarified `spec.md` (with migration paths supplied)**:
   - **Enforcing the Data API v2 `{data, pagination}` envelope on every accepted custom HTTP(S) `POLYMARKET_TRADES_URL` (`FR-021`, owner clarification 2026-12-13, `spec.md:44`)**: Breaking change for private proxies serving the retired v1 JSON-array schema on non-`/v2/trades` paths. Fail-closed `incompatible-schema` behavior and upgrade path live in [contracts/trades-url-envelope.md §1.3](contracts/trades-url-envelope.md#13-principle-v-migration-note-custom-v1-proxies) and will be published in `README.md` and `CHANGELOG.md`.
   - **Moving CLI flag parsing from `argparse` to `absl-py` (`FR-061`, owner decision 2026-12-13, `spec.md:43`) and updating `--help` prose (`FR-001`, `FR-056`, `FR-057`)**: Moving off `argparse` inherently changes English error-message wording (and making CLI usage errors value-free enforces the constitution's no-secret-logging boundary). Migration notes live in [contracts/cli.md §9](contracts/cli.md#9-compatibility-table--principle-v-migration-notes-4380f24--feature-005).
   - **Changing optional Compose `ADMINER_PORT` default from `8080` to `8081` (`NFR-014`)**: Eliminates the collision with `HEALTH_PORT=8080`; migration note lives in [contracts/configuration-and-operations.md §3](contracts/configuration-and-operations.md#3-non-colliding-default-local-ports-nfr-014).
2. **Compatibility breaks NOT yet authorized by `spec.md` (plus one optional diagnostic change)**: Removing `argparse` prefix abbreviations (`Break #1`), changing eager `--help`/`--version` ordering and invalid-argument interaction (`Break #2`), removing `create_parser()` / `apply_cli_overrides()` / `args.dry_run=False` defaults (`Break #3`), changing `create_parser()`'s concrete return type away from `argparse.ArgumentParser` (`Break #4`), and optionally making the out-of-range `--health-port` diagnostic value-free (`Break #5`) were **not** explicitly authorized in `spec.md:43`. Each is presented in the next section with both **Option A (Preserve / Keep today's behavior)** and **Option B (Break)** designs; this plan and `contracts/cli.md` default to **Option A** across all five so nothing breaks unless the owner explicitly approves Option B.
3. **Does the constitution need an amendment?** **No.** Constitution v2.0.0 Principle V (`.specify/memory/constitution.md:54-56`) permits breaking changes only when an approved specification authorizes the break and supplies a migration path. Authorized changes (`FR-021`, `FR-061` library move, `FR-001`/`FR-056`/`FR-057`, `NFR-014`) have migration paths, and unauthorized breaks default to Option A (Preserve) unless the owner explicitly approves Option B in `spec.md`. `.specify/memory/constitution.md` is **not** modified.

---

## Behavior Changes That Need the Owner's Approval

Clarified `spec.md:43` (`FR-061`) selects `absl-py` and preserves the five hyphenated flags and their meanings, but does **not** explicitly authorize breaking the four `argparse` compatibility surfaces below or changing the pinned out-of-range `--health-port` message. For each item, **Option A (Preserve / Keep today's behavior)** is feasible alongside `absl-py==2.5.1` and is therefore the **active default** throughout this plan and [contracts/cli.md](contracts/cli.md) unless the owner explicitly selects **Option B (Break)** and records approval in `spec.md`.

### Break #1 — `argparse` Prefix Abbreviations (e.g. `--dry`, `--conf`, `--ver`, `--log`, `--hea`, `--hel`)

- **Current behavior (`4380f24`)**: `argparse.ArgumentParser` defaults to `allow_abbrev=True` (`src/polymarket_insider_tracker/__main__.py:59`). Unambiguous long-flag prefixes (`--dry`, `--conf`, `--ver`, `--log=DEBUG`, `--hea 8080`, `--hel`) match the corresponding long flag; ambiguous prefixes (`--h`, `--he`, matching both `--help` and `--health-port`) fail with exit `2` (verified in [research.md §6](research.md#6-providing---version--baseline-argparse-eager-ordering-4380f24)).
- **Option A — Preserve under `absl-py` *(active default in contract)***:
  - **Design**: In `cli_flags.py` Stage 2 (after Stage 1 rejects `--flagfile`/`--undefok`, and before `FlagValues.__call__`), expand any unambiguous `--<prefix>` token (with optional `=value`) matching exactly one of the 6 canonical positive flags (`help`, `version`, `config-check`, `log-level`, `dry-run`, `health-port`) to its canonical `--<name>` token. Reject any prefix matching `> 1` flag (`--h`, `--he`) with value-free Class 4 (`ambiguous flag prefix`, exit `2`, `stderr`). Never expand `--no...` or banned directives.
  - **Cost**: ~15 lines of pure token-prefix matching in `cli_flags.py` (cognitive complexity `<= 3`) plus unit/property tests. Adding future flags that share a prefix with an existing flag can later turn an undocumented prefix ambiguous (standard `argparse` caveat).
- **Option B — Break (reject abbreviations)**:
  - **Design**: Do not expand prefixes; stock `absl.flags` rejects `--dry`, `--conf`, `--ver`, etc. as unknown flags (value-free Class 3, exit `2`, `stderr`).
  - **Migration note**: Scripts or operators relying on undocumented `argparse` prefix abbreviations must switch to full flag names (`--dry-run`, `--config-check`, `--version`, `--log-level`, `--health-port`, `--help`, or `-h`).
- **Recommendation**: **Option B** (cleaner, idiomatic `absl-py`, avoids future prefix-collision traps) **if** the owner explicitly approves the Principle V break in `spec.md`; otherwise keep **Option A** as designed in `contracts/cli.md`.

### Break #2 — `--help` / `--version` Ordering and Interaction with Invalid Arguments (Including `--version --help`)

- **Current behavior (`4380f24`)**: `argparse` executes `--help`/`-h` and `--version` eagerly in left-to-right token order while deferring unknown flags and positional arguments (`research.md §6`):
  - `--version --help` prints version (exit `0`); `--help --version` prints help (exit `0`).
  - `--help --unknown`, `--unknown --help`, `--version --unknown`, `--unknown --version`, `--help extra`, `extra --help`, `--help --log-level INVALID`, `--help --`, `-dry-run --help`, `--help -dry-run` all print help/version (exit `0`).
  - `--log-level INVALID --help`, `--log-level --help`, `--health-port --version`, `-- --help`, `--he --help`, `--help --he` all exit `2`.
- **Option A — Preserve under `absl-py` *(active default in contract)***:
  - **Design**: Register `-h`/`--help` and `--version` on the isolated `FlagValues` instance via `flags.Flag(_EagerBoolParser(_EarlyHelp/_EarlyVersion), flags.ArgumentSerializer(), ..., boolean=True)` (verified `0` errors in `mypy --strict` and `pyright 1.1.411` in [research.md §1 & §3](research.md#1-proposed-absl-py-dependency-exact-pinning--strict-typing)). When parsed as `True`, `_EagerBoolParser.parse()` raises a private internal signal exception caught inside `parse_cli_flags()` (zero I/O or `sys.exit` inside `parse()`), returning `ParsedCliFlags(help=True)` or `ParsedCliFlags(version=True)`. Because `FlagValues._parse_args` parses known flags left-to-right while deferring unknown flags and positionals (`_flagvalues.py:812-894`), this reproduces all 12 baseline combinations identically while Stage 1 still rejects `--flagfile`/`--undefok` before `FlagValues.__call__` runs.
  - **Cost**: ~20 lines for `_EagerBoolParser` + two signal classes in `cli_flags.py` (cognitive complexity `<= 3`) plus ordering tests.
- **Option B — Break (strict fail-closed + fixed `--help` precedence)**:
  - **Design**: Register `--help` and `--version` as plain `flags.DEFINE_boolean` flags, validate all tokens first, fail closed (exit `2`) if any invalid flag, bad value, positional, or `--` appears alongside `--help`/`--version`, and evaluate `parsed.help` before `parsed.version` (so `--version --help` prints help instead of version).
  - **Migration note**: Invoke `--help`/`-h` or `--version` without extraneous invalid flags or positional arguments, and pass only `--version` when requesting version output.
- **Recommendation**: **Option A (Preserve)** — it uses `absl.flags`'s native parser hook (the same eager semantics as `absl.app.HelpFlag`), costs ~20 lines, keeps `parse_cli_flags` pure, and avoids breaking any caller's help/version usage.

### Break #3 — Python Helper API `create_parser()` / `apply_cli_overrides()` and Parser Defaults (`dry_run=False` vs Tri-State)

- **Current behavior (`4380f24`)**: `src/polymarket_insider_tracker/__main__.py:53,759` exports `create_parser() -> argparse.ArgumentParser` and `apply_cli_overrides(settings: Settings, args: argparse.Namespace) -> None`. `tests/test_main.py:42-84` calls `create_parser().parse_args(...)` and asserts defaults `config_check is False`, `log_level is None`, **`dry_run is False`**, `health_port is None` (`tests/test_main.py:76-84`). `tests/detector/test_capability_consistency.py:746-768` inspects `parser._actions` (`action.option_strings`) for `--backtest` / `--calibrate`.
- **Option A — Preserve under `absl-py` *(active default in contract; concrete return type governed by Break #4)***:
  - **Design**: Keep `create_parser()` and `apply_cli_overrides(settings, args)` in `src/polymarket_insider_tracker/__main__.py`:
    - `create_parser()` exposes:
      - `parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace` returning `config_check: bool` (`False`), `log_level: str | None` (`None`), **`dry_run: bool` (`False` when omitted, `True` on `--dry-run`, `False` on `--nodry-run`)**, `dry_run_override: bool | None` (`None` when omitted, `True`/`False` when explicitly set, preserving tri-state semantics for `--nodry-run`), and `health_port: int | None` (`None`); prints help/version and raises `SystemExit(0)`, or prints value-free error to `stderr` and raises `SystemExit(2)`.
      - `format_help() -> str` returning `render_help_text()`.
      - `_actions` exposing `.option_strings` matching `cli_flags.registered_flag_names()`.
    - `apply_cli_overrides(settings, args)` accepts either `argparse.Namespace` (with or without `dry_run_override`) or `ParsedCliFlags`, honoring `dry_run_override` when not `None` and otherwise preserving `if args.dry_run: settings.dry_run = True` (so `argparse.Namespace(dry_run=False, log_level=None)` does not overwrite `DRY_RUN=true`).
    - Whether `create_parser()` returns a real `argparse.ArgumentParser` shim (truly preserving `isinstance(..., argparse.ArgumentParser)` and `.add_argument(...)`) or an `absl.flags`-backed `CliParser` adapter is governed separately by **Break #4** below (defaulting to **Break #4 Option A**: real `argparse.ArgumentParser` shim).
  - **Cost**: Dual-shape typing on `apply_cli_overrides` plus the parser compatibility wrapper chosen in Break #4.
- **Option B — Break (replace helpers with `cli_flags` API)**:
  - **Design**: Remove `create_parser()`, expose `parse_cli_flags(argv) -> ParsedCliFlags` (where `dry_run: bool | None = None` is tri-state directly) and `registered_flag_names() -> frozenset[str]`, and narrow `apply_cli_overrides(settings, parsed: ParsedCliFlags)`. Selecting Break #3 Option B renders Break #4 moot.
  - **Migration note**: External Python callers invoking `polymarket_insider_tracker.__main__.main(argv)` remain unchanged; callers previously using `create_parser().parse_args(argv)` migrate to `parse_cli_flags(argv)` (handling `dry_run: bool | None` defaulting to `None`), and callers inspecting `parser._actions` migrate to `registered_flag_names()`. `validate_config`, `run_config_check`, `configure_logging`, `print_banner`, `run_pipeline`, and `EXIT_*` constants remain unchanged.
- **Recommendation**: **Option B** (avoids maintaining an `argparse.Namespace` / `_actions` shim around `absl-py` for internal `__main__.py` helpers) **if** the owner explicitly approves the Principle V break in `spec.md`; otherwise keep **Option A** so all existing `create_parser()` / `apply_cli_overrides()` callers and parser-default assertions stay intact.

### Break #4 — `create_parser()` Concrete Return Type (`argparse.ArgumentParser` vs `CliParser` Adapter) *(applies under Break #3 Option A)*

- **Current behavior (`4380f24`)**: `src/polymarket_insider_tracker/__main__.py:53-104` declares `def create_parser() -> argparse.ArgumentParser:` and returns a real `argparse.ArgumentParser`. External Python importers can rely on `isinstance(create_parser(), argparse.ArgumentParser)` or mutate the returned parser with `.add_argument(...)` (zero in-repo callers do either; `tests/test_main.py:42-84` only calls `.parse_args(...)` and `tests/detector/test_capability_consistency.py:746-768` only reads `action.option_strings` from `parser._actions`).
- **Option A — Keep returning a real `argparse.ArgumentParser` compatibility shim while `main()` parses with `absl-py` *(active default in contract; genuinely preserves concrete type and `.add_argument()`)***:
  - **Design**: `main()` parses exclusively via `absl-py` (`cli_flags.parse_cli_flags()`), delivering `FR-061` for every CLI invocation. `create_parser() -> argparse.ArgumentParser` returns a real `argparse.ArgumentParser` subclass (`_CompatArgumentParser`) used **only** as a compatibility shim for Python importers. It registers the matching flags (`-h`/`--help`, `--version`, `--config-check`, `--log-level`, `--dry-run`, `--nodry-run`, `--health-port` with `type=int`), overrides `format_help()` to return `render_help_text()`, and — while un-mutated — delegates `parse_args(...)` directly to `cli_flags.parse_cli_flags(...)` (returning the compatible `argparse.Namespace` and exact value-free exit-`2` diagnostics). If an importer mutates the returned instance via `.add_argument(...)`, `parse_args(...)` marks the instance mutated and falls back to `argparse.ArgumentParser.parse_args(...)` so custom arguments continue to work.
  - **Cost**: Retains `import argparse` and ~45 lines of compatibility-shim flag registration and delegation in `__main__.py` solely for Python importers of `create_parser()`, creating a dual-parser surface that must stay synchronized whenever flags change.
  - **How the two parsers are kept identical by test**: Dedicated parity tests in `tests/test_cli_contract_drift.py` and `tests/test_cli_properties.py` assert that:
    1. Registered option strings across `create_parser()._actions` match `cli_flags.registered_flag_names()` exactly (`-h`, `--help`, `--version`, `--config-check`, `--log-level`, `--dry-run`, `--nodry-run`, `--health-port`).
    2. `create_parser().format_help()` equals `render_help_text()` byte-for-byte.
    3. `isinstance(create_parser(), argparse.ArgumentParser)` is `True` and `p.add_argument("--custom")` followed by `p.parse_args(["--custom", "ok"])` succeeds.
    4. Across an explicit matrix and Hypothesis corpus of valid and invalid `argv` inputs (defaults, `--nodry-run`, every Python `int()` `--health-port` form, unknown flags, positionals, bare `--`, `--flagfile`/`--undefok`), `create_parser().parse_args(argv)` matches `cli_flags.parse_cli_flags(argv)` identically in parsed field values, exit codes (`0`/`2`), and `stdout`/`stderr` bytes.
- **Option B — Return the `absl.flags`-backed `CliParser` adapter *(breaking concrete-type change — NOT preserved)***:
  - **Design**: `create_parser()` returns a lightweight `absl.flags`-backed `CliParser` adapter (not an `argparse.ArgumentParser` subclass) exposing `parse_args()`, `format_help()`, and read-only `_actions` (`tuple[_OptionMetadata, ...]`), removing the duplicate `argparse.ArgumentParser` flag registration from `__main__.py`.
  - **Migration note**: Callers invoking `main(argv)`, `create_parser().parse_args(argv)`, `create_parser().format_help()`, or reading `action.option_strings` from `parser._actions` remain compatible. Callers asserting `isinstance(create_parser(), argparse.ArgumentParser)` or calling `.add_argument(...)` break and must instead construct their own `argparse.ArgumentParser` or wrap `main(argv)` / `parse_cli_flags(argv)` directly without mutating the tracker's parser.
- **Recommendation**: **Option B** (or **Break #3 Option B** to remove `create_parser()` entirely) **if** the owner explicitly approves the Principle V break in `spec.md`, because zero in-repo callers rely on `isinstance(..., argparse.ArgumentParser)` or `.add_argument(...)` and avoiding a second parser eliminates dual-parser maintenance; **otherwise keep Option A** as the active default in `contracts/cli.md` so no unauthorized concrete-type break occurs.

### Break #5 — Out-of-Range `--health-port` Diagnostic Text (Optional Change)

- **Current behavior (`4380f24`)**: When `--health-port` parses as a valid Python base-10 integer outside `1`–`65535` (for example `70000`, `99999`, `0`, `-1`), `validate_config` (`src/polymarket_insider_tracker/__main__.py:265-268,280-286`) emits `Configuration validation failed:\n  health_port: Port must be between 1 and 65535, got <N>\n` to `stderr` and exits `2`. This behavior is pinned by `tests/stories/test_cli_lifecycle.py:243-251` (`CLI-06.AC-1`: `assert "Port must be between 1 and 65535, got 70000" in run.output()`) and `tests/test_main.py:337-349` (`assert "health_port" in err` on `main(["--health-port", "99999"])`). Because this message interpolates `<N>`, it is the single CLI configuration-validation message that echoes a supplied integer.
- **Option A — Keep today's message *(active default in contract)***:
  - **Design**: Preserve `health_port: Port must be between 1 and 65535, got <N>` unchanged (`__main__.py:280-286`). State plainly in `contracts/cli.md §5.1` that this one message echoes the supplied integer and is unchanged from today. All existing tests (`tests/stories/test_cli_lifecycle.py:243-251` and `tests/test_main.py:337-349`) remain completely intact with zero weakening or deletion.
  - **Cost**: Zero code or test churn; preserves `CLI-06.AC-1` verbatim. Retains the narrow edge case where an all-numeric value outside `1`–`65535` passed to `--health-port` is echoed in `stderr`.
- **Option B — Make the out-of-range message value-free *(optional breaking change to pinned story clause)***:
  - **Design**: Update `__main__.py:282-285` to emit `  health_port: Port must be between 1 and 65535` (removing `, got <N>`), add a test verifying an out-of-range numeric sentinel passed to `--health-port` is absent from `stdout`/`stderr`, and (only after explicit owner approval) update the pinned `CLI-06.AC-1` story test (`tests/stories/test_cli_lifecycle.py:251`) to assert `"Port must be between 1 and 65535"` and absence of `"70000"` without weakening exit-code or failure assertions.
  - **Migration note**: Automation or story tests matching `, got <N>` on `stderr` for out-of-range `--health-port` values must update to match `health_port: Port must be between 1 and 65535` (exit code `2`, `stderr` stream, and `health_port` field prefix remain unchanged).
- **Recommendation**: **Option A (Keep today's message)** — a TCP port number is not a credible secret surface, the message is explicitly pinned by `CLI-06.AC-1` (`tests/stories/test_cli_lifecycle.py:243-251`), and keeping it preserves existing behavior and story tests without churn.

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
│   └── requirements.md                         # Author-owned spec-quality checklist (22 OPEN rows)
└── tasks.md                                    # Phase 2 output (not created in plan step)
```

### Source Code, Configuration & Tests (planned implementation targets)

```text
pyproject.toml                                  # [project.scripts], description (FR-001), absl-py==2.5.1
uv.lock                                         # Locked resolution adding absl-py==2.5.1
README.md                                       # Headline, CLI options/exit codes, walkthrough, disclosures
.env.example                                    # DETECTOR_DEDUP_WINDOW_SECONDS, HEALTH_HOST, ADMINER_PORT=8081, range fix
docker-compose.yml                              # ADMINER_PORT default 8080 -> 8081 (NFR-014)
CHANGELOG.md                                    # Principle V migration notes (absl-py, v2 proxy, Adminer port)

src/polymarket_insider_tracker/
├── __init__.py                                 # Truthful module docstring (FR-001)
├── cli_flags.py                                # NEW: isolated absl.flags registry, pre-parse guard, _Base10IntParser (int() rules),
│                                               #      _EagerBoolParser, ParsedCliFlags, value-free errors (CliParser if Break #4 Option B)
├── __main__.py                                 # Wire cli_flags, unconditional CLI-over-env validate_config, EPIPE flush->141,
│                                               #      pre-loop KeyboardInterrupt->130, _CompatArgumentParser shim (Break #3/#4 Option A)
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
├── test_main.py                                # Update invalid log-level check to value-free; add invalid-env precedence,
│                                               #   --nodry-run, --flagfile/--undefok rejection, secret non-echo, Option A compat
├── test_main_edges.py                          # Keep runpy & redaction green; add closed-stdin, pre-loop KeyboardInterrupt, EPIPE->141
├── test_cli_contract_drift.py                  # NEW: byte-level --help/--version/banner drift + README/settings/ports/exits + parser parity (NFR-015)
├── test_cli_properties.py                      # NEW: Hypothesis CLI precedence (incl. invalid env), int() port parity, parser parity, secret non-echo & fail-closed properties
├── test_readme_sample.py                       # Remains green against co-updated README sample alert (FR-049/FR-060)
├── test_config.py                              # Add HEALTH_HOST validation & default tests + process-env-over-invalid-dotenv test
├── integration/
│   └── test_newcomer_walkthrough.py            # NEW: deterministic FR-046 walkthrough (0.80 disclosure + 0.40 dry-run sample receipt)
├── alerter/test_formatter.py                   # Verify RESEARCH_DISCLAIMER across all 4 surfaces & both verbosities
├── detector/test_capability_consistency.py     # Strengthen PROHIBITED_TERMS check (keep create_parser check green under Option A)
├── ingestor/test_v2_smoke.py                   # Update custom-path proxy test to assert V2SmokeSource & incompatible-schema
└── ingestor/test_v2_acquisition.py             # Add custom-path proxy V2TradesSource + v1-array fail-closed test
```

**Structure Decision**: Single-package layout under `src/polymarket_insider_tracker/` matching the existing repository. Isolating `absl.flags` registration, pre-parse token guarding, custom parsers, value-free error classification, and fixed-width help rendering into `src/polymarket_insider_tracker/cli_flags.py` keeps `__main__.py` well within `complexipy <= 5`, prevents `runpy.run_module("polymarket_insider_tracker.__main__", run_name="__main__")` from re-defining flags (`tests/test_main_edges.py:166`), and keeps global `absl.flags.FLAGS` completely untouched.

---

## Design by OPEN Requirement ID

Every one of the **22 OPEN** rows in `specs/005-readme-promised-cli/spec.md` (plus the mandatory co-update to delivered row `FR-049` and `FR-022` spelling alignment) is mapped below to its concrete design, authoritative contract, and verification tests.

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

### `FR-033`, `FR-033a`, `FR-033b`, `FR-034` (plus `FR-022` alignment) — Truthful Trade-Ingestion Documentation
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

### `FR-046` — Default Alert-Path Posture & Deterministic Newcomer Walkthrough
- **Design**: Preserve `DETECTOR_ALERT_THRESHOLD=0.80`, slice 004 `FR-002`, owner decision `D2 = R0`, the `0.450` ceiling, and all three disclosure surfaces (`--config-check`, startup log, `/health`) completely unchanged. Add the newcomer walkthrough to `README.md` (mirroring [quickstart.md §2–§3](quickstart.md#2-newcomer-walkthrough--default-unreachable-disclosure-fr-046)) AND add a dedicated deterministic walkthrough test **`tests/integration/test_newcomer_walkthrough.py::test_newcomer_walkthrough_default_disclosure_and_040_dry_run`** sharing the named pinned fixture **`README_WALKTHROUGH_TRADE`** and **`README_WALKTHROUGH_MARKET`** (extracted from / shared with `tests/test_readme_sample.py::_fixture_assessment`: wallet `0x7a3c9e2f0d4b8a61c5e7f3b2d9a0c4e8f1a2f91d`, market `"Will X announce Y by March 2026?"`, category `"science"`, fresh stamped 24h volume `$10,000`, trade `BUY Yes`, `5000` shares @ `$0.65` = `$3,250.00`):
  1. Invokes `main(["--config-check"])` at default `DETECTOR_ALERT_THRESHOLD=0.80` → asserts exit `0` and `Alert Path: unreachable (threshold 0.800, best-case score 0.450, wallet group unqualified_pre_T027)` on `stdout`.
  2. Invokes `main(["--config-check", "--dry-run"])` with `DETECTOR_ALERT_THRESHOLD=0.40` → asserts exit `0`, `Dry Run: True`, and `Alert Path: reachable (threshold 0.400, best-case score 0.450, wallet group unqualified_pre_T027)`.
  3. Runs the deterministic v2-default dry-run pipeline (`wire_journey_pipeline` + `seeded_v2_server` + `FakeAsyncRedis` + local `DatabaseManager` + `FakeAlertChannel`s + real `AlertFormatter(verbosity="detailed")`) with `DETECTOR_ALERT_THRESHOLD=0.40`, `dry_run=True`, `DETECTOR_PERSIST_ASSESSMENTS=true`, feeding `README_WALKTHROUGH_TRADE` against `README_WALKTHROUGH_MARKET`, and asserts together in one test: persisted `risk_assessments` row (`weighted_score == Decimal("0.450")`, `signals_triggered == 1`, `should_alert is True`, `delivery_disposition == "dry_run"`, valid `004.1` evidence envelope), `0` Discord deliveries, `0` Telegram deliveries, `0` Redis `alert:dedup:*` / `alert:ambiguous:*` keys, and the formatter's rendered `plain_text` alert (also printed as the visible walkthrough receipt when invoked with `-s`) matching the `README.md` `<!-- sample-alert:start -->`...`<!-- sample-alert:end -->` block byte-for-byte (including the `FR-060` disclaimer).
- **Verification**: `uv run pytest tests/integration/test_newcomer_walkthrough.py -v -s`, alongside existing `tests/detector/test_alert_path.py` and `tests/detector/test_reachability.py`.

### `FR-060` (and Mandatory Co-Update to Delivered `FR-049`) — Research-Only Statement in Every Formatted Alert & Sample Co-Update
- **Design**: Define `RESEARCH_DISCLAIMER = "Heuristic research signals are evidence for investigation, not proof of illegal activity or financial advice."` in `src/polymarket_insider_tracker/alerter/formatter.py` and render it in `plain_text`, `discord_embed["footer"]["text"]`, `telegram_markdown` (MarkdownV2-escaped italic), and `body` across both `"compact"` and `"detailed"` verbosity modes. Update `README.md:199-213` sample alert block in the same commit so `tests/test_readme_sample.py` stays green. Strengthen `tests/detector/test_capability_consistency.py:817-832` so it asserts `RESEARCH_DISCLAIMER` is present on every surface AND asserts zero `PROHIBITED_TERMS` appear outside the exact disclaimer text. See [contracts/alert-formatting.md §1–§2](contracts/alert-formatting.md#1-canonical-research-only-disclaimer-fr-060).
- **Verification**: `tests/test_readme_sample.py`, `tests/alerter/test_formatter.py` (all 4 surfaces × both verbosities), and strengthened `tests/detector/test_capability_consistency.py`.

### `FR-055`, `FR-056`, `FR-057`, `FR-058`, `FR-061` — Installed Flat CLI on `absl-py==2.5.1`
- **Design**:
  - Add `[project.scripts]` entry `polymarket-insider-tracker = "polymarket_insider_tracker.__main__:main"` and `"absl-py==2.5.1"` in `pyproject.toml`, locked to `absl-py==2.5.1` in `uv.lock`.
  - Create `src/polymarket_insider_tracker/cli_flags.py` implementing:
    - Isolated `_FlagBundle` template (`copy.deepcopy(flags.FLAGS)` + `remove_flag_values(list(fv))`, zero mutation of global `flags.FLAGS`, verified `0` errors under `mypy --strict` and `pyright 1.1.411` in [research.md §1](research.md#1-proposed-absl-py-dependency-exact-pinning--strict-typing)), registering ONLY the 6 supported flags (`-h`/`--help` and `--version` via `_EagerBoolParser` on `flags.Flag(..., boolean=True)` under Break #2 Option A, `--config-check`, `--log-level`, `--dry-run`, and `--health-port` via `_Base10IntParser` calling Python `int(argument)` directly so every base-10 string accepted by `argparse` `type=int` at `__main__.py:99` works identically and `0x`/`0o`/`0b`/empty/float tokens fail closed).
    - **Stage 1 pre-parse guard** over **every** token in `argv` rejecting `--flagfile`, `-flagfile`, `--undefok`, `-undefok` (with or without `=value`) before `FlagValues.__call__` (closing 100% of Abseil routes, verified in [research.md §4](research.md#4-closing-every-route-to---flagfile-and---undefok-plus-unknown-flags--positionals)).
    - **Stage 2 pre-parse normalization**: under Break #1 Option A, expands unambiguous positive long-flag prefixes (`--dry`, `--conf`, etc.) and rejects ambiguous prefixes (`--h`, `--he`); forbids single-dash long names (`-dry-run`, `-log-level`, `-h=...`, `-noh`, `--noh`) while keeping `-h` and value tokens after `--log-level`/`--health-port` (such as `--health-port -1`); splits at `--` so bare `--` and `-- <tokens>` fail closed unless preceded by eager `--help`/`--version` (Option A).
    - **Stage 3 & 4 value-free error classification**: catches `(flags.Error, ValueError)` and rejects non-empty `remaining[1:]` / `--`, mapping every failure to the exact value-free `CliUsageError` message table in [contracts/cli.md §5.1](contracts/cli.md#51-exact-value-free-cli-usage-error-messages-stderr-exit-2--new-in-005) — NEVER echoing supplied values, raw unknown tokens, positional args, or `str(exc)`.
    - Public surface: `ParsedCliFlags`, `CliUsageError`, `parse_cli_flags(argv)`, `registered_flag_names()`, `render_help_text()`.
  - Update `src/polymarket_insider_tracker/__main__.py`:
    - **Unconditional CLI-over-environment precedence**: `validate_config(health_port=None, *, log_level=None, dry_run=None) -> Settings | None` checks `_validate_health_port(health_port)` first (preserving exact `CLI-06.AC-1` out-of-range message under Break #5 Option A default, citing `tests/stories/test_cli_lifecycle.py:243-251` and `tests/test_main.py:337-349`), clears settings cache, and when any CLI override is supplied constructs `Settings(**overrides)` via typed `_SettingsOverrides` (`HEALTH_PORT`, `LOG_LEVEL`, `DRY_RUN`) so valid CLI flags win **before** `pydantic-settings` validates invalid process-env or `.env` values (when no overrides are supplied, calls `get_settings()` so existing `monkeypatch.setattr(cli, "get_settings", ...)` tests stay green).
    - **Break #3 Option A + Break #4 Option A compatibility (active default)**: `main()` parses exclusively via `cli_flags.parse_cli_flags()`, while `create_parser() -> argparse.ArgumentParser` returns `_CompatArgumentParser` (a real `argparse.ArgumentParser` compatibility shim kept identical to `cli_flags` by parity tests, defaulting `args.dry_run = False` plus `args.dry_run_override: bool | None = None`, preserving `isinstance(..., argparse.ArgumentParser)` and `.add_argument(...)`), and `apply_cli_overrides(settings, args)` accepts both `argparse.Namespace` and `ParsedCliFlags`.
    - **Clean `BrokenPipeError` (`EPIPE`) stdout helper**: `_write_stdout_and_exit(text: str) -> NoReturn` writes and calls `sys.stdout.flush()`; on `BrokenPipeError`, safely redirects fd `1` to `os.devnull` (when backed by a real OS fd) so CPython interpreter shutdown emits zero `Exception ignored` messages on `stderr`, and exits `EXIT_BROKEN_PIPE` (`141`, `128 + SIGPIPE`).
    - **Pre-loop `KeyboardInterrupt`**: wrap `main()` body in `except KeyboardInterrupt: sys.exit(EXIT_INTERRUPTED)` (`130`).
    - Never import `absl.app` or `absl.logging`, guaranteeing zero `ABSLHandler` interference (`NFR-001`) and zero exposure of `absl.app`/`absl.logging` flags.
    - Document complete options, defaults, env fallbacks, precedence, and exit codes (`0`, `1`, `2`, `130`, `143`; plus `141` and OS signal dispositions in `contracts/cli.md`) in `--help`, `README.md`, and [contracts/cli.md](contracts/cli.md).
- **Verification**: Updated `tests/test_main.py`, `tests/test_main_edges.py`, `tests/stories/test_cli_lifecycle.py`, `tests/detector/test_capability_consistency.py`, plus new `tests/test_cli_contract_drift.py` (raw `bytes` parity) and `tests/test_cli_properties.py` (Hypothesis precedence over valid+invalid env, value-free secret non-echo, banned directives, syntax edge cases), plus subprocess smoke of both `polymarket-insider-tracker` and `python -m polymarket_insider_tracker`.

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
- **Design**: Ordinary pytest tests in `tests/test_cli_contract_drift.py` (comparing raw UTF-8 `bytes` for `--help`, `--version`, and `print_banner()`, and checking README CLI options, all 5 exit codes `0`/`1`/`2`/`130`/`143`, settings, and ports via `markdown-it-py`) and property-based tests in `tests/test_cli_properties.py` (`hypothesis`), automatically run under `scripts/verify.py --profile compatibility` and CI. Zero new homemade checker or gate scripts ([contracts/configuration-and-operations.md §6](contracts/configuration-and-operations.md#6-automated-help--readme--contract-drift-check-nfr-015)).

---

## Complexity Tracking & Technical Risks

No constitutional violations exist. Key technical risks identified in [research.md](research.md) and their planned mitigations:

| Risk / Constraint | Root Cause (Verified) | Mitigation in This Plan |
|---|---|---|
| `mypy --strict` rejects `flags.FlagValues()` with `[no-untyped-call]` | `absl/flags/_flagvalues.py:111` omits `-> None` on `__init__` in `absl-py==2.5.1`. | Create the isolated template once via `copy.deepcopy(flags.FLAGS)` + `remove_flag_values(list(fv))` and read values via `FlagHolder[T].value`; verified `0` errors in both `mypy --strict` and `pyright 1.1.411` (`research.md §1`). |
| Subclassing `flags.BooleanFlag` fails Pyright strict (`reportUnknownMemberType`) | `BooleanFlag.__init__` accepts untyped `**args` in `absl-py==2.5.1`. | Use `_EagerBoolParser(flags.BooleanParser)` passed into `flags.Flag(..., boolean=True)`; verified `0` errors in both `mypy --strict` and `pyright 1.1.411` (`research.md §1`). |
| `--log-level --flagfile=<path>` still opens `<path>` in stock `absl.flags` | `read_flags_from_files` (`_flagvalues.py:1286-1299`) only skips non-`-`-prefixed value tokens. | Stage 1 pre-parse guard scans **every** `argv` token unconditionally and rejects `--flagfile`/`-flagfile`/`--undefok`/`-undefok` (exact or `=...`) before `FlagValues.__call__` (`research.md §4`). |
| `--no<bool>=<value>` raises raw `ValueError`, not `flags.Error`, and `absl.flags` exceptions echo raw user input | `absl/flags/_flagvalues.py:861-862` raises `ValueError`; `IllegalFlagValueError` / `UnrecognizedFlagError` interpolate supplied tokens. | Catch `(flags.Error, ValueError)` in `parse_cli_flags()` and map strictly to fixed value-free messages (`contracts/cli.md §5.1`), never emitting `str(exc)` or user input. |
| Today's `validate_config` rejects invalid env/`.env` values before applying CLI overrides | `__main__.py:271-296,759-786` calls `get_settings()` before setting `health_port`/`dry_run`/`log_level`. | Pass CLI overrides via `_SettingsOverrides` `TypedDict` into `Settings(**overrides)` before field validation (`research.md §9.1`). |
| `BrokenPipeError` during shutdown flush prints `Exception ignored` to `stderr` | CPython flushes buffered `sys.stdout` during interpreter teardown even if `write()` caught `BrokenPipeError`. | Explicitly `flush()` inside `try`, redirect fd `1` to `os.devnull` on `BrokenPipeError` (when OS-fd-backed), and exit `141` (`research.md §9.3`). |
| `complexipy <= 5` cognitive complexity gate across all files | Combining pre-parse checks, prefix expansion, `absl.flags` parsing, and `_CompatArgumentParser` in large functions would exceed complexity 5. | Split `cli_flags.py` and `__main__.py` compatibility helpers into small single-purpose functions (`<= 3` cognitive complexity each). |
| `absl-py==2.5.1` on CPython 3.12 and 3.13 | Probes executed locally on CPython 3.11; 3.12/3.13 attested by `METADATA` classifiers. | Verified during implementation by running `scripts/verify.py --profile compatibility` across 3.11, 3.12, and 3.13 in CI. |
| Existing story gate `CLI-06.AC-1` expects `"Port must be between 1 and 65535, got 70000"` | `tests/stories/test_cli_lifecycle.py:243-251` and `tests/test_main.py:337-349`. | Use `_Base10IntParser` calling Python `int(argument)` directly without absl range bounds (preserving exact `argparse` `type=int` rules at `__main__.py:99`, rejecting `0x`/`0o`/`0b`/empty/float tokens as value-free Class 7) and preserve `validate_config(health_port=...)` as the `1–65535` range validator (Break #5 Option A default). |
| `PROHIBITED_TERMS` substring check collides with negated disclaimer words | `tests/detector/test_capability_consistency.py:63-69,817-832`. | Strengthen test to assert `RESEARCH_DISCLAIMER` presence on all surfaces, then verify zero `PROHIBITED_TERMS` remain outside the exact disclaimer text. |
