# Interface Contract: Command-Line Interface (`polymarket-insider-tracker`)

**Feature**: `specs/005-readme-promised-cli`
**Date**: 2026-12-14
**Governing Requirements**: `FR-001`, `FR-008`, `FR-055`, `FR-056`, `FR-057`, `FR-058`, `FR-061`, `NFR-001`, `NFR-015`
**Command-Line Library**: `absl-py==2.5.1` (`absl.flags` on an isolated `FlagValues` instance with a pre-parse token guard and custom parsers; see [research.md](../research.md))

**Provenance convention**: Every behavioral statement in this contract is explicitly labeled either:
- **unchanged from today (`<path>:<line>`)** — behavior already present at baseline revision `4380f24`, or
- **new in 005** — behavior introduced or altered by feature `005-readme-promised-cli`.

**Owner decisions (2026-12-14, `PIT-DEC-007`, decisions ledger row 191; codified in `spec.md` `FR-058` & `FR-061`; `absl-py` adoption `PIT-DEC-004`, `PIT-DEC-006`)**: This contract specifies the **single chosen behavior** authorized under Constitution Principle V — `#1` rejects `argparse` prefix abbreviations as unknown flags (no ambiguous-prefix error class), `#2` preserves eager left-to-right `--help`/`-h` and `--version` ordering (with unknown flags and positionals deferred by `absl.flags`), `#3` & `#4` remove `create_parser()` and `import argparse` from `__main__.py` completely (no `argparse` shim, no `CliParser` adapter, no second parser) and replace them with the typed `cli_flags` API (`parse_cli_flags`, `ParsedCliFlags`, `registered_flag_names`, `render_help_text`, `CliUsageError`) plus `apply_cli_overrides(settings, parsed)`, and `#5` keeps today's out-of-range `--health-port` diagnostic message (`health_port: Port must be between 1 and 65535, got <N>`) unchanged. See [plan.md](../plan.md#owner-decision-record--cli-compatibility--diagnostics).

---

## 1. Entry Points & Synopsis

Both invocations execute the exact same entry point (`polymarket_insider_tracker.__main__:main`), accept the exact same flat set of flags, produce byte-for-byte identical `stdout`/`stderr` output (always naming `polymarket-insider-tracker` as the program name in `--help`, `--version`, and CLI error prefixes), and return identical exit codes:

```text
polymarket-insider-tracker [OPTIONS]
python -m polymarket_insider_tracker [OPTIONS]
```

- **Installed console script `polymarket-insider-tracker`** via `[project.scripts]` in `pyproject.toml`: **new in 005** (`FR-055`, `FR-061`; at `4380f24`, `pyproject.toml:1-20` defines no `[project.scripts]` table).
- **Module invocation `python -m polymarket_insider_tracker`**: **unchanged from today** (`src/polymarket_insider_tracker/__main__.py:772-805`).
- **Flat command shape (zero sub-commands)**: **unchanged from today** (`src/polymarket_insider_tracker/__main__.py:53-104`; affirmed by `FR-061`). Operational repository scripts (`scripts/runtime_services.py`, `scripts/trades_smoke.py`, `scripts/verify.py`) remain separate repository scripts: **unchanged from today** (`scripts/runtime_services.py:337-389`, `scripts/trades_smoke.py:371-434`, `scripts/verify.py:347-387`).
- **Positional arguments and `--` separator**: Forbidden. When no eager help or version fires (§2.3), any non-flag positional token in standalone argument position (not consumed as the value of `--log-level` or `--health-port`; including `-` or a space-separated word after a boolean flag such as `--dry-run false`), bare `--`, or `--` followed by tokens fails closed with a value-free error on `stderr`, empty `stdout`, and exit code `2` (`EXIT_CONFIG_ERROR`): **unchanged from today** for rejecting positionals and bare `--` with exit `2` on `stderr` (`src/polymarket_insider_tracker/__main__.py:59-104,778-779` via `argparse`; verified in [research.md §6](../research.md#6-providing---version--eager-helpversion-ordering-without-abbreviations)), **new in 005** for explicit pre-/post-`FlagValues` rejection under `absl-py` and value-free wording. Under preserved eager help/version ordering (`#2`), `--help extra`, `extra --help`, `--version extra`, `extra --version`, `--help --`, `--version --`, `--help --log-level --`, and `--unknown --help --` fire eager help/version (exit `0`), whereas `-- --help` and `-- --version` fail closed with Class 10 (exit `2`), `--unknown --` (and `--he --`, `-dry-run --`, `--unknown -- --help`) fails closed with Class 3 (unknown flag, exit `2`) because Stage 3 reports pre-`--` unknown flags before Stage 4 can assign Class 10, and `--log-level --`, `--health-port --`, `--log-level -- --help`, and `--log-level -- INFO` fail closed with Class 4 (missing value, exit `2`) because Stage 2 splits at `--` before value-token skipping.

---

## 2. Supported Flags & Precedence

All supported flags are registered on an isolated `absl.flags.FlagValues` instance in `src/polymarket_insider_tracker/cli_flags.py` (**new in 005**). Repeated occurrences of any supported flag follow last-wins semantics: **unchanged from today** (`argparse` default behavior; preserved by `absl.flags.Flag` `allow_overwrite=True`, verified in [research.md §3](../research.md#3-flag-value-parsing-edge-cases--custom-base-10-integer-parser)).

### 2.1 Unconditional Precedence Rule (Valid CLI Flag Wins Over Invalid Environment / `.env`)

For every option with an environment-variable fallback (`--log-level`, `--dry-run`, `--health-port`):

```text
CLI flag  >  environment variable (process environment > .env file)  >  built-in default
```

- **Plain statement about today (`4380f24`)**: Today's code does **NOT** implement unconditional CLI-over-environment precedence when the lower-precedence environment or `.env` value is invalid. At `4380f24`, `validate_config(health_port=args.health_port)` (`src/polymarket_insider_tracker/__main__.py:271-296`) calls `get_settings()` (`__main__.py:290` → `Settings()` at `src/polymarket_insider_tracker/config.py:534`), which validates `LOG_LEVEL`, `DRY_RUN`, and `HEALTH_PORT` from process environment / `.env` **before** assigning `settings.health_port = health_port` (`__main__.py:291-292`) and **before** `main()` calls `apply_cli_overrides(settings, args)` (`__main__.py:759-770,786`). Consequently, at `4380f24`, `LOG_LEVEL=invalid ... --log-level INFO`, `DRY_RUN=notabool ... --dry-run`, and `HEALTH_PORT=99999 ... --health-port 8080` all fail settings validation with exit `2` instead of honoring the valid CLI flag.
- **Unconditional precedence in Feature 005** (**new in 005**): `validate_config(health_port=..., log_level=..., dry_run=...)` passes every supplied CLI override into `Settings(**overrides)` via typed alias keys (`HEALTH_PORT`, `LOG_LEVEL`, `DRY_RUN`; verified in [research.md §9.1](../research.md#91-unconditional-cli-over-environment-precedence-finding-1)). Because `pydantic-settings`'s default `BaseSettings.settings_customise_sources` order is `(init_settings, env_settings, dotenv_settings, file_secret_settings)` (unoverridden on `Settings`, which configures `.env` loading at `src/polymarket_insider_tracker/config.py:443-448`), `init_settings` overrides both `env_settings` and `dotenv_settings` **before** field validation runs, and valid `env_settings` overrides invalid `dotenv_settings` before field validation runs.
  - **`--log-level <VALID>`** with invalid `LOG_LEVEL` in process env or `.env` (e.g. `LOG_LEVEL=invalid` or `LOG_LEVEL=debug`): invalid env/`.env` `LOG_LEVEL` is ignored; `settings.log_level` is `<VALID>` (exit `0` on `--config-check`, or pipeline runs with `<VALID>`).
  - **`--dry-run` / `--dry-run=true` / `--nodry-run` / `--dry-run=false`** with invalid `DRY_RUN` in process env or `.env` (e.g. `DRY_RUN=maybe`): invalid env/`.env` `DRY_RUN` is ignored; `settings.dry_run` is `True` (or `False` for `--nodry-run`/`--dry-run=false`).
  - **`--health-port <1..65535>`** with invalid `HEALTH_PORT` in process env or `.env` (e.g. `HEALTH_PORT=abc` or `HEALTH_PORT=99999`): invalid env/`.env` `HEALTH_PORT` is ignored; `settings.health_port` is `<PORT>`.
  - **Out-of-range CLI `--health-port`** (e.g. `--health-port 70000` with valid `HEALTH_PORT=8080`): CLI still wins and fails immediately in `_validate_health_port` (`__main__.py:265-268,280-286`) with `Configuration validation failed:\n  health_port: Port must be between 1 and 65535, got 70000` (exit `2`, **unchanged from today**; preserved per owner decision `#5`, `PIT-DEC-007`, pinned by `tests/stories/test_cli_lifecycle.py:243-251` and `tests/test_main.py:337-349`).
  - **Unrelated invalid settings still fail**: Overriding one flag (for example `--log-level INFO`) never masks an unrelated invalid or missing setting (such as missing `DATABASE_URL` or invalid `HEALTH_PORT` when `--health-port` was omitted).
  - **Verification tests (planned)**: Explicit unit tests in `tests/test_main.py` and `tests/test_config.py` covering all three flags against both invalid process env and invalid `.env` values (plus valid process env over invalid `.env`), plus Hypothesis precedence properties in `tests/test_cli_properties.py`.
- **CLI-over-valid-environment precedence for `--log-level`, `--dry-run` (`True`), and `--health-port`**: **unchanged from today** (`src/polymarket_insider_tracker/__main__.py:291-292,759-770`; `tests/test_main.py:323-335,577-608`).
- **Explicit boolean negation `--nodry-run` / `--dry-run=false` overriding `DRY_RUN=true`**: **new in 005**.

### 2.2 Flag Reference Table

| Flag & Aliases | Value Syntax | Type | Allowed Values | Default | Env Fallback | Precedence | Invalid Value Behavior (Value-Free `stderr`, Exit `2`, When No Eager Help/Version Fires; See §2.3) | Provenance |
|---|---|---|---|---|---|---|---|---|
| `-h`, `--help` | `-h`, `--help`, `--nohelp`, or `--help=<BOOL>` (no `-h=...`, no `-noh`, no `--h`, no `--noh`, no abbreviated prefixes, no space-separated value) | Boolean | `true`/`false`/`t`/`f`/`1`/`0` (case-insensitive with `--help=`) | `false` | None | CLI only; runs before config validation; eager left-to-right with `--version` (`#2`) | `--help=<bad>` → §5.1 Class 7; `--nohelp=<any>` → §5.1 Class 8; `-h=<any>`, `-noh`, `--noh`, `--h`, `--he`, `--hel` → §5.1 Class 3; `--help false` / `-h false` → eager help (exit `0`) | `-h`/`--help` prints help to `stdout` & exits `0`: **unchanged from today** (`__main__.py:59-70,779`; `tests/test_main.py:629-640`). `--nohelp`/`--help=bool`, exact text, value-free errors, prefix rejection (`#1`): **new in 005**. |
| `--version` | `--version`, `--noversion`, or `--version=<BOOL>` (no abbreviated prefixes, no space-separated value) | Boolean | `true`/`false`/`t`/`f`/`1`/`0` (case-insensitive with `--version=`) | `false` | None | CLI only; runs before config validation; eager left-to-right with `--help` (`#2`) | `--version=<bad>` → §5.1 Class 7; `--noversion=<any>` → §5.1 Class 8; `--ver` → §5.1 Class 3; `--version false` → eager version (exit `0`) | `--version` prints `polymarket-insider-tracker 0.1.0\n` to `stdout` & exits `0` before config load: **unchanged from today** (`__main__.py:72-76`; `tests/test_main.py:641-648`). `--noversion`/`--version=bool`, value-free errors, prefix rejection (`#1`): **new in 005**. |
| `--config-check` | `--config-check`, `--noconfig-check`, or `--config-check=<BOOL>` (no abbreviated prefixes, no space-separated value) | Boolean | `true`/`false`/`t`/`f`/`1`/`0` (case-insensitive with `--config-check=`) | `false` | None | CLI only | `--config-check=<bad>` → §5.1 Class 7; `--noconfig-check=<any>` → §5.1 Class 8; `--config-check false` → §5.1 Class 9; `--conf` → §5.1 Class 3 | Flag name & offline validation behavior: **unchanged from today** (`__main__.py:78-82,299-331,793-794`). `--noconfig-check`/`--config-check=bool`, value-free errors, prefix rejection (`#1`): **new in 005**. |
| `--log-level` | `--log-level <LEVEL>` or `--log-level=<LEVEL>` (no abbreviated prefixes) | String enum (case-sensitive) | `DEBUG`, `INFO`, `WARNING`, `ERROR`, `CRITICAL` | `INFO` (flag default `None` defers to env/default) | `LOG_LEVEL` | `--log-level` > `LOG_LEVEL` > `INFO` (even if env/`.env` is invalid) | Missing value at end of `argv` or immediately before `--` (e.g. `--log-level`, `--log-level --`, `--log-level -- --help`, `--log-level -- INFO`) → §5.1 Class 4 (`flag --log-level requires a value`); invalid/lowercase/flag-like next token other than `--`, or inline `--log-level=--` (e.g. `debug`, `INVALID`, `--dry-run`, `--log-level=--`) → §5.1 Class 5 (never echoes supplied value); `--log` → §5.1 Class 3 | Flag name, allowed values, case sensitivity, `LOG_LEVEL` fallback, `INFO` default, exit `2`: **unchanged from today** (`__main__.py:84-89,768-769`; `config.py:460-464`). Overriding invalid env/`.env`, value-free error text, prefix rejection (`#1`): **new in 005**. |
| `--dry-run` / `--nodry-run` | `--dry-run`, `--nodry-run`, or `--dry-run=<BOOL>` (no abbreviated prefixes, no space-separated value) | Boolean | `true`/`false`/`t`/`f`/`1`/`0` (case-insensitive with `--dry-run=`) | `false` (CLI override `None` defers to env/default) | `DRY_RUN` | `--dry-run`/`--nodry-run` > `DRY_RUN` > `false` (even if env/`.env` is invalid) | `--dry-run=<bad>` → §5.1 Class 7; `--nodry-run=<any>` → §5.1 Class 8; `--no-dry-run`, `--dry` → §5.1 Class 3; `--dry-run false` → §5.1 Class 9 | `--dry-run` enabling dry-run mode, `DRY_RUN` fallback, `false` default: **unchanged from today** (`__main__.py:91-95,766-767`; `config.py:472-476`). `--nodry-run` / `--dry-run=false`, overriding invalid env/`.env`, value-free errors, prefix rejection (`#1`): **new in 005**. |
| `--health-port` | `--health-port <PORT>` or `--health-port=<PORT>` (no abbreviated prefixes) | Python base-10 integer (`int(text)` rules, matching `argparse` `type=int` at `__main__.py:99`) | Integer in `1`–`65535` (inclusive); any form `int(text)` parses (`8080`, `+8080`, `-1`, `8_080`, `' 8080 '`, `08080`) is accepted by the parser and then range-checked | `8080` (flag default `None` defers to env/default) | `HEALTH_PORT` | `--health-port` > `HEALTH_PORT` > `8080` (even if env/`.env` is invalid) | Missing value at end of `argv` or immediately before `--` (e.g. `--health-port`, `--health-port --`) → §5.1 Class 4 (`flag --health-port requires a value`); any token rejected by Python `int(text)` (`abc`, `0x1f90`, `0o17620`, `0b1010`, `""`, `8080.0`, `--config-check`, `--health-port=--`) → §5.1 Class 6 (never echoes supplied value); `--hea` → §5.1 Class 3. Valid `int(text)` integer outside `1`–`65535` (e.g. `0`, `-1`, `70000`, `99999`) → `Configuration validation failed:\n  health_port: Port must be between 1 and 65535, got <N>\n` to `stderr`, exit `2` (unchanged from today; preserved per owner decision `#5`, `PIT-DEC-007`) | Flag name, Python `int(text)` base-10 parsing (`type=int`), `1`–`65535` range, `HEALTH_PORT` fallback, `8080` default, out-of-range `stderr` message (`CLI-06.AC-1`), exit `2`: **unchanged from today** (`__main__.py:97-102` [`type=int` at `:99`], `__main__.py:265-268,280-286`; `config.py:465-471`; `tests/stories/test_cli_lifecycle.py:243-251`; `tests/test_main.py:337-349`). Overriding invalid env/`.env`, value-free parser error text, prefix rejection (`#1`): **new in 005**. |

### 2.3 Exact Syntax Edge Cases & Multi-Error Selection Rules

Every parsing edge case has one single deterministic outcome (**new in 005** unless marked unchanged):

1. **No automatic underscore aliasing**: `--config_check`, `--log_level`, `--dry_run`, `--health_port` are rejected as unknown flags (§5.1 Class 3, exit `2`) when no eager `--help`/`--version` fires: **unchanged from today** (`__main__.py:72-102`; verified under `absl.flags` in [research.md §2](../research.md#2-hyphenated-flag-names-and-how-they-are-read)).
2. **Separated boolean values** (e.g. `--dry-run false`, `--dry-run true`, `--config-check false`): Boolean flags **never** consume a separate space-separated token (`_flagvalues.py:853-854`). The following token (`false`, `true`) is an unexpected positional argument in standalone argument position and fails closed with §5.1 Class 9 (exit `2`, `stderr`, empty `stdout`) when Stage 1 passes, Stage 3 succeeds without eager `--help`/`--version`, and no standalone `--` is present (for example, `--dry-run false --` succeeds in Stage 3 and hits Stage 4 Class 10 first). For `--help false`, `-h false`, or `--dry-run false --help`, `_parse_args` evaluates `--help`/`-h` eagerly (`_flagvalues.py:890`), printing `--help` and exiting `0` (`#2`).
3. **`-h` forms**: Only exact bare `-h` is accepted as the short alias for `--help`. `-h=true`, `-h=false`, `-h=invalid`, `-noh`, `--noh`, `--noh=true`, `-hh`, `--h`, and `--h=...` are mapped by Stage 2 to an unmatchable unknown-flag sentinel and rejected as unknown flags (§5.1 Class 3, exit `2`) when no eager `--help`/`--version` fires.
4. **Bare `--` and `-- <tokens>`**:
   - **Class 10 requires Stage 1 to pass and Stage 3 to succeed without firing eager `--help`/`--version`** (no Stage 1 banned directive anywhere in `argv` — including after `--`, so `-- --flagfile=x` fails in Stage 1 with Class 1 — and no Stage 3 known-flag error [Classes 4–8] or Stage 3 deferred unknown-flag error [Class 3] on the pre-`--` slice). Only when Stage 3 succeeds without eager help/version are bare `--` (e.g. `polymarket-insider-tracker --`, `polymarket-insider-tracker --config-check --`) and `-- <tokens>` (e.g. `-- --help`, `-- --version`, `-- extra`, `--config-check -- extra`, `extra --`, `--dry-run false --`) rejected in Stage 4 with §5.1 Class 10 (`unexpected '--' separator (this command accepts options only)`, exit `2`, `stderr`, empty `stdout`): exit `2` is **unchanged from today** (`argparse` at `4380f24`, verified in [research.md §6](../research.md#6-providing---version--eager-helpversion-ordering-without-abbreviations)); value-free wording is **new in 005**. (Positionals before `--`, such as `extra --` or `--dry-run false --`, do not fail Stage 3, so Stage 4 step 1 assigns Class 10 before step 2 checks `remaining[1:]`.)
   - **Pre-`--` unknown flags fail Stage 3 with Class 3 before Stage 4 runs**: For `--unknown --` (and similarly `--he --`, `-dry-run --`, `--unknown -- --help`), Stage 1 passes, Stage 2 splits before `--` leaving the unknown flag in the pre-`--` slice (`saw_double_dash = True`), and Stage 3 raises `UnrecognizedFlagError` (**§5.1 Class 3**, exit `2`, `stderr`, empty `stdout`) — Stage 4 is never reached and Class 10 is NOT assigned.
   - `--help --`, `--version --`, `--help --log-level --`, and `--unknown --help --`: fire eager `--help` / `--version` in Stage 3 before reaching `--` and exit `0` (`#2`, matching `4380f24`). Bare `-- --help` and `-- --version` (with no Stage 1 banned directive) fail closed in Stage 4 with Class 10 (exit `2`, `stderr`, empty `stdout`) because Stage 2 splits at `--` so Stage 3 sees an empty pre-`--` slice and succeeds.
   - **`--` directly after a value-taking flag** (`--log-level --`, `--health-port --`, `--log-level -- --help`, `--log-level -- INFO`): the token position immediately after exact `--log-level` or exact `--health-port` is **NOT exempt** from the Stage 2 `--` split. Stage 2 truncates at the first `--` before applying value-token skipping, leaving `--log-level` or `--health-port` with no following token in the pre-`--` slice, so Stage 3 reports **§5.1 Class 4** (`flag --log-level requires a value` / `flag --health-port requires a value`, exit `2`, `stderr`, empty `stdout`) — matching `argparse` at `4380f24` (`expected one argument`, verified in [research.md §6](../research.md#6-providing---version--eager-helpversion-ordering-without-abbreviations) Probe 6B & 6C). By contrast, inline `--log-level=--` and `--health-port=--` contain no standalone `--` token, so Stage 2 does not split and Stage 3 fails value parsing with §5.1 Class 5 (`--log-level=--`) or Class 6 (`--health-port=--`), exit `2`, `stderr`, empty `stdout` (also matching `argparse` at `4380f24`).
5. **Missing value at end of `argv`, before `--`, or followed by another flag**:
   - `--log-level` or `--health-port` as the **last** token in `argv` **or immediately followed by standalone `--`** (`--log-level`, `--health-port`, `--log-level --`, `--health-port --`, `--log-level -- --help`, `--log-level -- INFO`): **§5.1 Class 4** (`flag --log-level requires a value` / `flag --health-port requires a value`, exit `2`, `stderr`, empty `stdout`) — matching `argparse` at `4380f24` (Probe 6B & 6C).
   - `--log-level` followed by another flag token **other than standalone `--`** (e.g. `--log-level --dry-run`, `--log-level -h`, `--log-level --help`), or inline `--log-level=--`: consumes the token as `--log-level`'s value (`_flagvalues.py:806-810,855-856`) and fails enum validation with §5.1 Class 5 (exit `2`, `stderr`, empty `stdout`, value-free). Exception: if the next token is `--flagfile`/`-flagfile`/`--undefok`/`-undefok` (with or without `=...`), Stage 1 rejects it first with §5.1 Class 1 or Class 2 (exit `2`, `stderr`, empty `stdout`) before Stage 2 or `FlagValues.__call__` ever runs.
   - `--health-port` value syntax (exact Python `int(text)` base-10 preservation, **unchanged from today** at `__main__.py:97-102` [`type=int` at `:99`]; probed in [research.md §3](../research.md#3-flag-value-parsing-edge-cases--custom-base-10-integer-parser)): `_Base10IntParser` calls Python `int(argument)` directly so every base-10 string `int(text)` accepts works identically to `4380f24` — `8080`, `+8080`, `8_080`, `' 8080 '`, and `08080` all parse as `8080`, and `-1` parses as `-1` and then fails `validate_config` with `Configuration validation failed:\n  health_port: Port must be between 1 and 65535, got -1\n` (exit `2`, **unchanged from today**, preserved per owner decision `#5`, `PIT-DEC-007`, when no CLI usage error or eager help/version fires). Every non-`--` value token rejected by Python `int(text)` — `0x1f90`, `0o17620`, `0b1010`, `""`, `8080.0`, `abc`, inline `--health-port=--`, and non-`--` flag-like next tokens such as `--config-check` or `--version` — fails `_Base10IntParser` with §5.1 Class 6 (exit `2`, `stderr`, empty `stdout`, value-free). Standalone `--` immediately after `--health-port` (`--health-port --`) hits Class 4 (missing value, exit `2`, `stderr`, empty `stdout`) via Stage 2's unconditional `--` split. No stricter integer syntax is introduced.
6. **Abbreviated long flags rejected as unknown flags (`#1`, break approved 2026-12-14, `PIT-DEC-007`)**:
   - Prefix expansion is **not** performed. Every abbreviated long flag — `--dry`, `--conf`, `--ver`, `--log`, `--hea`, `--hel`, `--he`, `--h` (with or without `=value`) — in standalone pre-`--` flag position is an unknown flag rejected with §5.1 Class 3 (`unknown flag (supported flags: ...)`, exit `2`, `stderr`, empty `stdout`) when Stage 1 passes (no banned `--flagfile`/`--undefok` directive), no eager `--help`/`-h` or `--version` fires, and no Stage 3 known-flag parse error (Classes 4–8, earlier or later in the pre-`--` slice, e.g. `--he --log-level INVALID` or `--log-level INVALID --he`) takes precedence (see item 8 below). There is no "ambiguous prefix" error class.
7. **`--help` / `--version` eager left-to-right ordering (`#2`, preserved 2026-12-14, `PIT-DEC-007`) — exact firing condition & outcomes without abbreviations**:
   - `-h`/`--help` and `--version` use `_EagerBoolParser` on `flags.Flag(..., boolean=True)`. Inside `FlagValues._parse_args` (`absl/flags/_flagvalues.py:803-913`), known flags execute `flag.parse(value)` immediately left-to-right (`:890`), while unknown flags (`flag is None`) and positional tokens are **deferred** to `unparsed_names_and_args` (`:814-816,894`) and only raised as `UnrecognizedFlagError` after the loop finishes (`:737-741`).
   - **Exact firing condition (defined in terms of Stages 1–3 below)**: An eager help or version **fires** on `argv` if and only if:
     1. **Stage 1 passes**: no token anywhere in `argv` is a banned Abseil directive (`--flagfile`, `-flagfile`, `--undefok`, `-undefok`, exact or `=...`); **and**
     2. **Stage 2 pre-`--` slice contains an eager trigger in flag position**: at least one token strictly before the first standalone `--` (if any), and NOT consumed as the space-separated value of an immediately preceding exact `--log-level` or exact `--health-port`, is a true help trigger (`-h`, `--help`, or `--help=<TRUE>`) or true version trigger (`--version` or `--version=<TRUE>`), where `<TRUE>` is a case-insensitive `BooleanParser` true literal (`true`, `t`, `1`); **and**
     3. **No earlier Stage 3 known-flag error**: every known-flag token strictly to the left of that **first** eager trigger in the Stage 2 pre-`--` slice parses without a Stage 3 known-flag error (no Class 5 invalid `--log-level`, Class 6 invalid `--health-port`, Class 7 invalid boolean `=...`, or Class 8 `--no<bool>=...`; unknown flags, abbreviated prefixes, Stage-2 sentinel forms, and positional tokens to the left are deferred and do not block it).
     When this condition holds, the **first** eager trigger left-to-right wins and `main(argv)` writes the exact `--help` (2,136 bytes, §3.1) or `--version` (33 bytes, §3.2) bytes to `stdout`, `0` bytes to `stderr`, and exits `0` (never calling `validate_config` or `run_pipeline`). When this condition does **not** hold, no eager help or version fires and Stages 1–4 report the first error (Classes 1–11, exit `2`, `stderr`, empty `stdout`) or proceed to `validate_config`.
   - Verified by live `absl-py==2.5.1` probe in [research.md §6](../research.md#6-providing---version--eager-helpversion-ordering-without-abbreviations) (Probe 6C):
     - **First eager flag wins (exit `0`)**: `--version --help` prints version (exit `0`); `--help --version` prints help (exit `0`).
     - **Deferred unknown flags, former abbreviations, forbidden single-dash forms, positionals, and trailing invalid flags/separator (exit `0`)**:
       - `--help --unknown`, `--unknown --help`, `--version --unknown`, `--unknown --version` → print help/version (exit `0`).
       - **`--he --help` and `--help --he`** (and `--he --version`, `--version --he`, `--h --help`, `--help --h`, `--dry --help`, `--help --dry`): **all print help/version (exit `0`)**. Under `4380f24`, `--he` was an ambiguous-prefix error checked before `--help` ran (so `--he --help` and `--help --he` exited `2`). Under `#1`, prefix abbreviations no longer exist, so `--he` is an ordinary unknown flag: in `--he --help`, `_parse_args` defers `--he` at `_flagvalues.py:894` and immediately fires `_EagerBoolParser` on `--help` at `:890`; in `--help --he`, `_parse_args` fires `--help` at `:890` before reaching `--he`. Stage 2 maps `--h` and forbidden single-dash forms (`-dry-run`, `-h=true`, `--noh`) to an unmatchable unknown-flag sentinel so `-dry-run --help`, `--help -dry-run`, `--h --help`, and `--help --h` follow the exact same deferral rule and exit `0`.
       - `--help extra`, `extra --help`, `--version extra`, `extra --version`, `--help false`, `-h false`, `--dry-run false --help` → print help/version (exit `0`).
       - `--help --log-level INVALID`, `--help --log-level --`, `--help --nodry-run=true`, `--help --`, `--version --` → fire eager help/version at `:890` before reaching the trailing error or `--` (exit `0`).
       - `--health-port 99999 --help`, `--health-port -1 --help` → `99999` / `-1` parse as valid Python `int(text)` in Stage 3, so `--help` fires eagerly at `:890` before `validate_config` runs (exit `0`, matching `argparse` at `4380f24`).
     - **Conditions that still fail closed before eager help/version (exit `2`)**:
       - Earlier known-flag value parse errors and `--` directly after a value-taking flag: `--log-level INVALID --help` (Class 5, raises at `:890` before `--help`), `--log-level --help` (Class 5, consumes `--help` as value at `:856`), `--health-port --version` (Class 6, consumes `--version` as value at `:856`), `--log-level -- --help` (Class 4, Stage 2 splits at `--` before `--help`, leaving `--log-level` without a value in Stage 3), `--nodry-run=true --help` (Class 8, raises `ValueError` at `:862` before `--help`).
       - Leading `--` (with no Stage 1 banned directive): `-- --help` and `-- --version` (Stage 2 splits at `--`, Stage 3 succeeds on the empty pre-`--` slice, and Stage 4 exits `2` with Class 10); pre-`--` unknown flags such as `--unknown -- --help` fail earlier in Stage 3 with Class 3 (exit `2`).
       - Explicitly disabled help/version: `--help=false --unknown`, `--nohelp --unknown`, `--help=false --he`, `--nohelp --he` (`_EagerBoolParser` returns `False` without raising `_EarlyHelp`, so the deferred unknown flag fails with Class 3, exit `2`).
       - Banned Abseil directives anywhere in `argv`: `--flagfile=<any> --help`, `--help --flagfile=<any>`, `--undefok=<any> --help`, `--help --undefok=<any>` (Stage 1 rejects them before Stage 3 runs; Class 1 / Class 2, exit `2`).
8. **Deterministic multi-error selection order**: When an invocation contains multiple errors simultaneously, `parse_cli_flags` executes four ordered stages and reports the **first** failure encountered:
   - **Stage 1 (Unconditional banned-directive scan, left-to-right across ALL `argv` tokens)**: First `--flagfile`/`-flagfile` (§5.1 Class 1) or `--undefok`/`-undefok` (§5.1 Class 2) token (exact or `=...`).
   - **Stage 2 (Pre-parse `--` split & token normalization, left-to-right across `argv`)**:
     - **First (checked before value-token skipping), split at the first exact `--` token in `argv`** (recording `saw_double_dash = True` and stopping the loop so `--` and all subsequent tokens never enter Stage 3). The token position immediately after exact `--log-level` or exact `--health-port` is **NOT exempt** from this `--` split: `--log-level --`, `--health-port --`, `--log-level -- --help`, and `--log-level -- INFO` all truncate before `--`, leaving the value-taking flag as the final pre-`--` token so Stage 3 fails with §5.1 Class 4 (missing value, exit `2`, `stderr`, empty `stdout`).
     - For every pre-`--` token, if the immediately preceding token was exact `--log-level` or exact `--health-port`, pass that non-`--` space-separated value token through unchanged without single-dash/forbidden-form rewriting (preserving `--health-port -1` as valid base-10 integer input and letting `--log-level -h` / `--log-level --dry-run` reach Stage 3 as invalid values).
     - Performs **no** prefix expansion (`#1`): abbreviated long flags (`--dry`, `--conf`, `--he`, `--hel`, etc.) pass through unchanged so `FlagValues._parse_args` treats them as unknown flags.
     - Maps `--h`, `--h=...`, `--noh`, `--noh=...`, and forbidden single-dash tokens (anything starting with `-` other than exact `-h`, bare `-`, or `--...`) to an unmatchable unknown-flag sentinel so `FlagValues._parse_args` defers them identically to unknown flags (`#2`).
   - **Stage 3 (`FlagValues.__call__` on the normalized pre-`--` tokens)**:
     1. First known-flag value parse error left-to-right (Class 4 missing value, Class 5 invalid `--log-level`, Class 6 invalid `--health-port`, Class 7 invalid boolean `=...`, or Class 8 `--no<bool>=...`) — OR eager `-h`/`--help` / `--version` (`#2`) when reached before any known-flag parse error.
     2. First unknown flag left-to-right (`UnrecognizedFlagError`, §5.1 Class 3 — including abbreviated prefixes and forbidden single-dash forms).
   - **Stage 4 (Post-parse separator & positional check — reached ONLY when Stage 1 passed and Stage 3 succeeded without firing eager help/version, i.e., zero Stage 3 known-flag errors [Classes 4–8] and zero Stage 3 unknown-flag errors [Class 3])**:
     1. If `saw_double_dash` is `True`: §5.1 Class 10 (`unexpected '--' separator`). Because Stage 3 precedes Stage 4, `--unknown --` fails in Stage 3 with Class 3 (never Class 10); because positionals do not fail Stage 3, `extra --` succeeds in Stage 3 and hits Class 10 here before step 2.
     2. Else if `remaining[1:]` is non-empty (any positional token in standalone argument position, including `-` or `--dry-run false`): §5.1 Class 9 (`unexpected positional argument`).

---

## 3. Exact `--help` and `--version` Output (Byte-Level Specification)

All CLI output uses Unix **LF (`\n`)** line endings (`0x0A`); **CR (`\r`, `0x0D`) is never emitted**.

### 3.1 Literal `--help` / `-h` Output (`stdout`, exit `0`)

**Exact byte-extraction rule**: Inside the `<!-- cli-help:start -->` … `<!-- cli-help:end -->` region below, extract the **body inside the ` ```text ` fenced code block, excluding the HTML comment lines, excluding the opening ```` ```text\n ```` fence line, and excluding the closing ```` ``` ```` fence line**, then append **exactly one trailing LF (`\n`) byte**.

- **Exact geometry**: **56 LF-terminated lines**, **0 leading blank lines**, **1 trailing LF (`\n`)** after the final line (`DETECTOR_ALERT_THRESHOLD=0.40 polymarket-insider-tracker --dry-run\n`), maximum line width **77 columns** (`<= 80`), **2,136 UTF-8 bytes** total (`b"\r"` absent).
- Written byte-for-byte identically to `stdout` by both `polymarket-insider-tracker --help` (or `-h`) and `python -m polymarket_insider_tracker --help` (or `-h`), regardless of terminal width or whether a TTY is attached (**new in 005**; replaces `argparse` help output at `__main__.py:59-104`, verified as exact `bytes` equality by `tests/test_cli_contract_drift.py` per `FR-001`, `FR-056`, `FR-057`, `NFR-015`).

<!-- cli-help:start -->
```text
Usage: polymarket-insider-tracker [OPTIONS]
   or: python -m polymarket_insider_tracker [OPTIONS]

Monitor public Polymarket trades for size anomalies, niche-market context,
and wallet observations.

Options:
  -h, --help
      Show this help message and exit.
      Env: none | Default: false

  --version
      Show program version and exit (without loading configuration).
      Env: none | Default: false

  --config-check
      Validate offline configuration syntax, print a redacted summary,
      and exit without starting the pipeline or contacting external
      services.
      Env: none | Default: false

  --log-level <DEBUG|INFO|WARNING|ERROR|CRITICAL>
      Override logging level (case-sensitive).
      Env: LOG_LEVEL | Default: INFO

  --dry-run, --nodry-run
      Run pipeline without sending alerts or writing Redis deduplication
      keys. Use --nodry-run (or --dry-run=false) to override DRY_RUN=true.
      Env: DRY_RUN | Default: false

  --health-port <1-65535>
      Override HTTP port for /live, /ready, /health, and /metrics.
      Env: HEALTH_PORT | Default: 8080

Precedence:
  CLI flag > environment variable (process environment > .env) > default.
  Value flags (--log-level, --health-port) accept --flag VALUE or
  --flag=VALUE. Boolean flags accept --flag, --no<flag>, or
  --flag=true|false (no space-separated value). No sub-commands or
  positional arguments are accepted.

Exit Codes:
  0    Success (graceful shutdown, --config-check passed, --help, --version)
  1    Runtime error (unhandled exception, worker crash, health bind failure,
       or shutdown timeout)
  2    Configuration or CLI usage error (invalid/unknown flag, unexpected
       positional argument, or failed settings validation)
  130  Interrupted by user (SIGINT / KeyboardInterrupt before graceful
       shutdown; second SIGINT exits 130, second SIGTERM exits 143)

Examples:
  polymarket-insider-tracker
  polymarket-insider-tracker --config-check
  polymarket-insider-tracker --dry-run
  polymarket-insider-tracker --log-level DEBUG --health-port 8080
  DETECTOR_ALERT_THRESHOLD=0.40 polymarket-insider-tracker --dry-run
```
<!-- cli-help:end -->

### 3.2 Literal `--version` Output (`stdout`, exit `0`)

**Exact byte-extraction rule**: The single line inside the code fence below (excluding the fence lines) plus **exactly 1 trailing LF (`\n`) byte** and **0 leading newlines** — exact UTF-8 bytes `b"polymarket-insider-tracker 0.1.0\n"` (**33 UTF-8 bytes**, **1 LF-terminated line**, `b"\r"` absent):

<!-- cli-version:start -->
```text
polymarket-insider-tracker 0.1.0
```
<!-- cli-version:end -->

- Exact string `f"{PROG_NAME} {APP_VERSION}\n"` where `PROG_NAME = "polymarket-insider-tracker"` and `APP_VERSION = __version__` (`"0.1.0"` at `src/polymarket_insider_tracker/__init__.py:3`): **unchanged from today** (`__main__.py:44,60,72-76`; `tests/test_main.py:641-648`; `tests/test_main_edges.py:160-169`).
- Identical raw bytes whether invoked as `polymarket-insider-tracker --version` or `python -m polymarket_insider_tracker --version`: **unchanged from today** for module invocation (`__main__.py:60,75`), **new in 005** for installed console script (`FR-055`, `FR-061`) and byte-level drift check.

---

## 4. Exit Codes & Signal Termination Outcomes

| Code | Constant / Cause | Conditions Producing This Code | Provenance |
|---|---|---|---|
| `0` | `EXIT_SUCCESS` | (1) `-h` / `--help` displayed cleanly; (2) `--version` displayed cleanly; (3) `--config-check` passed offline validation; (4) pipeline ran and stopped cleanly on first `SIGINT` or `SIGTERM` within `shutdown_timeout` (`30.0 s`) while not in `PipelineState.ERROR` (recoverable per-trade or metadata errors do **not** turn a graceful shutdown into exit `1`). | **unchanged from today** (`__main__.py:47,331,349-354,750,794,800-801`; `tests/stories/test_cli_lifecycle.py:125-201`); documented in `--help` and `README.md`: **new in 005** (`FR-056`). |
| `1` | `EXIT_ERROR` | (1) Terminal background worker failure (`PipelineState.ERROR`, e.g. terminal HTTP 400/401/403/404/410 or `incompatible-schema` from trades source); (2) unhandled exception during startup or run (including health HTTP server port bind `OSError`); (3) graceful `pipeline.stop()` exceeds the single `shutdown_timeout` (`30.0 s`). | **unchanged from today** (`__main__.py:48,352-353,748-756,800-801`; `pipeline.py:413-419`; `tests/stories/test_cli_lifecycle.py:173-241`); documented in `--help` and `README.md`: **new in 005** (`FR-056`). |
| `2` | `EXIT_CONFIG_ERROR` | (1) Any CLI parser/flag/positional error in §5.1 (banned `--flagfile`/`--undefok`, unknown/abbreviated/single-dash flag, missing value, invalid `--log-level`, non-`int()` `--health-port`, invalid boolean assignment, `--no<bool>=...`, bare `--`, or unexpected positional argument); (2) valid Python base-10 integer `--health-port` outside `1`–`65535`; (3) Pydantic `ValidationError` on environment / `.env` settings (missing `DATABASE_URL`, invalid URL, retired official v1 `POLYMARKET_TRADES_URL`, asyncpg-only query option, out-of-range detector setting). | Conditions (2)–(3) and flag/positional exit code `2`: **unchanged from today** (`__main__.py:49,265-296,779-784`; `tests/test_main.py:337-366`; `tests/stories/test_cli_lifecycle.py:243-251`). Explicit pre-parse & `absl.flags` value-free error mapping to exit `2` and prefix rejection (`#1`): **new in 005** (`FR-056`, `FR-058`, `FR-061`). |
| `130` | `EXIT_INTERRUPTED` (`128 + SIGINT`) | (1) `SIGINT` / `KeyboardInterrupt` caught before `GracefulShutdown.install_signal_handlers()` completes (during flag parsing, config validation, banner/config-check output, or `asyncio.run` entry); (2) `KeyboardInterrupt` raised during `run_pipeline()`; (3) second `SIGINT` received while graceful shutdown is already in progress (`128 + signal.SIGINT.value == 130`). | (2)–(3) **unchanged from today** (`__main__.py:50,751-753`; `shutdown.py:263-267`; `tests/test_main_edges.py:125-135`). (1) catching pre-loop `KeyboardInterrupt` in `main()` cleanly without a traceback: **new in 005**. Documented in `--help` and `README.md`: **new in 005** (`FR-056`). |
| `141` | `EXIT_BROKEN_PIPE` (`128 + SIGPIPE`) | Downstream reader closes `stdout` pipe early (for example `polymarket-insider-tracker --help \| head -n 5`), raising `BrokenPipeError` during `--help`, `--version`, or `--config-check` stdout write/flush. Flushes and redirects `stdout` to `os.devnull` before exiting `141` so interpreter shutdown emits **0 bytes** on `stderr` (no `Exception ignored` warning). | **new in 005** (see §7 item 4 and [research.md §9.3](../research.md#93-stdin-usage--brokenpipeerror-flush-hygiene-finding-7)). |
| `143` | `128 + SIGTERM` (or `-15` wait status) | (1) Second `SIGTERM` received while graceful shutdown is already in progress (`sys.exit(128 + signal.SIGTERM.value)` → exit `143`); (2) `SIGTERM` received **before** `GracefulShutdown.install_signal_handlers()` runs (OS default `SIG_DFL` terminates the process immediately; POSIX shells report `143`, `subprocess.returncode` reports `-15`). | (1) **unchanged from today** (`shutdown.py:263-267`); (2) OS default `SIG_DFL` prior to `shutdown.py:184-200`: **unchanged from today**; explicitly documented in `--help`, `README.md`, and contract: **new in 005** (`FR-056`). |
| `128 + N` (or `-N`) | Unhandled OS signals | Any signal other than `SIGINT` and `SIGTERM` (such as `SIGKILL` → `137`/`-9`, `SIGHUP` → `129`/`-1`, `SIGQUIT` → `131`/`-3`) is not trapped by the CLI and follows OS/Python default signal disposition. | **unchanged from today** (`shutdown.py:24-28,184-217` traps only `SIGINT` and `SIGTERM`); explicitly documented here: **new in 005**. |

---

## 5. `stdout` vs `stderr` Stream Routing & Exact Value-Free CLI Diagnostics

| Mode | Written to `stdout` (LF `\n`) | Written to `stderr` (LF `\n`) | Exit Code | Provenance |
|---|---|---|---|---|
| **Help** (`-h` / `--help`) | Exact 2,136-byte literal help block (§3.1) | Nothing (`0` bytes) | `0` (or `141` on `BrokenPipeError`) | Stream & exit `0`: **unchanged from today** (`tests/test_main.py:629-640`). Exact bytes & `141` on `EPIPE`: **new in 005**. |
| **Version** (`--version`) | Exact 33-byte `b"polymarket-insider-tracker 0.1.0\n"` (§3.2) | Nothing (`0` bytes) | `0` (or `141` on `BrokenPipeError`) | Stream, text & exit `0`: **unchanged from today** (`__main__.py:72-76`; `tests/test_main.py:641-648`). `141` on `EPIPE`: **new in 005**. |
| **CLI Usage Error** (any §5.1 error class) | Nothing (`0` bytes) | Exact **2-line** value-free error (§5.1):<br>`polymarket-insider-tracker: error: <exact message>\n`<br>`Run 'polymarket-insider-tracker --help' for usage.\n` | `2` | Empty `stdout`, `stderr` output, and exit `2` from `argparse.ArgumentParser.error`: **unchanged from today** (`__main__.py:59-104,778-779`; `tests/test_main.py:650-657` asserts nonzero exit and error text on `stderr`). Exact 2-line value-free format under `absl-py`: **new in 005**. |
| **Configuration Error** (out-of-range `--health-port`, missing/invalid env or `.env` setting) | Nothing (`0` bytes) | `Configuration validation failed:\n` followed by indented `  <field>: <message>\n` lines: value-free redacted messages for all Pydantic `ValidationError`s (`__main__.py:176-263`); exact `  health_port: Port must be between 1 and 65535, got <N>\n` for valid Python `int(text)` `--health-port` outside `1`–`65535` (this one diagnostic echoes the supplied integer `<N>`, **unchanged from today**, preserved per owner decision `#5`, `PIT-DEC-007`, pinned by `CLI-06.AC-1`). | `2` | **unchanged from today** (`__main__.py:176-296,782-784`; `tests/test_main.py:130-222,337-349`; `tests/test_main_edges.py:41-68`; `tests/stories/test_cli_lifecycle.py:243-251`). |
| **Config Check** (`--config-check`, valid config) | (1) Startup banner (§6, 664 bytes); (2) `Configuration is valid! Offline syntax and structure checks passed.\n`; (3) offline-only note; (4) blank line; (5) redacted `Configuration:` summary (including `Alert Path:` disclosure); (6) `Checking component availability...\n` and Discord/Telegram configured status. | Only Python `warnings` (value-free `UserWarning` on deprecated settings `POLYMARKET_WS_URL`, `POLYMARKET_API_KEY`, or legacy `DATABASE_URL` driver). | `0` (or `141` on `BrokenPipeError`) | **unchanged from today** (`__main__.py:299-331,790-794`; `config_summary.py:11-47`; `config.py:265-268`; `deprecated_api_key.py:24-28`; `tests/test_main.py:224-318`; `tests/test_main_edges.py:70-86`). `141` on `EPIPE`: **new in 005**. |
| **Normal Run / Dry Run** (no `--config-check`, valid config) | (1) Startup banner (§6, 664 bytes); (2) redacted `Configuration:` summary (including `Alert Path:` disclosure); (3) structured application logs from `configure_logging` (`stream: ext://sys.stdout`, filtered by `_RedactingLogFilter`), including startup `default alert path unreachable` / `reachable` log record. | Only Python `warnings` on deprecated settings (value-free) or interpreter-level fatal errors. Zero application log records go to `stderr` (`ABSLHandler` is never installed). | `0`, `1`, `130`, or `143` | **unchanged from today** (`__main__.py:107-170,392-414,706-801`; `config_summary.py:11-47`; `tests/console_capture.py:18-21`). Explicit guarantee that `ABSLHandler` is never attached: **new in 005**. |
| **Interrupt / Signal** | First `SIGINT`/`SIGTERM` after loop start: structured shutdown log lines on `stdout`, then exit `0` (or `1` on stop timeout). Pre-loop `KeyboardInterrupt`: `0` extra bytes if before logging is configured, or `Interrupted by user` log if inside `run_pipeline()`. | Nothing (`0` bytes) on clean `SIGINT`/`SIGTERM` or handled `KeyboardInterrupt`. | `0`, `1`, `130`, `143`, or OS `128 + N` | Graceful signal handling & `run_pipeline` `KeyboardInterrupt`: **unchanged from today** (`__main__.py:745-753`; `shutdown.py:257-273`; `tests/stories/test_cli_lifecycle.py:125-170`). Pre-loop `KeyboardInterrupt` caught cleanly in `main()` → `130`: **new in 005**. |

### 5.1 Exact Value-Free CLI Usage Error Messages (`stderr`, Exit `2` — **new in 005**)

**Secret-safety rule**: Every CLI parser, flag, and positional-argument usage error (Classes 1–11 below) MUST be **100% value-free**. `cli_flags.py` NEVER interpolates any user-supplied token, unknown flag name, positional argument, flagfile path, or raw `str(exc)` from `absl.flags` (`UnrecognizedFlagError`, `IllegalFlagValueError`, `Error`, `ValueError`) into `stderr`. Only fixed canonical flag names from the 6-flag set and fixed messages from the table below may appear.

**Explicit unchanged exception (`#5`, preserved 2026-12-14, `PIT-DEC-007`)**: Once `--health-port` parses as a valid Python base-10 integer outside `1`–`65535` (e.g. `70000`, `99999`, `0`, `-1`) and no CLI usage error or eager `--help`/`--version` fires, configuration validation in `validate_config` (`src/polymarket_insider_tracker/__main__.py:265-268,280-286`) emits `Configuration validation failed:\n  health_port: Port must be between 1 and 65535, got <N>\n` to `stderr` (exit `2`). **This is the one diagnostic that echoes a supplied integer (`<N>`)**; it is **unchanged from today (`4380f24`)**, explicitly preserved per owner decision `#5` (`PIT-DEC-007`), and keeps `tests/stories/test_cli_lifecycle.py:243-251` (`CLI-06.AC-1`) and `tests/test_main.py:337-349` completely intact.

Every CLI usage error writes **exactly 2 LF-terminated lines** to `stderr` and **0 bytes** to `stdout`:

```text
polymarket-insider-tracker: error: <Exact Message>
Run 'polymarket-insider-tracker --help' for usage.
```

| Class | Condition & Examples | Exact `<Exact Message>` |
|---|---|---|
| 1 | Banned `--flagfile` directive (`--flagfile`, `-flagfile`, `--flagfile=<any>`, `-flagfile=<any>`) | `unsupported flag --flagfile (configure via environment variables or .env)` |
| 2 | Banned `--undefok` directive (`--undefok`, `-undefok`, `--undefok=<any>`, `-undefok=<any>`) | `unsupported flag --undefok` |
| 3 | Unknown, abbreviated, or forbidden-form flag in standalone pre-`--` flag position when Stage 1 passes, no eager help/version fires, and no Stage 3 known-flag parse error (Classes 4–8, earlier or later in the pre-`--` slice) takes precedence — precedes Stage 4 (`--unknown`, `--unknown --`, `--he --`, `--dry`, `--conf`, `--ver`, `--log`, `--hea`, `--hel`, `--he`, `--h`, `--backtest`, `--calibrate`, `--config_check`, `--no-dry-run`, `-dry-run`, `-log-level`, `-help`, `-version`, `-h=true`, `-noh`, `--noh`, `-hh`, `---dry-run`, `--https://user:SECRET@host`) | `unknown flag (supported flags: -h, --help, --version, --config-check, --log-level, --dry-run, --nodry-run, --health-port)` |
| 4 | Missing value at end of `argv` or immediately before standalone `--` (`--log-level`, `--health-port`, `--log-level --`, `--health-port --`, `--log-level -- --help`, `--log-level -- INFO`) | `flag --log-level requires a value` or `flag --health-port requires a value` |
| 5 | Invalid `--log-level` value (`--log-level INVALID`, `--log-level=debug`, `--log-level=--`, `--log-level --dry-run`, `--log-level https://u:SECRET@h`) | `flag --log-level: value must be one of DEBUG, INFO, WARNING, ERROR, CRITICAL (case-sensitive)` |
| 6 | Invalid `--health-port` value (any non-`--` value token rejected by Python `int(text)`, or inline `--health-port=--`: `abc`, `0x1f90`, `0o17620`, `0b1010`, `""`, `8080.0`, `--config-check`, `--health-port=--`, `https://u:SECRET@h`) | `flag --health-port: value must be a base-10 integer between 1 and 65535` |
| 7 | Invalid boolean assignment (`--dry-run=maybe`, `--config-check=yes`, `--help=2`, `--version=SECRET`) | `flag --<canonical-name>: value must be a boolean (true, false, t, f, 1, 0)` *(where `<canonical-name>` is one of `help`, `version`, `config-check`, `dry-run`)* |
| 8 | Negated boolean given an `=` value (`--nodry-run=true`, `--nodry-run=SECRET`, `--noconfig-check=false`, `--nohelp=1`, `--noversion=0`) | `flag --no<canonical-name> does not take a value` *(where `<canonical-name>` is one of `help`, `version`, `config-check`, `dry-run`)* |
| 9 | Unexpected positional argument in standalone argument position (not consumed as the value of `--log-level` or `--health-port`) when Stage 1 passes, Stage 3 succeeds without eager help/version, and no standalone `--` is present (`extra`, `--dry-run false`, `-`, `https://user:SECRET@host`) | `unexpected positional argument (this command accepts options only)` |
| 10 | Bare `--` or `-- <tokens>` when Stage 1 passes and Stage 3 succeeds without eager help/version — no Stage 1 banned directive anywhere in `argv` and no Stage 3 known-flag (Classes 4–8) or unknown-flag (Class 3) error before `--` (`--`, `--config-check --`, `-- --help`, `-- --version`, `-- SECRET`, `extra --`; by contrast, `--unknown --` fails in Stage 3 with Class 3 and `--log-level --` fails in Stage 3 with Class 4) | `unexpected '--' separator (this command accepts options only)` |
| 11 | Defensive fallback for any other `flags.Error` / `ValueError` | `invalid command-line arguments` |

- **Boundary note on out-of-range `--health-port` integers**: Once `--health-port` parses via Python `int(text)` as a valid base-10 integer outside `1`–`65535` (e.g. `70000`, `99999`, `0`, `-1`) and no CLI usage error or eager `--help`/`--version` fires, it enters `validate_config(health_port=...)` (`__main__.py:265-268,280-286`) and emits `Configuration validation failed:\n  health_port: Port must be between 1 and 65535, got <N>\n` to `stderr` (exit `2`), echoing `<N>` unchanged from today (preserved per owner decision `#5`, `PIT-DEC-007`) and keeping `CLI-06.AC-1` (`tests/stories/test_cli_lifecycle.py:243-251`) and `tests/test_main.py:337-349` intact.
- **Required secret-non-echo tests (planned)**: `tests/test_main.py` and `tests/test_cli_properties.py` MUST test a sentinel credential-bearing URL (`https://user:CLI_SECRET_TOKEN@host/path?token=QUERY_SECRET`) in **every** position — `--flagfile=<S>` (Class 1), `--undefok=<S>` (Class 2), `--<S>` and `--unknown=<S>` (Class 3), `--log-level <S>` (Class 5), `--health-port <S>` (Class 6), `--dry-run=<S>` (Class 7), `--nodry-run=<S>` (Class 8), `<S>` and `--dry-run <S>` (Class 9), and `-- <S>` (Class 10) — asserting exit `2`, `stdout == ""`, the exact expected message from Classes 1–10 on `stderr`, and `CLI_SECRET_TOKEN` / `QUERY_SECRET` absent from both `stdout` and `stderr`. (Non-integer strings passed to `--health-port` hit Class 1, 2, 4, or 6 depending on the token and are always value-free; only valid out-of-range integers reach `validate_config`'s unchanged `<N>` message preserved under `#5`.)

---

## 6. Startup Banner (Exact Bytes)

Printed verbatim to `stdout` by `print_banner()` on both `--config-check` and normal/dry-run startup (after configuration validation succeeds and `configure_logging` runs; **never** printed for `--help`, `--version`, CLI usage error, or configuration error).

**Exact byte-extraction rule**: Inside the `<!-- cli-banner:start -->` … `<!-- cli-banner:end -->` region below, the content inside the ` ```text ` code fence (excluding the markers and fence lines) plus **1 trailing LF (`\n`) byte** is the exact `stdout` output:
- **Exact geometry (at `APP_VERSION == "0.1.0"`)**: **664 UTF-8 bytes** across **8 LF-terminated lines** (`b"\r"` absent):
  - Line 1: **1 leading blank line** (`\n`, from `__main__.py:161`),
  - Lines 2–7: **6 Unicode box lines** (64 characters each, each terminated by `\n`, `__main__.py:162-167`),
  - Line 8: **1 trailing blank line** (`\n`, because `banner` ends with `\n` at `__main__.py:168` and `print(banner)` at `__main__.py:169` appends a second `\n`, producing `\n\n` after `╚══════════════════════════════════════════════════════════════╝`).

<!-- cli-banner:start -->
```text

╔══════════════════════════════════════════════════════════════╗
║                                                              ║
║                  Polymarket Insider Tracker                  ║
║                            v0.1.0                            ║
║                                                              ║
╚══════════════════════════════════════════════════════════════╝

```
<!-- cli-banner:end -->

- Exact 664-byte geometry, `APP_NAME = "Polymarket Insider Tracker"`, `v{APP_VERSION}`, and placement after config validation: **unchanged from today** (`src/polymarket_insider_tracker/__main__.py:43-44,159-170,790`; verified in [research.md §9.2](../research.md#92-exact-print_banner-bytes-finding-5); `tests/test_main.py:104-118` checks the `"Polymarket Insider Tracker"` and `"v0.1.0"` substrings, and `tests/test_cli_contract_drift.py` adds exact 664-byte equality in 005).

---

## 7. Non-Interactive / No-TTY Behavior

When `stdin`, `stdout`, or `stderr` is piped, redirected to a file, or running under a service manager / container with no terminal attached (`isatty() == False`):

1. **No interactive prompts, stdin reads, flagfile reads, or debugger entry**: Verified zero references to `stdin` or `input(` anywhere in `src/polymarket_insider_tracker/` (`4380f24`, [research.md §9.3](../research.md#93-stdin-usage--brokenpipeerror-flush-hygiene-finding-7)); `--flagfile` is rejected before `absl.flags` parses (§8.2); and `absl.app` (`--pdb`/`--run_with_pdb`) is never imported (**unchanged from today** for zero `stdin`/`input(` calls in `src/`; **new in 005** for guaranteed absence of `absl.app` debugger hooks, banned `--flagfile`, and an explicit closed-`stdin` subprocess test in `tests/test_main_edges.py`).
2. **No ANSI color codes or cursor escapes**: Banner, `--help`, `--version`, `--config-check` summary, logs, and errors emit plain UTF-8 text without ANSI escape sequences: **unchanged from today** (`__main__.py:123-170,257-263,299-331`; `config_summary.py:11-47`).
3. **Terminal-width-independent `--help`**: `--help` emits the exact 2,136-byte literal block (§3.1) regardless of `COLUMNS` or `isatty()`: **new in 005** (avoids `absl.flags._helpers.get_help_width()` terminal-size dependence).
4. **Deterministic `BrokenPipeError` (`EPIPE`) handling with shutdown-flush hygiene**: If `stdout` closes early during `--help`, `--version`, or `--config-check` (for example `polymarket-insider-tracker --help | head -n 5`), the stdout write helper explicitly calls `sys.stdout.flush()`; on `BrokenPipeError`, it redirects file descriptor `1` to `os.devnull` when `sys.stdout` wraps a real OS descriptor (preventing CPython's interpreter-shutdown flush from printing `Exception ignored in: ... BrokenPipeError` to `stderr`) and exits with code **`141`** (`128 + signal.SIGPIPE.value`) and **0 bytes** on `stderr`: **new in 005**.
5. **UTF-8 box-drawing characters in banner**: `print_banner()` writes Unicode box-drawing characters (`╔═╗║╚╝`) unconditionally regardless of TTY: **unchanged from today** (`__main__.py:161-169`).
6. **Stream buffering**: Python's standard block-buffering applies when `stdout` is piped during pipeline runs unless `PYTHONUNBUFFERED=1` or `-u` is set by the caller: **unchanged from today** (`tests/stories/test_cli_lifecycle.py:65`).

---

## 8. Abseil Flags & Directives — Zero Reachable Unsupported Surfaces

Every Abseil-provided flag, directive, and parsing artifact is **excluded or rejected before parsing**. There are **zero** "reachable-but-unsupported" behaviors in Feature 005 (**new in 005**):

### 8.1 Abseil Flags Excluded by Design (`absl.app` and `absl.logging`)

Because the CLI imports only `absl.flags` on an isolated `FlagValues` copy and never imports `absl.app` or `absl.logging` ([research.md §5 & §7](../research.md#5---help---helpshort---helpfull-abseils-own-flags--console-script-help-bug)), all 19 `absl.app`/`absl.logging` long flags (and short aliases `-?`, `-v`) are **not registered** and fail closed with §5.1 Class 3 (`stderr`, exit `2`) when no eager `--help`/`--version` fires:
- `absl.app` (12): `--helpshort`, `--helpfull`, `--helpxml`, `-?`, `--only_check_args`, `--only_check_flags`, `--pdb`, `--pdb_post_mortem`, `--run_with_pdb`, `--run_with_profiling`, `--profile_file`, `--use_cprofile_for_profiling`.
- `absl.logging` (7): `--verbosity`, `-v`, `--logtostderr`, `--alsologtostderr`, `--log_dir`, `--stderrthreshold`, `--showprefixforinfo`, `--logger_levels`.

### 8.2 Abseil Built-in Directives & Artifacts Explicitly Rejected Before/During Parsing

| Abseil Built-in / Artifact | `absl-py 2.5.1` Source | Feature 005 Enforcement Mechanism | Observable Outcome |
|---|---|---|---|
| `--flagfile`, `-flagfile`, `--flagfile=<val>`, `-flagfile=<val>` | `absl/flags/_flagvalues.py:730,1107-1120,1216-1303` | Stage 1 pre-parse scan over **every** `argv` token BEFORE `FlagValues.__call__` (closing 100% of routes, including nested flagfiles and `--log-level --flagfile=...`; verified in [research.md §4](../research.md#4-closing-every-route-to---flagfile-and---undefok-plus-unknown-flags--positionals)). | Rejected: §5.1 Class 1 on `stderr`, empty `stdout`, exit `2`. No file is ever opened. |
| `--undefok`, `-undefok`, `--undefok=<val>`, `-undefok=<val>` | `absl/flags/_flagvalues.py:826-849,902-904` | Stage 1 pre-parse scan over **every** `argv` token BEFORE `FlagValues.__call__` (closing 100% of routes; verified in [research.md §4](../research.md#4-closing-every-route-to---flagfile-and---undefok-plus-unknown-flags--positionals)). | Rejected: §5.1 Class 2 on `stderr`, empty `stdout`, exit `2`. Unknown flags can never be suppressed. |
| Single-dash long names (`-dry-run`, `-log-level`, `-version`, `-help`, `-config-check`, `-health-port`, `-nodry-run`) & non-bare `-h` forms (`-h=...`, `-noh`, `--noh`, `--h`, `--h=...`) | `absl/flags/_flagvalues.py:826-829` | Stage 2 pre-parse guard first splits unconditionally at the first standalone `--` (value tokens are **not** exempt from the `--` split), then skips any non-`--` space-separated value token immediately following exact `--log-level`/`--health-port` (so `--health-port -1` stays valid base-10 integer input), allows only exact `-h` as a single-dash flag, and maps forbidden forms (`--h`, `--noh`, non-`-h` single-dash tokens) to an unmatchable unknown-flag sentinel. | Rejected: §5.1 Class 3 on `stderr`, empty `stdout`, exit `2` (or deferred before eager `--help`/`--version` per `#2`). |
| Hex (`0x...`) and octal (`0o...`) prefixes on `--health-port` (accepted by stock `absl.flags.IntegerParser` but rejected by `argparse` `type=int`) | `absl/flags/_argument_parser.py:275-287` | Custom `_Base10IntParser` calls Python `int(argument)` directly instead of stock `flags.IntegerParser`, preserving exact `argparse` `type=int` (`__main__.py:99`) base-10 rules (accepts `8080`, `+8080`, `-1`, `8_080`, `' 8080 '`, `08080`; rejects `0x1f90`, `0o17620`, `0b1010`, `""`, `8080.0`; verified in [research.md §3](../research.md#3-flag-value-parsing-edge-cases--custom-base-10-integer-parser)). | `0x...`/`0o...`/`0b...`/empty/float/non-`int()` tokens rejected: §5.1 Class 6 on `stderr`, empty `stdout`, exit `2` (unless preceded by a Stage 1 error or an earlier eager `--help`/`--version` per §2.3). Every Python `int()` base-10 form accepted identically to `4380f24`. |

### 8.3 Python CLI API Contract & In-Repo Test Migration (`#3` & `#4`)

Under owner decisions `#3` and `#4` (2026-12-14, `PIT-DEC-007`, decisions ledger row 191; authorized in `spec.md` `FR-058` & `FR-061`), **`create_parser()` and `import argparse` are removed completely from `src/polymarket_insider_tracker/__main__.py`** — there is no `argparse` compatibility shim, no `_CompatArgumentParser`, no `CliParser` adapter, and no second parser.

#### Exact Public Python API (**new / updated in 005**)

In `src/polymarket_insider_tracker/cli_flags.py`:

```python
LogLevelName = Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]

class CliUsageError(Exception):
    """Value-free CLI usage error carrying an exact §5.1 Class 1-11 message."""

@dataclass(frozen=True)
class ParsedCliFlags:
    help: bool = False
    version: bool = False
    config_check: bool = False
    log_level: LogLevelName | None = None
    dry_run: bool | None = None  # tri-state: None=unset, True=--dry-run, False=--nodry-run/--dry-run=false
    health_port: int | None = None

def parse_cli_flags(argv: Sequence[str]) -> ParsedCliFlags: ...
def registered_flag_names() -> frozenset[str]: ...
def render_help_text() -> str: ...
```

- `parse_cli_flags(argv)` is pure (zero `stdout`/`stderr` I/O, zero `sys.exit`, zero global `absl.flags.FLAGS` mutation, zero file or network reads). On empty `argv` (`[]`), it returns `ParsedCliFlags(help=False, version=False, config_check=False, log_level=None, dry_run=None, health_port=None)`. On any §5.1 error, it raises `CliUsageError` with the exact value-free message.
- `registered_flag_names()` returns the exact `frozenset` of 8 supported CLI option strings derived from `_TEMPLATE`: `frozenset({"-h", "--help", "--version", "--config-check", "--log-level", "--dry-run", "--nodry-run", "--health-port"})`.
- `render_help_text()` returns the exact 2,136-byte LF-terminated help string (§3.1).

In `src/polymarket_insider_tracker/__main__.py`:

```python
def apply_cli_overrides(settings: Settings, parsed: ParsedCliFlags) -> None: ...
def validate_config(
    health_port: int | None = None,
    *,
    log_level: LogLevelName | None = None,
    dry_run: bool | None = None,
) -> Settings | None: ...
def main(argv: Sequence[str] | None = None) -> NoReturn: ...
```

- `apply_cli_overrides(settings, parsed)` sets `settings.dry_run = parsed.dry_run` when `parsed.dry_run is not None`, `settings.log_level = parsed.log_level` when `parsed.log_level is not None`, and `settings.health_port = parsed.health_port` when `parsed.health_port is not None`.
- `main` (defaulting `argv=None` to `sys.argv[1:]`, unchanged from `__main__.py:778`), `validate_config`, `run_config_check`, `configure_logging`, `print_banner`, `run_pipeline`, and `EXIT_*` constants remain intact (`EXIT_BROKEN_PIPE = 141` is additive).

#### Exhaustive In-Repo Test Caller Inventory & Non-Weakening Migration Plan

A full-repository search across `src/`, `tests/`, and `scripts/` at `4380f24` confirms **exactly two test files** call `create_parser()` and **zero test files** call `apply_cli_overrides()` directly (non-test documentation provenance tables in `docs/requirements/README-PROMISES.md:61,63-64` and `docs/requirements/EXPOSED-API.md:19,21-22` also mention the old symbols and are updated alongside code in the implement step):

1. **`tests/test_main.py:15,42-84` (`TestCreateParser`, 6 tests)**:
   - `test_parser_has_version` (`:45-50`) → migrate to `assert parse_cli_flags(["--version"]).version is True` (and verify `main(["--version"])` exits `0` with exact `b"polymarket-insider-tracker 0.1.0\n"` on `stdout`, empty `stderr`, keeping `:641-648` intact).
   - `test_parser_config_check` (`:52-56`) → migrate to `assert parse_cli_flags(["--config-check"]).config_check is True`.
   - `test_parser_log_level` (`:58-62`) → migrate to `assert parse_cli_flags(["--log-level", "DEBUG"]).log_level == "DEBUG"`.
   - `test_parser_dry_run` (`:64-68`) → migrate to `assert parse_cli_flags(["--dry-run"]).dry_run is True` (and strengthen with `assert parse_cli_flags(["--nodry-run"]).dry_run is False` and `assert parse_cli_flags(["--dry-run=false"]).dry_run is False`).
   - `test_parser_health_port` (`:70-74`) → migrate to `assert parse_cli_flags(["--health-port", "9090"]).health_port == 9090`.
   - `test_parser_default_values` (`:76-84`) → migrate to `parsed = parse_cli_flags([])` asserting `parsed.help is False`, `parsed.version is False`, `parsed.config_check is False`, `parsed.log_level is None`, `parsed.dry_run is None`, and `parsed.health_port is None` — paired with `validate_config` / `apply_cli_overrides` assertions confirming effective `settings.dry_run` defaults to `False` when `DRY_RUN` is unset and preserves `DRY_RUN=true` when `--dry-run` is omitted (no behavioral guarantee weakened).
2. **`tests/detector/test_capability_consistency.py:29,746-768` (2 tests)**:
   - `test_backtest_flag_is_not_a_cli_option` (`:746-756`) → replace `create_parser()` / `parser._actions` with `registered = registered_flag_names()` from `polymarket_insider_tracker.cli_flags`, assert `"--backtest" not in registered`, AND additionally assert `pytest.raises(CliUsageError)` on `parse_cli_flags(["--backtest"])` (stronger than baseline).
   - `test_calibrate_flag_is_not_a_cli_option` (`:758-768`) → replace `create_parser()` / `parser._actions` with `registered = registered_flag_names()`, assert `"--calibrate" not in registered`, AND additionally assert `pytest.raises(CliUsageError)` on `parse_cli_flags(["--calibrate"])` (stronger than baseline).

---

## 9. Compatibility Table & Principle V Migration Notes (`4380f24` → Feature 005)

Every observable invocation and helper surface from `tests/test_main.py`, `tests/test_main_edges.py`, `tests/stories/test_cli_lifecycle.py`, `tests/detector/test_capability_consistency.py`, `README.md`, and `argparse` at `4380f24` is mapped below under the owner's 2026-12-14 decisions (`PIT-DEC-007`, decisions ledger row 191, codified in `spec.md` `FR-058` & `FR-061`):

| # | Invocation / Call at `4380f24` | Source Citation at `4380f24` | Behavior at `4380f24` | Behavior in Feature 005 | Compat Status & Migration Note |
|---|---|---|---|---|---|
| 1 | `python -m polymarket_insider_tracker` (valid env) | `README.md:84`; `tests/test_main.py:390-404` | Validates config, configures redacted stdout logging, prints 664-byte banner + summary, runs pipeline; exits `0` or `1`. | Identical. Also available as installed `polymarket-insider-tracker`. | **Unchanged** (additive console script). |
| 2 | `python -m polymarket_insider_tracker` (missing `DATABASE_URL`) | `tests/test_main.py:359-366` | Prints value-free validation error to `stderr`, empty `stdout`; exits `2`. | Identical. | **Unchanged**. |
| 3 | `python -m polymarket_insider_tracker --help` / `main(["-h"])` | `README.md:93`; `__main__.py:59-70`; `tests/test_main.py:629-640` | Prints `argparse` help containing program name and flag names to `stdout`; exits `0`. | Prints exact 2,136-byte fixed literal help (§3.1) with `FR-001` description, env fallbacks, defaults, precedence, and exit codes to `stdout`; exits `0`. | **Authorized text update (`FR-001`, `FR-056`, `FR-057`)** — exit `0`, `stdout`, and all flag names preserved. Update any script scraping old `"Detect insider trading"` prose. |
| 4 | `main(["--version"])` / `runpy.run_module(..., "__main__")` with `--version` | `README.md:94`; `tests/test_main.py:641-648`; `tests/test_main_edges.py:159-169` | Prints `polymarket-insider-tracker 0.1.0\n` to `stdout` without validating config; exits `0`. | Identical 33-byte output to `stdout`, exit `0`, before config validation (zero `DuplicateFlagError` under `runpy`). | **Unchanged**. |
| 5 | `main(["--config-check"])` (valid config, default or with `DRY_RUN=true`/`LOG_LEVEL=ERROR`) | `README.md:83,95`; `tests/test_main.py:350-357,610-624` | Validates offline config, preserves env `DRY_RUN`/`LOG_LEVEL`, prints banner + offline notice + redacted summary + Discord/Telegram status to `stdout`; exits `0`. | Identical (plus `Health Host: 0.0.0.0` line per `NFR-012`). | **Unchanged**. |
| 6 | `--config-check` with deprecated `POLYMARKET_WS_URL` set or credential-bearing `POLYMARKET_TRADES_URL` | `tests/test_main.py:262-318` | Emits `WebSocketSettingDeprecationWarning`, prints `WebSocket URL: (deprecated, set)` and migration text without echoing host; masks trades URL userinfo/query credentials; prints offline-only note. | Identical. | **Unchanged**. |
| 7 | `--config-check` with `DISCORD_WEBHOOK_URL` / `TELEGRAM_BOT_TOKEN` + `TELEGRAM_CHAT_ID` set | `tests/test_main_edges.py:70-86` | Prints `  Discord: configured` and `  Telegram: configured` on `stdout` without echoing secrets; exits `0`. | Identical. | **Unchanged**. |
| 8 | Invalid `DATABASE_URL` / `POLYGON_RPC_URL` / generic URL env settings | `tests/test_main_edges.py:41-68`; `tests/test_main.py:130-222` | Prints sanitized value-free validation diagnostics on `stderr` without echoing secrets; exits `2`. | Identical. | **Unchanged**. |
| 9 | `main(["--config-check", "--dry-run"])` & `main(["--config-check", "--dry-run", "--log-level", "DEBUG"])` | `tests/test_main.py:368-375,577-590` | Offline config check reflecting `Dry Run: True` and `Log Level: DEBUG`; exits `0`. | Identical. | **Unchanged**. |
| 10 | `main(["--dry-run"])`, `main(["--dry-run", "--log-level", "WARNING"])`, `main(["--log-level", "DEBUG"])` | `README.md:96-97`; `tests/test_main.py:58-62,377-388,592-608` | Applies overrides to `settings` and summary; runs pipeline with zero sends / zero dedup writes when `--dry-run`. | Identical. | **Unchanged**. |
| 11 | `main(["--log-level=DEBUG"])`, `main(["--health-port=8080"])`, `main(["--health-port", "9090", "--dry-run"])` | `README.md:98`; `__main__.py:84-102`; `tests/test_main.py:323-335` | Parses `=` and space-separated values; overrides `settings.health_port` and `dry_run`. | Identical. | **Unchanged**. |
| 12 | `--health-port` Python `int(text)` forms: accepted (`8080`, `+8080`, `8_080`, `' 8080 '`, `08080`, `-1`) and rejected (`0x1f90`, `0o17620`, `0b1010`, `""`, `8080.0`) | `__main__.py:97-102` (`type=int` at `:99`); [research.md §3](../research.md#3-flag-value-parsing-edge-cases--custom-base-10-integer-parser) | `argparse` `type=int` parsed `8080`/`+8080`/`8_080`/`' 8080 '`/`08080` as `8080` and `-1` as `-1`; rejected `0x1f90`/`0o17620`/`0b1010`/`""`/`8080.0` with exit `2`. | `_Base10IntParser` calls Python `int(argument)` directly: exact same accepted set (`8080`, `+8080`, `8_080`, `' 8080 '`, `08080` → `8080`; `-1` → `-1` then range check) and exact same rejected set (`0x1f90`, `0o17620`, `0b1010`, `""`, `8080.0` → value-free Class 6, exit `2`). | **Unchanged** for all accepted and rejected forms (error wording for rejected forms is now value-free). |
| 13 | Out-of-range `--health-port`: `main(["--health-port", "99999"])`, `main(["--health-port", "-1"])`, repeated `--health-port <p> --health-port 70000` | `__main__.py:265-268,280-286`; `tests/test_main.py:337-349`; `tests/stories/test_cli_lifecycle.py:85,243-251` | Last value wins; prints `Configuration validation failed:\n  health_port: Port must be between 1 and 65535, got <N>\n` to `stderr` (echoes `<N>`); exits `2`. | Identical (echoes `<N>`, preserves pinned `CLI-06.AC-1` story test and `tests/test_main.py:337-349` completely intact). | **Preserved (owner decision `#5`, 2026-12-14, `PIT-DEC-007`)**. |
| 14 | `SIGTERM` graceful stop (without `stop_event`) & `KeyboardInterrupt` during `run_pipeline` | `tests/test_main_edges.py:110-135`; `tests/stories/test_cli_lifecycle.py:125-170` | First `SIGTERM` stops cleanly (exit `0`); `KeyboardInterrupt` exits `130`. | Identical (plus pre-loop `KeyboardInterrupt` also exits `130` cleanly without traceback). | **Unchanged** (pre-loop `KeyboardInterrupt` improved). |
| 15 | `main(["--log-level", "INVALID"])` | `tests/test_main.py:650-657` | Exits `2` on `stderr` with `argparse` prose (`"invalid choice: 'INVALID'"`, echoing value). | Exits `2` on `stderr`, empty `stdout`, with value-free Class 5 message (`flag --log-level: value must be one of DEBUG, INFO, WARNING, ERROR, CRITICAL (case-sensitive)`). | **Changed error wording (Principle V + secret-safety)**: Exit `2` and `stderr` unchanged; value is no longer echoed (preventing secret leaks); `tests/test_main.py:657` updated in implement step. Automation should check exit `2` rather than `argparse` prose. |
| 16 | Unknown flags (`--unknown`, `--unknown --`, `--backtest`, `--calibrate`, `--config_check`, `-dry-run`), unexpected positionals in standalone argument position (`extra`), bare `--` (`--`, `--config-check --`, `extra --`) | `__main__.py:59-104,779`; [research.md §6](../research.md#6-providing---version--eager-helpversion-ordering-without-abbreviations) | Prints `argparse` unrecognized-arguments error to `stderr`, empty `stdout`; exits `2`. | Prints exact 2-line value-free Class 3 (`--unknown`, `--unknown --`, etc., failing in Stage 3 before Stage 4 runs), Class 9 (`extra`), or Class 10 (`--`, `--config-check --`, `extra --`, assigned in Stage 4 only after Stage 3 succeeds) error to `stderr`, empty `stdout`; exits `2`. | **Changed error wording**: Exit `2` and empty `stdout` unchanged; value-free wording never echoes raw tokens or secrets. |
| 17 | `argparse` prefix abbreviations (`--dry`, `--conf`, `--ver`, `--log`, `--hea`, `--hel`, `--he`, `--h`) | Implicit `argparse` `allow_abbrev=True` at `__main__.py:59`; [research.md §6](../research.md#6-providing---version--eager-helpversion-ordering-without-abbreviations) | Unambiguous prefixes (`--dry`, `--conf`, `--ver`, `--log`, `--hea`, `--hel`) matched; `--h` / `--he` exited `2` as ambiguous. | All abbreviated long flags (`--dry`, `--conf`, `--ver`, `--log`, `--hea`, `--hel`, `--he`, `--h`) in standalone pre-`--` flag position are rejected as unknown flags (value-free Class 3 on `stderr`, empty `stdout`, exit `2`) when Stage 1 passes, no eager `--help`/`-h` or `--version` fires, and no Stage 3 known-flag parse error (Classes 4–8, earlier or later in the pre-`--` slice, e.g. `--he --log-level INVALID`) takes precedence (see §2.3 item 8 and Row 19 for combinations with `--help`/`--version`). No "ambiguous prefix" error class exists. | **BREAKING (authorized in `spec.md` `FR-058`/`FR-061`, owner decision `#1`, 2026-12-14, `PIT-DEC-007`)**. **Migration**: switch scripts and operators from abbreviated prefixes to full canonical flag names (`--dry-run`, `--config-check`, `--version`, `--log-level`, `--health-port`, `--help`, or `-h`). |
| 18 | `--version --help` and `--help --version` | `argparse` eager action order; [research.md §6](../research.md#6-providing---version--eager-helpversion-ordering-without-abbreviations) | `--version --help` printed version (exit `0`); `--help --version` printed help (exit `0`). | Identical (`--version --help` → version, exit `0`; `--help --version` → help, exit `0`). | **Preserved (owner decision `#2`, 2026-12-14, `PIT-DEC-007`)**. |
| 19 | `--help`/`--version` with invalid args, positionals, `--`, and former abbreviations | `argparse` eager action order; [research.md §6](../research.md#6-providing---version--eager-helpversion-ordering-without-abbreviations) | `--help --unknown`, `--unknown --help`, `--version --unknown`, `--unknown --version`, `--help extra`, `extra --help`, `--help --log-level INVALID`, `--help --`, `--help --log-level --`, `-dry-run --help`, `--help -dry-run` printed help/version (exit `0`); `--log-level INVALID --help`, `--log-level --help`, `--health-port --version`, `--log-level -- --help`, `-- --help`, `--he --help`, `--help --he` exited `2`. | All baseline exit-`0` cases (plus `--unknown --help --`) still print help/version (exit `0`), and `--log-level INVALID --help` (Class 5), `--log-level --help` (Class 5), `--health-port --version` (Class 6), `--log-level -- --help` (Class 4), `--nodry-run=true --help` (Class 8), `--unknown -- --help` (Class 3, Stage 3 precedes Stage 4), `-- --help` / `-- --version` (Class 10, Stage 3 succeeds on empty pre-`--` slice), and `--flagfile`/`--undefok` combinations including `-- --flagfile=x` (Class 1/2) still exit `2`. Because `#1` removes prefix abbreviations, `--he --help`, `--help --he`, `--h --help`, `--help --h`, `--dry --help`, and `--help --dry` treat the abbreviated token as a deferred unknown flag (`_flagvalues.py:894`) and fire eager `--help` at `:890` (exit `0`). | **Preserved (owner decision `#2`, 2026-12-14, `PIT-DEC-007`)**; `--he --help` / `--help --he` exit `0` as a direct consequence of `#1` removing the ambiguous-prefix class (verified in `research.md §6`). |
| 20 | Python helper API & parser defaults: `create_parser()`, `parse_args([])` (`dry_run=False`), `parser._actions` (`option_strings`), `format_help()`, and `apply_cli_overrides(settings, argparse.Namespace)` | `__main__.py:53,759`; `tests/test_main.py:15,42-84`; `tests/detector/test_capability_consistency.py:29,746-768` | `create_parser().parse_args([])` returned `argparse.Namespace(config_check=False, log_level=None, dry_run=False, health_port=None)`; `_actions` exposed `option_strings`; `apply_cli_overrides` took `argparse.Namespace`. | `create_parser()` is removed; replaced by `polymarket_insider_tracker.cli_flags` (`parse_cli_flags(argv) -> ParsedCliFlags` with tri-state `dry_run: bool \| None = None`, `registered_flag_names() -> frozenset[str]`, `render_help_text() -> str`, `CliUsageError`) and `apply_cli_overrides(settings: Settings, parsed: ParsedCliFlags) -> None` in `__main__.py`. | **BREAKING (authorized in `spec.md` `FR-058`/`FR-061`, owner decision `#3`, 2026-12-14, `PIT-DEC-007`)**. **Migration**: `main(argv)` callers need zero changes; callers of `create_parser().parse_args(argv)` migrate to `parse_cli_flags(argv)` (handling tri-state `dry_run: bool \| None`), `parser._actions` callers migrate to `registered_flag_names()`, `format_help()` callers migrate to `render_help_text()`, and `apply_cli_overrides(settings, namespace)` callers pass `ParsedCliFlags`. In-repo tests (`tests/test_main.py:42-84`, `tests/detector/test_capability_consistency.py:746-768`; zero other test files call either helper) migrate per §8.3 without weakening assertions. |
| 21 | `create_parser()` concrete return type (`isinstance(..., argparse.ArgumentParser)` & `.add_argument(...)` mutability) | `__main__.py:53-104` (`def create_parser() -> argparse.ArgumentParser`) | Returned a real `argparse.ArgumentParser`; `isinstance(..., argparse.ArgumentParser)` was `True` and `.add_argument(...)` worked. | `create_parser()` and `import argparse` are removed completely from `__main__.py` (zero `argparse` compatibility shim, zero `_CompatArgumentParser`, zero `CliParser` adapter, zero second parser). | **BREAKING & moot under `#3` (authorized in `spec.md` `FR-058`/`FR-061`, owner decision `#4`, 2026-12-14, `PIT-DEC-007`)**. **Migration**: construct your own `argparse.ArgumentParser` or wrap `main(argv)` / `parse_cli_flags(argv)` directly. |
| 22 | `DRY_RUN=true` + `--nodry-run` (or `--dry-run=false`) | Not supported at `4380f24` (`action="store_true"`) | Rejected as unknown flag (exit `2`). | Overrides `DRY_RUN=true` to `settings.dry_run = False`. | **New in 005** (additive). |
| 23 | Valid CLI flag (`--log-level INFO`, `--dry-run`/`--nodry-run`, `--health-port 8080`) with **invalid** env or `.env` value (`LOG_LEVEL=bad`, `DRY_RUN=bad`, `HEALTH_PORT=bad`) | `__main__.py:271-296,759-786` (validated env before applying CLI overrides) | Failed settings validation with exit `2`. | Valid CLI flag overrides invalid env / `.env` value before validation and succeeds. | **New in 005** (fixes precedence gap per Finding 1). |
| 24 | Standalone `--` directly after a value-taking flag (`--log-level --`, `--health-port --`, `--log-level -- --help`, `--log-level -- INFO`) vs inline `--log-level=--` / `--health-port=--` | `__main__.py:84-102`; [research.md §6](../research.md#6-providing---version--eager-helpversion-ordering-without-abbreviations) (Probe 6B & 6C) | All four space-separated invocations exited `2` on `stderr` (empty `stdout`) with missing-value error (`expected one argument`); inline `--log-level=--` / `--health-port=--` exited `2` on `stderr` (empty `stdout`) with invalid-value error (`invalid choice` / `invalid int value`). | Stage 2 splits unconditionally at the first standalone `--` (token after value-taking flag is **not** exempt), so all four space-separated invocations exit `2` on `stderr` (empty `stdout`) with **Class 4** (`flag --log-level requires a value` / `flag --health-port requires a value`); inline `--log-level=--` / `--health-port=--` exit `2` on `stderr` (empty `stdout`) with **Class 5** / **Class 6**. | **Unchanged** outcome and error category (value-free wording is new in 005). |
