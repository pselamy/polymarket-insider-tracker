# Interface Contract: Command-Line Interface (`polymarket-insider-tracker`)

**Feature**: `specs/005-readme-promised-cli`
**Date**: 2026-12-14
**Governing Requirements**: `FR-001`, `FR-008`, `FR-055`, `FR-056`, `FR-057`, `FR-058`, `FR-061`, `NFR-001`, `NFR-015`
**Command-Line Library**: `absl-py 2.5.1` (`absl.flags` on an isolated `FlagValues` instance; see [research.md](../research.md))

**Provenance convention**: Every behavioral statement in this contract is explicitly labeled either:
- **unchanged from today (`<path>:<line>`)** — behavior already present at baseline revision `4380f24`, or
- **new in 005** — behavior introduced or altered by feature `005-readme-promised-cli`.

---

## 1. Entry Points & Synopsis

Both invocations execute the exact same entry point (`polymarket_insider_tracker.__main__:main`), accept the exact same flat set of flags, produce identical stdout/stderr output (always naming `polymarket-insider-tracker` as the program name in `--help` and `--version`), and return identical exit codes:

```text
polymarket-insider-tracker [OPTIONS]
python -m polymarket_insider_tracker [OPTIONS]
```

- **Installed console script `polymarket-insider-tracker`** via `[project.scripts]` in `pyproject.toml`: **new in 005** (`FR-055`, `FR-061`; at `4380f24`, `pyproject.toml:1-20` defines no `[project.scripts]` table).
- **Module invocation `python -m polymarket_insider_tracker`**: **unchanged from today** (`src/polymarket_insider_tracker/__main__.py:772-805`).
- **Flat command shape (zero sub-commands)**: **unchanged from today** (`src/polymarket_insider_tracker/__main__.py:53-104`; affirmed by `FR-061`). Operational repository scripts (`scripts/runtime_services.py`, `scripts/trades_smoke.py`, `scripts/verify.py`) remain separate repository scripts: **unchanged from today** (`scripts/runtime_services.py:337-389`, `scripts/trades_smoke.py:371-434`, `scripts/verify.py:347-387`).
- **Positional arguments**: Forbidden. Any non-flag positional token (including any token after `--`) fails closed with an actionable error on `stderr` and exits `2` (`EXIT_CONFIG_ERROR`): **unchanged from today** for exit code `2` and `stderr` (`src/polymarket_insider_tracker/__main__.py:778-779` via `argparse`), **new in 005** for explicit post-`FlagValues` rejection under `absl-py` (since `absl.flags.FlagValues.__call__` returns positional arguments rather than raising; see [research.md §4](../research.md#4-unknown-flags-missing-values-and-extra-positional-arguments-streams--exit-codes)).

---

## 2. Supported Flags

All supported flags are registered on an isolated `absl.flags.FlagValues` instance in `src/polymarket_insider_tracker/cli_flags.py` (**new in 005**). Repeated occurrences of any supported flag follow last-wins semantics: **unchanged from today** (`argparse` default behavior; preserved by `absl.flags.Flag` `allow_overwrite=True`, verified in [research.md §3](../research.md#3-flag-value-parsing---flag-value---flagvalue-booleans-integers-enums-repeated-flags)).

### Precedence Rule

For every option with an environment-variable fallback (`--log-level`, `--dry-run`, `--health-port`):

```text
CLI flag  >  environment variable (process environment > .env file)  >  built-in default
```

- CLI-over-environment precedence for `--log-level`, `--dry-run` (`True`), and `--health-port`: **unchanged from today** (`src/polymarket_insider_tracker/__main__.py:291-292,759-770`; `src/polymarket_insider_tracker/config.py:443-476`).
- Process environment over `.env` file via `pydantic-settings`: **unchanged from today** (`src/polymarket_insider_tracker/config.py:443-448`).
- Explicit boolean negation `--nodry-run` / `--dry-run=false` overriding `DRY_RUN=true`: **new in 005** (enabled by `absl.flags.DEFINE_boolean("dry-run", None, ...)`).

### Flag Reference Table

| Flag & Aliases | Value Syntax | Type | Allowed Values | Default | Env Fallback | Precedence | Invalid Value Behavior | Provenance |
|---|---|---|---|---|---|---|---|---|
| `-h`, `--help` | No value (or `--help=true\|false`, `--nohelp`) | Boolean | `true`/`false`/`t`/`f`/`1`/`0` (case-insensitive when `=` used) | `false` | None | CLI only; evaluated before `--version` and config validation | `--help=invalid` or `--nohelp=anything` → error to `stderr`, exit `2` | `-h`/`--help` prints help to `stdout` & exits `0`: **unchanged from today** (`src/polymarket_insider_tracker/__main__.py:59-70,779`; `tests/test_main.py:629-640`). `--nohelp`/`--help=bool` & exact help text: **new in 005**. |
| `--version` | No value (or `--version=true\|false`, `--noversion`) | Boolean | `true`/`false`/`t`/`f`/`1`/`0` (case-insensitive when `=` used) | `false` | None | CLI only; evaluated after `--help`, before config validation | `--version=invalid` or `--noversion=anything` → error to `stderr`, exit `2` | `--version` prints `polymarket-insider-tracker 0.1.0` to `stdout` & exits `0` before config load: **unchanged from today** (`src/polymarket_insider_tracker/__main__.py:72-76`; `tests/test_main.py:641-648`). `--noversion`/`--version=bool`: **new in 005**. |
| `--config-check` | No value (or `--config-check=true\|false`, `--noconfig-check`) | Boolean | `true`/`false`/`t`/`f`/`1`/`0` (case-insensitive when `=` used) | `false` | None | CLI only | `--config-check=invalid` or `--noconfig-check=anything` → error to `stderr`, exit `2` | Flag name & offline validation behavior: **unchanged from today** (`src/polymarket_insider_tracker/__main__.py:78-82,299-331,793-794`). `--noconfig-check`/`--config-check=bool`: **new in 005**. |
| `--log-level` | `--log-level <LEVEL>` or `--log-level=<LEVEL>` | String enum (case-sensitive) | `DEBUG`, `INFO`, `WARNING`, `ERROR`, `CRITICAL` | `INFO` (flag default `None` defers to env/default) | `LOG_LEVEL` | `--log-level` > `LOG_LEVEL` > `INFO` | Missing value, lowercase (e.g. `debug`), or unknown token (e.g. `INVALID`) → error naming `--log-level` and `<DEBUG\|INFO\|WARNING\|ERROR\|CRITICAL>` to `stderr`, exit `2` | Flag name, allowed values, case sensitivity, `LOG_LEVEL` fallback, `INFO` default, exit `2`: **unchanged from today** (`src/polymarket_insider_tracker/__main__.py:84-89,768-769`; `src/polymarket_insider_tracker/config.py:460-464`). `absl.flags` diagnostic wording: **new in 005**. |
| `--dry-run` / `--nodry-run` | `--dry-run`, `--nodry-run`, or `--dry-run=<BOOL>` | Boolean | `true`/`false`/`t`/`f`/`1`/`0` (case-insensitive when `=` used) | `false` (flag default `None` defers to env/default) | `DRY_RUN` | `--dry-run`/`--nodry-run` > `DRY_RUN` > `false` | `--dry-run=invalid` or `--nodry-run=anything` → error to `stderr`, exit `2`; `--no-dry-run` (hyphen after `no`) → unknown flag error to `stderr`, exit `2` | `--dry-run` enabling dry-run mode, `DRY_RUN` fallback, `false` default: **unchanged from today** (`src/polymarket_insider_tracker/__main__.py:91-95,766-767`; `src/polymarket_insider_tracker/config.py:472-476`). `--nodry-run` / `--dry-run=false` overriding `DRY_RUN=true`: **new in 005**. |
| `--health-port` | `--health-port <PORT>` or `--health-port=<PORT>` | Integer (base-10 canonical) | Integer in `1`–`65535` (inclusive) | `8080` (flag default `None` defers to env/default) | `HEALTH_PORT` | `--health-port` > `HEALTH_PORT` > `8080` | Missing value or non-integer (e.g. `abc`) → flag error to `stderr`, exit `2`. Out-of-range integer (e.g. `0`, `-1`, `70000`, `99999`) → `Configuration validation failed:\n  health_port: Port must be between 1 and 65535, got <N>` to `stderr`, exit `2` | Flag name, `1`–`65535` range, `HEALTH_PORT` fallback, `8080` default, out-of-range `stderr` message, exit `2`: **unchanged from today** (`src/polymarket_insider_tracker/__main__.py:97-102,265-293`; `src/polymarket_insider_tracker/config.py:465-471`; `tests/stories/test_cli_lifecycle.py:243-251`). `absl.flags.IntegerParser` non-integer diagnostic & `0x`/`0o` artifact: **new in 005**. |

### Additional Flag-Parsing Details

- **No automatic underscore aliasing**: `--config_check`, `--log_level`, `--dry_run`, `--health_port` are rejected as unknown flags (`stderr`, exit `2`): **unchanged from today** (`argparse` only registered hyphenated names at `src/polymarket_insider_tracker/__main__.py:72-102`; verified identical under `absl.flags` in [research.md §2](../research.md#2-hyphenated-flag-names-and-how-they-are-read)).
- **No prefix abbreviation**: Abbreviated prefixes such as `--dry` or `--conf` are rejected as unknown flags (`stderr`, exit `2`): **new in 005** (see compatibility table §9; `argparse` previously accepted unambiguous prefixes by default).
- **Precedence between `--help` and `--version`**: If both `--help` and `--version` are supplied without any invalid flag or positional error, `--help` takes precedence (prints help to `stdout`, exits `0`): **new in 005** (explicit deterministic ordering; under `argparse` whichever appeared first on argv ran first).
- **Invalid flags or extra positionals alongside `--help` or `--version`**: Because `FlagValues.__call__` validates all flags before `main()` inspects `parsed.help` / `parsed.version`, invalid flags or unexpected positional arguments fail closed with exit `2` on `stderr` rather than being masked: **new in 005** (documented in §9).

---

## 3. Exact `--help` and `--version` Output

### 3.1 Literal `--help` / `-h` Output (`stdout`, exit `0`)

The text between `<!-- cli-help:start -->` and `<!-- cli-help:end -->` below is the **exact, byte-for-byte literal output** written to `stdout` (followed by a trailing newline) by both `polymarket-insider-tracker --help` (or `-h`) and `python -m polymarket_insider_tracker --help` (or `-h`), regardless of terminal width or whether a TTY is attached (**new in 005**; replaces the `argparse` help output at `src/polymarket_insider_tracker/__main__.py:59-104`, verified by `tests/test_cli_contract_drift.py` per `FR-001`, `FR-056`, `FR-057`, `NFR-015`):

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
  Value syntax: --flag VALUE or --flag=VALUE; boolean flags also accept
  --flag=true|false and --no<flag>. No sub-commands or positional arguments
  are accepted.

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

Exact single line written to `stdout` (followed by `\n`):

```text
polymarket-insider-tracker 0.1.0
```

- Exact string `f"{PROG_NAME} {APP_VERSION}"` where `PROG_NAME = "polymarket-insider-tracker"` and `APP_VERSION = __version__` (`"0.1.0"` at `src/polymarket_insider_tracker/__init__.py:3`): **unchanged from today** (`src/polymarket_insider_tracker/__main__.py:44,60,72-76`; `tests/test_main.py:641-648`; `tests/test_main_edges.py:160-169`).
- Identical output whether invoked as `polymarket-insider-tracker --version` or `python -m polymarket_insider_tracker --version`: **unchanged from today** for module invocation (`__main__.py:60,75`), **new in 005** for installed console script (`FR-055`, `FR-061`).

---

## 4. Exit Codes

| Code | Constant | Conditions Producing This Code | Provenance |
|---|---|---|---|
| `0` | `EXIT_SUCCESS` | (1) `-h` / `--help` displayed; (2) `--version` displayed; (3) `--config-check` passed offline validation; (4) pipeline ran and stopped cleanly on first `SIGINT` or `SIGTERM` within the shutdown timeout (`30.0 s`) while not in `PipelineState.ERROR` (recoverable per-trade or metadata errors do **not** turn a graceful shutdown into exit `1`). | **unchanged from today** (`src/polymarket_insider_tracker/__main__.py:47,331,349-354,750,794,800-801`; `tests/stories/test_cli_lifecycle.py:125-201`); documented in `--help` and `README.md`: **new in 005** (`FR-056`). |
| `1` | `EXIT_ERROR` | (1) Terminal background worker failure (`PipelineState.ERROR`, e.g. terminal HTTP 400/401/403/404/410 or `incompatible-schema` from trades source); (2) unhandled exception during startup or run (including health HTTP server port bind `OSError`); (3) graceful `pipeline.stop()` exceeds the single `shutdown_timeout` (`30.0 s`). | **unchanged from today** (`src/polymarket_insider_tracker/__main__.py:48,352-353,748-756,800-801`; `src/polymarket_insider_tracker/pipeline.py:413-419`; `tests/stories/test_cli_lifecycle.py:173-241`); documented in `--help` and `README.md`: **new in 005** (`FR-056`). |
| `2` | `EXIT_CONFIG_ERROR` | (1) Unknown CLI flag, missing flag value, invalid flag value (`--log-level`, non-integer `--health-port`, invalid boolean assignment, `--no<bool>=...`), or unreadable `--flagfile`; (2) unexpected positional argument (including after `--`); (3) `--health-port` outside `1`–`65535`; (4) Pydantic `ValidationError` on environment / `.env` settings (missing `DATABASE_URL`, invalid URL, retired official v1 `POLYMARKET_TRADES_URL`, asyncpg-only query option, out-of-range detector setting). | Conditions (3)–(4) and flag/positional exit code `2`: **unchanged from today** (`src/polymarket_insider_tracker/__main__.py:49,265-296,779-784`; `tests/test_main.py:337-366,650-657`; `tests/stories/test_cli_lifecycle.py:243-251`). Explicit mapping of `absl.flags` `(flags.Error, ValueError)` and positional arguments to exit `2`: **new in 005** (`FR-056`, `FR-061`). |
| `130` | `EXIT_INTERRUPTED` | (1) `KeyboardInterrupt` caught before/during startup before `GracefulShutdown` completes graceful teardown; (2) second `SIGINT` received while graceful shutdown is already in progress (`128 + signal.SIGINT.value == 130`). | **unchanged from today** (`src/polymarket_insider_tracker/__main__.py:50,751-753`; `src/polymarket_insider_tracker/shutdown.py:263-267`; `tests/test_main_edges.py:125-135`); catching `KeyboardInterrupt` around `asyncio.run(...)` in `main()` as well as inside `run_pipeline()` so pre-loop interrupts also exit `130` cleanly without a traceback: **new in 005**; documented in `--help` and `README.md`: **new in 005** (`FR-056`). |
| `143` | `128 + SIGTERM` | Second `SIGTERM` received while graceful shutdown is already in progress (`sys.exit(128 + signal.SIGTERM.value)`). | **unchanged from today** (`src/polymarket_insider_tracker/shutdown.py:263-267`); explicitly documented in `--help` and contract: **new in 005** (`FR-056`). |

---

## 5. `stdout` vs `stderr` Stream Routing by Mode

| Mode | Written to `stdout` | Written to `stderr` | Exit Code | Provenance |
|---|---|---|---|---|
| **Help** (`-h` / `--help`) | Exact literal help block (§3.1) | Nothing | `0` | Stream & exit `0`: **unchanged from today** (`tests/test_main.py:629-640`). Exact content: **new in 005**. |
| **Version** (`--version`) | `polymarket-insider-tracker 0.1.0\n` | Nothing | `0` | **unchanged from today** (`src/polymarket_insider_tracker/__main__.py:72-76`; `tests/test_main.py:641-648`). |
| **CLI Usage Error** (unknown flag, missing value, invalid flag value, extra positional arg) | Nothing | Single-line or multi-line usage error prefixed with `polymarket-insider-tracker: error: <detail>` followed by `Run 'polymarket-insider-tracker --help' for usage.` | `2` | Nothing on `stdout`, error on `stderr`, exit `2`: **unchanged from today** (`tests/test_main.py:650-657`). Exact `absl.flags`-backed error formatting: **new in 005**. |
| **Configuration Error** (`--health-port` out of `1`–`65535`, missing/invalid env or `.env` setting) | Nothing | `Configuration validation failed:` followed by indented value-free, redacted `  <field>: <safe message>` lines (never echoing raw secrets or credential-bearing URLs). | `2` | **unchanged from today** (`src/polymarket_insider_tracker/__main__.py:176-296,782-784`; `tests/test_main.py:130-222,337-349`; `tests/test_main_edges.py:41-68`; `tests/stories/test_cli_lifecycle.py:243-251`). |
| **Config Check** (`--config-check`, valid config) | (1) Startup banner (§6); (2) `Configuration is valid! Offline syntax and structure checks passed.`; (3) offline-only note (`Note: --config-check validates syntax and configuration only; runtime readiness requires reachable PostgreSQL, Redis, and trade acquisition sources.`); (4) blank line; (5) redacted `Configuration:` summary (including `Alert Path:` disclosure); (6) `Checking component availability...` and Discord/Telegram configured status. | Only Python `warnings` (if any deprecated setting such as `POLYMARKET_WS_URL`, `POLYMARKET_API_KEY`, or legacy `DATABASE_URL` driver emits a `UserWarning` via `warnings.warn`, which Python writes to `stderr` by default — value-free, never containing secrets). | `0` | **unchanged from today** (`src/polymarket_insider_tracker/__main__.py:299-331,790-794`; `src/polymarket_insider_tracker/config_summary.py:11-47`; `src/polymarket_insider_tracker/config.py:265-268`; `src/polymarket_insider_tracker/deprecated_api_key.py:24-28`; `tests/test_main.py:224-318`). |
| **Normal Run / Dry Run** (no `--config-check`, valid config) | (1) Startup banner (§6); (2) redacted `Configuration:` summary (including `Alert Path:` disclosure); (3) structured application logs from `configure_logging` (`stream: ext://sys.stdout`, filtered by `_RedactingLogFilter`), including startup `default alert path unreachable` / `reachable` log record. | Only Python `warnings` on deprecated settings (value-free) or interpreter-level fatal errors. No application log records go to `stderr` (`ABSLHandler` is never installed). | `0`, `1`, `130`, or `143` | **unchanged from today** (`src/polymarket_insider_tracker/__main__.py:107-170,392-414,706-801`; `src/polymarket_insider_tracker/config_summary.py:11-47`; `tests/console_capture.py:18-21`). Explicit guarantee that `ABSLHandler` is never attached: **new in 005**. |
| **Interrupt** (`SIGINT` / `SIGTERM` / `KeyboardInterrupt`) | First `SIGINT`/`SIGTERM` after loop start: structured shutdown log lines on `stdout` (`Received SIGINT/SIGTERM - initiating graceful shutdown...`, `Shutdown signal received, stopping pipeline...`), then clean exit `0` (or `1` if stop times out). Pre-loop `KeyboardInterrupt`: nothing extra beyond `Interrupted by user` (if logging configured) or clean exit `130`. | Nothing on clean `SIGINT`/`SIGTERM` or handled `KeyboardInterrupt`. | `0` (first graceful signal), `1` (stop timeout), `130` (`KeyboardInterrupt` or 2nd `SIGINT`), `143` (2nd `SIGTERM`) | Graceful signal handling & `run_pipeline` `KeyboardInterrupt`: **unchanged from today** (`src/polymarket_insider_tracker/__main__.py:745-753`; `src/polymarket_insider_tracker/shutdown.py:257-273`; `tests/stories/test_cli_lifecycle.py:125-170`). Handling pre-loop `KeyboardInterrupt` in `main()` cleanly with exit `130`: **new in 005**. |

---

## 6. Startup Banner

Printed verbatim to `stdout` by `print_banner()` on both `--config-check` and normal/dry-run startup (after configuration validation succeeds and `configure_logging` runs; **never** printed for `--help`, `--version`, CLI usage error, or configuration error):

```text

╔══════════════════════════════════════════════════════════════╗
║                                                              ║
║                  Polymarket Insider Tracker                  ║
║                            v0.1.0                            ║
║                                                              ║
╚══════════════════════════════════════════════════════════════╝
```

- Exact box geometry, `APP_NAME = "Polymarket Insider Tracker"`, `v{APP_VERSION}`, and placement after config validation: **unchanged from today** (`src/polymarket_insider_tracker/__main__.py:43-44,159-170,790`; `tests/test_main.py:104-118`).

---

## 7. Non-Interactive / No-TTY Behavior

When `stdin`, `stdout`, or `stderr` is piped, redirected to a file, or running under a service manager / container with no terminal attached (`isatty() == False`):

1. **No interactive prompts or debugger entry**: The CLI never reads `stdin`, never prompts for confirmation, and never enters `pdb` (because `absl.app` and `--pdb`/`--run_with_pdb` are not loaded): **unchanged from today** for non-interactivity (`src/polymarket_insider_tracker/__main__.py:772-801`), **new in 005** for guaranteed absence of `absl.app` post-mortem debugger hooks.
2. **No ANSI color codes or cursor escapes**: Banner, `--help`, `--version`, `--config-check` summary, logs, and errors emit plain UTF-8 text without ANSI escape sequences: **unchanged from today** (`src/polymarket_insider_tracker/__main__.py:123-170,257-263,299-331`; `src/polymarket_insider_tracker/config_summary.py:11-47`).
3. **Terminal-width-independent `--help`**: `--help` emits the exact fixed literal block (§3.1) regardless of `COLUMNS` or `isatty()`: **new in 005** (avoids `absl.flags._helpers.get_help_width()` terminal-size dependence).
4. **Clean `EPIPE` handling on `--help` / `--version`**: If `stdout` closes early (for example `polymarket-insider-tracker --help | head -n 5`), `BrokenPipeError` is suppressed cleanly without printing a traceback: **new in 005**.
5. **UTF-8 box-drawing characters in banner**: `print_banner()` writes Unicode box-drawing characters (`╔═╗║╚╝`) unconditionally regardless of TTY: **unchanged from today** (`src/polymarket_insider_tracker/__main__.py:161-169`).
6. **Stream buffering**: Python's standard block-buffering applies when `stdout` is piped unless `PYTHONUNBUFFERED=1` or `-u` is set by the caller: **unchanged from today** (`tests/stories/test_cli_lifecycle.py:65`).

---

## 8. Abseil-Provided Flags & Parsing Artifacts

### 8.1 Abseil Flags Excluded by Design (`absl.app` and `absl.logging`)

Because the CLI uses an isolated `absl.flags.FlagValues` instance and never imports or calls `absl.app.run` or `absl.logging.use_absl_handler()` (**new in 005**; see [research.md §5 & §7](../research.md#5---help---helpshort---helpfull-and-abseils-own-flags)), the following 19 `absl.app` / `absl.logging` flags are **NOT registered** and are **rejected as unknown flags (`stderr`, exit `2`)**:

- `absl.app`: `--helpshort`, `--helpfull`, `--helpxml`, `-?`, `--only_check_args`, `--only_check_flags`, `--pdb`, `--pdb_post_mortem`, `--run_with_pdb`, `--run_with_profiling`, `--profile_file`, `--use_cprofile_for_profiling`.
- `absl.logging`: `--verbosity`, `-v`, `--logtostderr`, `--alsologtostderr`, `--log_dir`, `--stderrthreshold`, `--showprefixforinfo`, `--logger_levels`.

### 8.2 Abseil-Provided Directives / Artifacts That Remain Reachable (**Unsupported**)

The following behaviors are hardcoded inside `absl.flags.FlagValues.__call__` / `_parse_args` / `IntegerParser` in `absl-py 2.5.1` and remain reachable at runtime even on an isolated `FlagValues` instance. **All four are explicitly UNSUPPORTED** (not listed in `--help` or `README.md`, no compatibility guarantee across future releases, and must not be relied on by operators):

| Reachable Behavior | `absl-py 2.5.1` Source | Runtime Behavior | Support Status | Provenance |
|---|---|---|---|---|
| `--flagfile=<path>` / `--flagfile <path>` (and `-flagfile`) | `absl/flags/_flagvalues.py:730,1107-1120,1216-1303` | Reads lines from `<path>` and splices them into `argv` before parsing; unreadable file raises `CantOpenFlagFileError` → caught as `flags.Error`, exits `2` on `stderr`. | **Unsupported** (absl built-in; do not rely on it; configure via `.env` and environment variables). | **new in 005** (artifact of `absl-py`). |
| `--undefok=<names>` (and `-undefok`) | `absl/flags/_flagvalues.py:845-849,902-904` | Suppresses `UnrecognizedFlagError` for listed flag names. | **Unsupported** (absl built-in; do not pass unknown flags). | **new in 005** (artifact of `absl-py`). |
| Single-dash long names (e.g. `-dry-run`, `-log-level DEBUG`, `-version`, `-help`) | `absl/flags/_flagvalues.py:826-829` | Accepted by `FlagValues._parse_args` because a single leading `-` is stripped identically to `--`. | **Unsupported** (canonical documented syntax is `--<name>` for long flags and `-h` for short help). | **new in 005** (artifact of `absl-py`). |
| Hex (`0x...`) / octal (`0o...`) integer literals on `--health-port` | `absl/flags/_argument_parser.py:281-287` | `IntegerParser.convert` parses `0x`/`0o` prefixes into integers before the `1–65535` check. | **Unsupported** (canonical documented syntax is base-10 decimal `1`–`65535`). | **new in 005** (artifact of `absl-py`). |

---

## 9. Compatibility Table & Principle V Migration Notes (`4380f24` → Feature 005)

Every invocation that worked at baseline revision `4380f24` (gathered from `tests/test_main.py`, `tests/test_main_edges.py`, `tests/stories/test_cli_lifecycle.py`, `README.md`, and `argparse` defaults) is mapped below:

| # | Invocation / Call at `4380f24` | Source Citation at `4380f24` | Behavior at `4380f24` | Behavior in Feature 005 | Compat Status & Migration Note |
|---|---|---|---|---|---|
| 1 | `python -m polymarket_insider_tracker` (valid env) | `README.md:84`; `tests/test_main.py:390-404` | Validates config, logs to stdout, prints banner + summary, runs pipeline; exits `0` (graceful stop) or `1` (error). | Identical. Also available as `polymarket-insider-tracker`. | **Unchanged** (superset: console script added). |
| 2 | `python -m polymarket_insider_tracker` (missing `DATABASE_URL`) | `tests/test_main.py:359-366` | Prints value-free validation error to `stderr`; exits `2`. | Identical. | **Unchanged**. |
| 3 | `python -m polymarket_insider_tracker --help` | `README.md:93`; `__main__.py:59-70` | Prints `argparse` help to `stdout`; exits `0`. | Prints fixed literal help (§3.1) with truthful `FR-001` description, env fallbacks, defaults, precedence, and exit codes to `stdout`; exits `0`. | **Compatible (improved text)** — exit code `0`, `stdout`, and all flag names preserved. Any script scraping the old `"Detect insider trading"` or `"(default: from settings)"` prose must update to the §3.1 text. |
| 4 | `main(["-h"])` / `python -m polymarket_insider_tracker -h` | `tests/test_main.py:629-640` | Prints help containing `polymarket-insider-tracker`, `--config-check`, `--dry-run`, `--log-level` to `stdout`; exits `0`. | Identical stream, exit `0`, and all asserted tokens preserved (renders §3.1). | **Compatible (improved text)**. |
| 5 | `main(["--version"])` / `python -m polymarket_insider_tracker --version` | `README.md:94`; `tests/test_main.py:641-648`; `tests/test_main_edges.py:160-169` | Prints `polymarket-insider-tracker 0.1.0` to `stdout` without validating config; exits `0`. | Identical (`polymarket-insider-tracker 0.1.0\n` to `stdout`, exit `0`, before config validation). | **Unchanged**. |
| 6 | `main(["--config-check"])` / `python -m polymarket_insider_tracker --config-check` | `README.md:83,95`; `tests/test_main.py:350-357,610-623` | Validates offline config, prints banner + offline check message + redacted summary + Discord/Telegram status to `stdout`; exits `0` (valid) or `2` (invalid). | Identical. | **Unchanged**. |
| 7 | `main(["--config-check", "--dry-run"])` | `tests/test_main.py:368-375` | Offline config check with `Dry Run: True` in summary; exits `0`. | Identical. | **Unchanged**. |
| 8 | `main(["--config-check", "--dry-run", "--log-level", "DEBUG"])` | `tests/test_main.py:577-590` | Offline config check reflecting `Dry Run: True` and `Log Level: DEBUG`; exits `0`. | Identical. | **Unchanged**. |
| 9 | `main(["--dry-run"])` / `python -m polymarket_insider_tracker --dry-run` | `README.md:97`; `tests/test_main.py:377-388` | Runs pipeline with `settings.dry_run = True`, zero external sends, zero Redis dedup writes; exits `0`/`1`. | Identical. | **Unchanged**. |
| 10 | `main(["--dry-run", "--log-level", "WARNING"])` | `tests/test_main.py:592-608` | Applies both CLI overrides to `settings` and printed summary; runs pipeline. | Identical. | **Unchanged**. |
| 11 | `main(["--log-level", "DEBUG"])` / `python -m polymarket_insider_tracker --log-level DEBUG` | `README.md:96`; `tests/test_main.py:58-62` | Sets `settings.log_level = "DEBUG"` and detailed formatter. | Identical. | **Unchanged**. |
| 12 | `main(["--log-level=DEBUG"])`, `main(["--health-port=8080"])` | `argparse` standard `=` syntax (`__main__.py:84-102`) | Parses `=`-separated flag values identically to space-separated values. | Identical (`absl.flags` natively accepts `--flag=value` and `--flag value`). | **Unchanged**. |
| 13 | `main(["--health-port", "9090", "--dry-run"])` / `--health-port 8080` | `README.md:98`; `tests/test_main.py:323-335` | Overrides `settings.health_port = 9090` and `dry_run = True`. | Identical. | **Unchanged**. |
| 14 | `main(["--health-port", "99999"])` / repeated `--health-port <port> --health-port 70000` | `tests/test_main.py:337-349`; `tests/stories/test_cli_lifecycle.py:85,243-251` | Last value wins (`70000`/`99999`); prints `Configuration validation failed:\n  health_port: Port must be between 1 and 65535, got <N>` to `stderr`; exits `2`. | Identical (last value wins in `absl.flags`; range check preserved in `validate_config`). | **Unchanged**. |
| 15 | `main(["--log-level", "INVALID"])` | `tests/test_main.py:650-657` | Prints `argparse` message containing `"invalid choice"` to `stderr`; exits `2`. | Prints `polymarket-insider-tracker: error: flag --log-level=INVALID: value should be one of <DEBUG\|INFO\|WARNING\|ERROR\|CRITICAL>` to `stderr`; exits `2`. | **Changed error wording (Principle V migration note)**: Exit code (`2`) and stream (`stderr`) are unchanged, but the diagnostic text changes from `argparse`'s `"invalid choice"` to `absl.flags`'s `"value should be one of <DEBUG\|INFO\|WARNING\|ERROR\|CRITICAL>"`. Automation should check exit code `2` rather than `argparse`-specific English prose; `tests/test_main.py:657` is updated accordingly in the implement step. |
| 16 | Unknown flags (e.g. `--unknown`, `--backtest`, `--calibrate`) or unexpected positional args | `argparse` (`__main__.py:779`); `tests/detector/test_capability_consistency.py:746-768` | Prints `argparse` unrecognized-arguments error to `stderr`; exits `2`. | Prints `polymarket-insider-tracker: error: ...` to `stderr`; exits `2`. | **Changed error wording (Principle V migration note)**: Exit code (`2`) and stream (`stderr`) are unchanged; diagnostic wording reflects `absl.flags` (with optional `Did you mean:` suggestions) or `Unexpected positional argument(s): ...`. |
| 17 | `argparse` prefix abbreviations (e.g. `--dry`, `--conf`, `--ver`) | Implicit `argparse.ArgumentParser(allow_abbrev=True)` default at `__main__.py:59` | Unambiguous prefixes matched the long flag. | Rejected as unknown flag (`stderr`, exit `2`). | **Breaking for undocumented abbreviations (Principle V migration note)**: `absl.flags` does not expand prefix abbreviations. Pass the full documented flag name (`--dry-run`, `--config-check`, `--version`, `--log-level`, `--health-port`, `--help`, or `-h`). |
| 18 | `--help --unknown` or `--version --unknown` | Implicit `argparse` eager action order | Triggered `--help` / `--version` (exit `0`) before rejecting later unknown flags. | Fails closed with unknown-flag error (`stderr`, exit `2`). | **Changed edge behavior (Principle V migration note)**: Invoke `--help` / `-h` or `--version` without extraneous invalid flags. |
| 19 | Python API `create_parser() -> argparse.ArgumentParser` and `apply_cli_overrides(settings, argparse.Namespace)` | `src/polymarket_insider_tracker/__main__.py:53,759`; `tests/test_main.py:15,42-84`; `tests/detector/test_capability_consistency.py:29,746-768` | Returned `argparse.ArgumentParser` and accepted `argparse.Namespace`. | Replaced by `cli_flags.py` (`ParsedCliFlags`, `parse_cli_flags(argv)`, `registered_flag_names()`, `render_help_text()`) and `apply_cli_overrides(settings, parsed: ParsedCliFlags)`. | **Breaking Python internal/entry-point helper change (Principle V migration note)**: Authorized by owner decision moving from `argparse` to `absl-py` (`FR-061`). External callers invoking `polymarket_insider_tracker.__main__.main(argv)` remain unchanged; callers previously inspecting `create_parser()` migrate to `parse_cli_flags(argv)` and `registered_flag_names()`. `validate_config`, `run_config_check`, `configure_logging`, `print_banner`, `run_pipeline`, and `EXIT_*` constants remain unchanged. |
| 20 | `DRY_RUN=true` + `--nodry-run` (or `--dry-run=false`) | Not supported at `4380f24` (`action="store_true"`) | Rejected as unknown flag (exit `2`). | Overrides `DRY_RUN=true` to `settings.dry_run = False`. | **New in 005** (additive capability). |
