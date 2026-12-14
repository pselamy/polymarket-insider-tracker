# Research: Feature 005 — README-Promised CLI (`absl-py` & Open Rows)

**Feature**: `specs/005-readme-promised-cli`
**Date**: 2026-12-14
**Baseline Repository Revision**: `4380f24` (clarified spec at `3660b1b`)
**Proposed `absl-py` Version**: `absl-py 2.5.1` (PyPI published wheel `absl_py-2.5.1-py3-none-any.whl`; `Requires-Python: >=3.10`; `License-Expression: Apache-2.0`; zero transitive dependencies; ships `absl/py.typed`, `absl/app.pyi`, `absl/logging/__init__.pyi`).

Every `absl-py` finding below was verified directly against the installed `absl-py==2.5.1` wheel source files and by running isolated Python 3.11 probes against `absl-py==2.5.1`. File paths under `absl/` cite the exact modules and line numbers inside `absl-py 2.5.1`.

---

## 1. Proposed `absl-py` Dependency & Metadata

- **Question**: Which `absl-py` version should be pinned, and is it compatible with this repository's Python 3.11–3.13 matrix, license, and strict type gates (`mypy --strict` and `pyright` strict with `enableTypeIgnoreComments = false`)?
- **Checked**:
  - `absl_py-2.5.1.dist-info/METADATA` (PyPI wheel for `absl-py 2.5.1`)
  - `absl/py.typed`, `absl/app.pyi`, `absl/logging/__init__.pyi`, `absl/flags/_flagvalues.py:111,450,756-759,1415-1505`, `absl/flags/_defines.py:457-799`
  - Ran the repository's pinned `mypy --strict --python-version 3.11` and `pyright 1.1.411` (strict mode) against isolated probe modules importing `absl.flags` from `absl-py 2.5.1`.
- **Result**:
  - `absl-py 2.5.1` declares `Requires-Python: >=3.10`, classifiers for CPython 3.10–3.14, `License-Expression: Apache-2.0`, and zero transitive dependencies. We propose declaring `"absl-py>=2.5.1,<3.0"` in `pyproject.toml` `[project].dependencies` and pinning `absl-py==2.5.1` in `uv.lock` (matching how existing runtime dependencies are declared in `pyproject.toml:7-20`).
  - **Strict typing finding**: `pyright 1.1.411` strict mode reports `0 errors` on `flags.FlagValues()`, `flags.DEFINE_boolean`, `flags.DEFINE_enum`, `flags.DEFINE_integer`, `flags.FlagHolder[T]`, and `FlagValues.__call__`. However, `mypy --strict` (which enables `disallow_untyped_calls`) rejects calling `flags.FlagValues()` directly with `[no-untyped-call]` because `absl/flags/_flagvalues.py:111` defines `def __init__(self):` without a `-> None` return annotation.
  - **Verified clean workaround without stubs or ignores**: `copy.deepcopy(flags.FLAGS)` followed by `fv.remove_flag_values(list(fv))` produces a clean, empty, isolated `flags.FlagValues` instance whose `FlagHolder[T]` handles (`DEFINE_boolean`, `DEFINE_enum`, `DEFINE_integer`) pass **both** `mypy --strict` (`Success: no issues found`) and `pyright 1.1.411` strict (`0 errors, 0 warnings`) with zero `typings/` stubs and zero `# type: ignore` comments. Note that indexing `fv[name].value` directly triggers Pyright `reportUnknownMemberType` because `FlagValues.__getitem__` returns unparameterized `Flag` (`absl/flags/_flagvalues.py:525`); reading via typed `FlagHolder[T].value` avoids this completely.
  - **Risk / Unverified item**: Only CPython 3.11 was executed locally for `absl-py 2.5.1` probes; CPython 3.12 and 3.13 compatibility is attested by `absl-py 2.5.1`'s `METADATA` classifiers and must be confirmed by the `compatibility` matrix in CI during the implement step.

---

## 2. Hyphenated Flag Names and How They Are Read

- **Question**: Can an `absl.flags` flag name contain a hyphen (such as `config-check`, `log-level`, `dry-run`, `health-port`), does an underscore alias work automatically, and how is a hyphenated flag's value read?
- **Checked**:
  - `absl/flags/_flagvalues.py:462-476` (`FlagValues.__setitem__`)
  - `absl/flags/_flagvalues.py:525-546` (`__getitem__`, `__getattr__`)
  - `absl/flags/_flagvalues.py:851` (`flag_dict.get(name)`)
  - `absl/flags/_flagvalues.py:1090-1105` (`get_flag_value`)
  - `absl/flags/_flagvalues.py:1415-1518` (`FlagHolder`)
  - Live probe against `absl-py 2.5.1`.
- **Result**:
  - **Hyphens are allowed**: `FlagValues.__setitem__` (`absl/flags/_flagvalues.py:470-476`) rejects only non-strings, empty names, names containing `' '`, and names colliding with `dir(FlagValues)`. Hyphens (`-`) are accepted verbatim.
  - **No automatic underscore/hyphen equivalence**: `FlagValues._parse_args` looks up `flag_dict.get(name)` verbatim (`absl/flags/_flagvalues.py:851`). Defining `"config-check"` accepts `--config-check` and rejects `--config_check` with `UnrecognizedFlagError: Unknown command line flag 'config_check'. Did you mean: config-check ?`.
  - **Reading hyphenated flags**: Python attribute syntax `FLAGS.config-check` is invalid syntax. Hyphenated flags are read via:
    1. **`FlagHolder.value`** (chosen; `absl/flags/_flagvalues.py:1488-1504`): calls `getattr(self._flagvalues, self._name)` internally, works with hyphens, and preserves exact generic type `FlagHolder[T]`.
    2. `fv["config-check"].value` (`__getitem__`, `_flagvalues.py:525-527`).
    3. `getattr(fv, "config-check")` (`__getattr__`, `_flagvalues.py:533-546`).
    4. `fv.get_flag_value("config-check", default)` (`_flagvalues.py:1090-1105`).
- **Decision**: Define all CLI flags with their exact hyphenated names (`config-check`, `log-level`, `dry-run`, `health-port`, `version`, `help` with `short_name="h"`) and read them strictly through typed `FlagHolder[T].value`.

---

## 3. Flag Value Parsing (`--flag value`, `--flag=value`, Booleans, Integers, Enums, Repeated Flags)

- **Question**: How do `--flag value`, `--flag=value`, boolean `--flag`/`--noflag`, integer flags, enum flags, repeated flags, and `--` parse in `absl-py 2.5.1`?
- **Checked**:
  - `absl/flags/_flagvalues.py:803-895` (`FlagValues._parse_args`)
  - `absl/flags/_flag.py:103,186-198,348-395` (`Flag`, `BooleanFlag`, `EnumFlag`)
  - `absl/flags/_argument_parser.py:242-382` (`IntegerParser`, `BooleanParser`, `EnumParser`)
  - Live probe against `absl-py 2.5.1` covering 30 syntax variations.
- **Result**:
  - **Non-boolean flags (`--log-level`, `--health-port`)**:
    - Both `--flag value` and `--flag=value` parse identically (`absl/flags/_flagvalues.py:831-834,853-856`).
    - Single-dash long form (`-log-level DEBUG`, `-log-level=DEBUG`) is also accepted by `_parse_args` (`absl/flags/_flagvalues.py:826-829` strips either `--` or `-`). Our CLI contract marks double-dash `--flag` as canonical and single-dash long names (other than `-h`) as an unsupported `absl.flags` artifact.
  - **Boolean flags (`--dry-run`, `--config-check`, `--version`, `--help`)**:
    - `--dry-run` (no value) sets `value = 'true'` → `True` (`_flagvalues.py:853-854`).
    - `--nodry-run` (prefix `no` directly before flag name, no hyphen between `no` and `dry-run`) sets `value = 'false'` → `False` (`_flagvalues.py:857-864`).
    - `--no-dry-run` (with hyphen after `no`) is **rejected** as `UnrecognizedFlagError: Unknown command line flag 'no-dry-run'. Did you mean: dry-run ?`.
    - `--dry-run=<val>` accepts case-insensitive `'true'`, `'t'`, `'1'` (`True`) and `'false'`, `'f'`, `'0'` (`False`); any other value raises `IllegalFlagValueError` (`_argument_parser.py:301-310`, `_flag.py:212-216`).
    - **Critical exception edge case**: `--nodry-run=<anything>` (for example `--nodry-run=true`) raises a raw **`ValueError`** (`"--nodry-run=true does not take an argument"`), **not** `flags.Error` (`absl/flags/_flagvalues.py:861-862`). The CLI parser MUST catch `(flags.Error, ValueError)` so this exits cleanly with `EXIT_CONFIG_ERROR` (`2`) on `stderr` rather than an unhandled traceback.
    - Defining `--dry-run` with `default=None` (`FlagHolder[bool | None]`) cleanly represents three states: omitted (`None` → defer to `DRY_RUN` env var / default `false`), `--dry-run` (`True`), and `--nodry-run` / `--dry-run=false` (`False`, overriding `DRY_RUN=true`).
  - **Integer flags (`--health-port`)**:
    - `IntegerParser.convert` (`_argument_parser.py:275-287`) parses base-10 decimal strings and also accepts `0x...` hexadecimal and `0o...` octal strings (unlike `argparse`'s `type=int` which is base-10 only). Non-numeric strings raise `IllegalFlagValueError`.
    - **Critical compatibility finding**: `tests/stories/test_cli_lifecycle.py:243-251` (`CLI-06.AC-1`) and `tests/test_main.py:337-349` require out-of-range integers (such as `--health-port 70000` or `99999`) to exit `2` with `health_port` and `"Port must be between 1 and 65535, got 70000"` on `stderr`. Passing `lower_bound=1, upper_bound=65535` to `DEFINE_integer` would cause `absl.flags` to emit `"70000 is not an integer in the range [1, 65535]"` before `validate_config(health_port=...)` runs, breaking `CLI-06.AC-1`. Therefore we register `DEFINE_integer("health-port", None, ...)` without absl bounds and preserve `validate_config(health_port=...)` (`src/polymarket_insider_tracker/__main__.py:265-286`) as the single range validator for `1–65535`.
  - **Enum flags (`--log-level`)**:
    - `DEFINE_enum("log-level", None, ["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"], ...)` defaults to `case_sensitive=True` (`_flag.py:385`, `_argument_parser.py:331`). Lowercase `"debug"` or `"INVALID"` raises `IllegalFlagValueError: flag --log-level=<val>: value should be one of <DEBUG|INFO|WARNING|ERROR|CRITICAL>`.
    - Note that `argparse` previously emitted `"invalid choice: 'INVALID'"` (asserted in `tests/test_main.py:657`); under `absl-py` the exact diagnostic changes to `absl.flags`'s message while preserving exit code `2` and `stderr`.
  - **Repeated flags**: `Flag.__init__` defaults to `allow_overwrite=True` (`_flag.py:103,192-197`), so repeating any flag (for example `--health-port 8080 --health-port 70000`, used by `tests/stories/test_cli_lifecycle.py:85,247`) lets the last occurrence win, matching `argparse`.
  - **End-of-flags delimiter (`--`)**: `_parse_args` stops scanning flags at `--` and returns every subsequent token as an unparsed positional argument (`_flagvalues.py:820-823,912`).

---

## 4. Unknown Flags, Missing Values, and Extra Positional Arguments (Streams & Exit Codes)

- **Question**: What does `absl-py` do with unknown flags, missing flag values, and extra positional arguments, and which exit code and stream does it use?
- **Checked**:
  - `absl/flags/_flagvalues.py:733-745,806-824,896-913`
  - `absl/flags/_exceptions.py:33-112`
  - `absl/app.py:145-158,241-263,411-412,490-539`
  - Live probes in subprocesses against `absl-py 2.5.1`.
- **Result**:
  - **At the `absl.flags.FlagValues.__call__` layer**:
    - **Unknown flag** (e.g., `--foo`): raises `flags.UnrecognizedFlagError` (subclass of `flags.Error`, `_flagvalues.py:737-741`), optionally appending `. Did you mean: <names> ?` via Damerau-Levenshtein suggestions (`_helpers.py:167-197`).
    - **Missing value** (e.g., `--health-port` or `--log-level` at end of argv): raises `flags.Error("Missing value for flag --<name>")` (`_flagvalues.py:806-810`).
    - **Extra positional arguments** (e.g., `foo` or `-- --dry-run`): **not rejected** by `FlagValues.__call__`; GNU-getopt scanning (`__use_gnu_getopt = True`, `_flagvalues.py:148,812-818`) collects non-flag tokens anywhere in `argv` and returns `[program_name, *positional_args]` (`_flagvalues.py:745`). The application must inspect `remaining[1:]` and reject any unexpected positional arguments (`FR-061` AC-3).
    - **Special built-in flags**: `--flagfile` (`_flagvalues.py:730,1107-1120,1216-1303`) and `--undefok` (`_flagvalues.py:845-849,902-904`) are handled directly inside `FlagValues.__call__` even on an empty `FlagValues` instance. A missing flagfile raises `flags.CantOpenFlagFileError` (subclass of `flags.Error`); `--flagfile` with no argument raises `flags.IllegalFlagValueError`.
  - **At the stock `absl.app.run` layer**:
    - `parse_flags_with_usage` (`absl/app.py:241-263`) catches `flags.Error`, writes `FATAL Flags parsing error: ...` plus `Pass --helpshort or --helpfull to see help on flags.` to `sys.stderr`, and exits with code **`1`** (not `2`!).
    - `app.UsageError` (`absl/app.py:155,411-412`) writes `usage(shorthelp=True, writeto_stdout=False, detailed_error=error, exitcode=error.exitcode)` to `sys.stderr` and defaults to exit code **`1`** (customizable via `exitcode=2`).
- **Decision**: Because `FR-056`, `FR-058`, and `FR-061` require exit code **`2`** (`EXIT_CONFIG_ERROR`) on `stderr` for usage, unknown-flag, missing-value, invalid-value, and unexpected-positional-argument errors (matching `argparse` at `4380f24`), the CLI parses with an isolated `absl.flags.FlagValues` instance, catches `(flags.Error, ValueError)`, rejects non-empty `remaining[1:]`, writes an actionable message to `sys.stderr` (never `stdout`), and calls `sys.exit(EXIT_CONFIG_ERROR)` (`2`).

---

## 5. `--help`, `--helpshort`, `--helpfull`, and Abseil's Own Flags

- **Question**: What do `--help`, `--helpshort`, and `--helpfull` print in `absl-py 2.5.1`, which exit code do they use, and do absl's own flags (`--verbosity`, `--logtostderr`, `--pdb`, etc.) appear or can they be hidden?
- **Checked**:
  - `absl/app.py:48-89,160-239,269-280,490-539`
  - `absl/logging/__init__.py:297-366`
  - `absl/flags/__init__.py:207-224` (`SPECIAL_FLAGS`: `--flagfile`, `--undefok`)
  - `absl/flags/_flagvalues.py:287-330,946-1089` (`get_help`, `main_module_help`, `_render_flag_list`)
  - `absl/flags/_helpers.py:27-30,161-165,230-291` (`get_help_width`, `text_wrap`)
  - Live subprocess probes against `absl-py 2.5.1`.
- **Result**:
  - **Importing `absl.app` + `absl.logging` registers 19 flags on global `flags.FLAGS`** (plus 2 special flags in `SPECIAL_FLAGS` = 21 total):
    - From `absl.app` (12): `--run_with_pdb`, `--pdb_post_mortem`, `--pdb`, `--run_with_profiling`, `--profile_file`, `--use_cprofile_for_profiling`, `--only_check_args`, `--help` (`-?`), `--helpshort`, `--helpfull`, `--helpxml`, `--only_check_flags`.
    - From `absl.logging` (7): `--logtostderr`, `--alsologtostderr`, `--log_dir`, `--verbosity` (`-v`), `--logger_levels`, `--stderrthreshold`, `--showprefixforinfo`.
    - From `absl.flags` `SPECIAL_FLAGS` (2): `--flagfile`, `--undefok`.
  - **Cannot hide them cleanly under stock `app.run`**:
    - `--help` and `--helpshort` print `sys.modules['__main__'].__doc__`, `FLAGS.main_module_help()`, and `Try --helpfull to get a list of all flags.` to `sys.stdout` — and exit with code **`1`** (`absl/app.py:175-182`), NOT `0`!
    - `--helpfull` prints ALL 21 absl flags across `absl.app`, `absl.logging`, and `absl.flags` alongside application flags to `sys.stdout`, and also exits with code **`1`** (`absl/app.py:197-200`).
    - `-h` is **not registered** by stock `absl.app` (`HelpFlag.SHORT_NAME = '?'`, `absl/app.py:164`), so `main(["-h"])` fails with `Unknown command line flag 'h'` and exit code `1` (breaking `tests/test_main.py:629-640`).
    - Deleting absl's own flags from global `FLAGS` breaks `absl.app._register_and_parse_flags_with_usage` (`absl/app.py:324` indexes `FLAGS['verbosity']`) and `_run_main` (`absl/app.py:336-355` reads `RUN_WITH_PDB.value`, `RUN_WITH_PROFILING.value`, `PROFILE_FILE.value`).
  - **Console-script (`[project.scripts]`) failure in stock `app.run`**:
    - `app.usage()` reads `sys.modules['__main__'].__doc__` (`absl/app.py:509`) and `FLAGS.main_module_help()` looks up flags registered under `sys.argv[0]` (`absl/flags/_flagvalues.py:301,1045`).
    - Verified empirically in a subprocess probe: when flags are defined in a package module imported by a setuptools console-script shim (as with `polymarket-insider-tracker = "polymarket_insider_tracker.__main__:main"`), `FLAGS.main_module_help()` returns an **empty string**, so `polymarket-insider-tracker --help` prints zero application flags!
  - **Terminal-width wrapping**: `FlagValues.get_help()` wraps descriptions using `shutil.get_terminal_size(fallback=(80, 1)).columns` (`absl/flags/_helpers.py:161-164`), making output width-dependent across TTYs vs pipes unless rendered at a fixed width.
  - **When only `absl.flags` is imported** (without `absl.app` or `absl.logging`), `list(flags.FLAGS)` is **`[]`** (0 flags). Using an isolated `FlagValues` copy cleared via `remove_flag_values(list(fv))` guarantees that none of the 19 `absl.app`/`absl.logging` flags exist or are reachable, even if another library or test later imports `absl.app` or `absl.logging`. Only the 2 hardcoded `FlagValues.__call__` special directives (`--flagfile`, `--undefok`) remain reachable, and `contracts/cli.md` classifies both explicitly as **absl-provided, unsupported**.
- **Decision**: Do **not** use `absl.app.run`. Use `absl.flags` directly on an isolated `FlagValues` instance registering only the 6 supported flags (`-h`/`--help`, `--version`, `--config-check`, `--log-level`, `--dry-run`, `--health-port`). Render deterministic, fixed-format `--help` output to `sys.stdout` and exit `0` (verified byte-for-byte identical regardless of terminal width or console-script vs `python -m` invocation).

---

## 6. Providing `--version`

- **Question**: How can `--version` be provided in `absl-py 2.5.1`?
- **Checked**:
  - Searched all modules under `absl/` in `absl-py 2.5.1` (`absl/app.py`, `absl/flags/__init__.py`).
  - Verified behavior of `DEFINE_boolean("version", False, ...)` vs a `BooleanFlag` subclass.
- **Result**:
  - `absl-py 2.5.1` has **no built-in `--version` flag**.
  - Two clean approaches exist in `absl.flags`:
    1. **Plain `flags.DEFINE_boolean("version", False, ...)` checked immediately after `FlagValues.__call__`** (before `validate_config`): keeps flag parsing pure (no `sys.exit` side effect inside `parse()`), prints `f"{PROG_NAME} {APP_VERSION}"` (`polymarket-insider-tracker 0.1.0`) to `sys.stdout`, and exits `0`. Works without `DATABASE_URL` or any `.env` file (`tests/test_main.py:641-648`, `tests/test_main_edges.py:160-169`).
    2. Custom `flags.BooleanFlag` subclass overriding `parse()` to print and call `sys.exit(0)` (the pattern `absl.app.HelpFlag` uses at `absl/app.py:160-182`): triggers eagerly during `FlagValues.__call__` even if later tokens are unknown flags, but couples parsing to I/O and process exit.
- **Decision**: Register both `--help` (with `short_name="h"`) and `--version` as `flags.DEFINE_boolean(..., False, ...)` flags on the isolated `FlagValues` instance, and handle them in `main()` right after parsing and before `validate_config()`:
  - If `--help` (or `-h`) is true: print the exact help text to `sys.stdout` and `sys.exit(EXIT_SUCCESS)` (`0`).
  - Else if `--version` is true: print `polymarket-insider-tracker 0.1.0` to `sys.stdout` and `sys.exit(EXIT_SUCCESS)` (`0`).
  - Both run before `validate_config()`, so missing/invalid `.env` never blocks `--help` or `--version`.
  - If an unknown flag or invalid flag value is passed alongside `--help` or `--version`, parsing fails closed with `EXIT_CONFIG_ERROR` (`2`) on `stderr` (explicitly documented in `contracts/cli.md` compatibility table).

---

## 7. Interaction Between `absl.logging` and Application Logging / Redaction

- **Question**: How does `absl-py`'s logging setup interact with `configure_logging()` (`src/polymarket_insider_tracker/__main__.py:107-157`) and `_RedactingLogFilter` (`__main__.py:392-414`)?
- **Checked**:
  - `absl/app.py:471` (`logging.use_absl_handler()`)
  - `absl/logging/__init__.py:166-233,974-1018,1237-1253,1316-1360` (`ABSLHandler`, `PythonHandler`, `ABSLLogger`, `use_absl_handler`, `_initialize`)
  - Live subprocess probe running `app.run` followed by `logging.config.dictConfig(...)`.
- **Result**:
  - Merely importing `absl.logging` calls `_initialize()` (`absl/logging/__init__.py:1360`), which creates the `'absl'` `ABSLLogger` and `_absl_handler` (`ABSLHandler`) and registers 7 flags on global `flags.FLAGS`, though it does not attach `_absl_handler` to `logging.root` until `use_absl_handler()` is called.
  - Calling `absl.app.run()` invokes `absl.logging.use_absl_handler()` (`absl/app.py:471`), which removes existing stderr `StreamHandler`s and adds `ABSLHandler` (writing unredacted logs to `sys.stderr`) to `logging.root.handlers` **before** application `main()` executes.
  - When `configure_logging(level)` subsequently executes `logging.config.dictConfig(config)` (`__main__.py:156`), `dictConfig` replaces `logging.root.handlers` with the application's single redacted `StreamHandler` (`ext://sys.stdout` + `_RedactingLogFilter`), removing `ABSLHandler` from `logging.root.handlers`.
  - **Two hazards if `absl.app.run` were used**: (1) an unredacted `ABSLHandler` window exists on `logging.root` between `_run_init` and `configure_logging`, threatening `NFR-001`; (2) all 7 `absl.logging` CLI flags (`--verbosity`, `--logtostderr`, `--alsologtostderr`, `--log_dir`, `--stderrthreshold`, `--showprefixforinfo`, `--logger_levels`) would be accepted on the CLI and then silently ignored after `dictConfig` replaces root handlers, violating Constitution Principle II.
- **Decision**: Because the CLI imports only `absl.flags` (never `absl.app` or `absl.logging`), `use_absl_handler()` is never called, `ABSLHandler` is never attached to `logging.root`, and `configure_logging(settings.log_level)` + `_RedactingLogFilter` remain the sole, uninterrupted logging and redaction boundary (`NFR-001`, `tests/console_capture.py`, `tests/test_redaction.py`).

---

## 8. Signal Handling and Exit Codes Under `absl.app.run`

- **Question**: Does `absl.app.run` change OS signal handling (`SIGINT`, `SIGTERM`) or process exit codes?
- **Checked**:
  - `absl/app.py:334-356,374-433,462-485`
  - `src/polymarket_insider_tracker/shutdown.py:184-283` (`GracefulShutdown`)
  - Live subprocess probe checking `signal.getsignal(signal.SIGINT)` and `signal.getsignal(signal.SIGTERM)` before and inside `app.run`.
- **Result**:
  - `absl.app.run` does **not** modify `SIGINT` or `SIGTERM` signal handlers (`SIGINT` remains `default_int_handler`; `SIGTERM` remains `SIG_DFL`).
  - `absl.app._run_init` **does** call `faulthandler.enable()` (`absl/app.py:476-482`), which installs low-level C fault handlers for `SIGSEGV`, `SIGFPE`, `SIGABRT`, `SIGBUS`, and `SIGILL`, and calls `command_name.make_process_name_useful()` (`absl/app.py:469`).
  - `absl.app._run_main` passes `main(argv)`'s return value to `sys.exit(...)` (`absl/app.py:355`), while `HelpFlag` (`:181`), `HelpfullFlag` (`:200`), `parse_flags_with_usage` (`:263`), and `UsageError` (`:155`) all default to exit code **`1`** (in conflict with `0` for `--help` and `2` for flag/usage errors required by `FR-056` and `FR-058`).
  - `absl.app.run` intercepts non-zero exceptions if `--pdb_post_mortem` / `--pdb` is set and `sys.stdout.isatty()` (`absl/app.py:423-428`).
- **Decision**: Keeping `main(argv: Sequence[str] | None = None) -> NoReturn` calling `absl.flags` directly without `absl.app.run` preserves `GracefulShutdown` (`shutdown.py:184-283`), exact exit codes (`0`, `1`, `2`, `130`, and second-signal `128 + sig`), and deterministic non-interactive failure behavior.

---

## 9. Resetting Flags Between Tests

- **Question**: How are `absl.flags` values reset between tests, and what pitfalls exist with `runpy.run_module`?
- **Checked**:
  - `absl/flags/_flagvalues.py:477-489,756-759,928-936` (`DuplicateFlagError`, `__deepcopy__`, `unparse_flags`)
  - `absl/testing/flagsaver.py:230-269,322-418` (`save_flag_values`, `restore_flag_values`, `flagsaver`, `as_parsed`)
  - `tests/test_main_edges.py:159-169` (`runpy.run_module("polymarket_insider_tracker.__main__", run_name="__main__")`)
  - Live probes in Python 3.11 against `absl-py 2.5.1`.
- **Result**:
  - **Pitfall 1 (`unparse_flags()` log pollution)**: `FlagValues.unparse_flags()` (`absl/flags/_flagvalues.py:928-936`) resets all flags to defaults and marks `is_parsed() = False`, **but line 934 calls `logging.info('unparse_flags() called; flags access will now raise errors.')`**. If an earlier test ran `configure_logging("INFO")` (which directs root `INFO` logs to `sys.stdout`), calling `unparse_flags()` emits an unexpected log line onto `stdout`, contaminating captured CLI output.
  - **Pitfall 2 (`DuplicateFlagError` under `runpy.run_module`)**: Defining flags on global `flags.FLAGS` at top level in `__main__.py` causes `DuplicateFlagError` when `tests/test_main_edges.py:166` executes `runpy.run_module("polymarket_insider_tracker.__main__", run_name="__main__")` after `__main__` was already imported.
  - **Standard Abseil test utility (`absl.testing.flagsaver`)**: `flagsaver.save_flag_values()` / `restore_flag_values()` (`absl/testing/flagsaver.py:230-269`) saves and restores shallow copies of every `Flag.__dict__` without emitting any log line.
  - **Per-invocation isolated `FlagValues` (chosen)**: Defining the flag template once in a dedicated submodule `src/polymarket_insider_tracker/cli_flags.py` on a private deep-copied `FlagValues` (never mutating global `flags.FLAGS`) and deep-copying that template (`copy.deepcopy(_TEMPLATE)`) inside `parse_cli_flags(argv)` gives every CLI invocation and every test its own fresh, unparsed `FlagValues` instance automatically:
    - Zero shared mutable flag state between tests (no manual reset fixture required).
    - Zero `unparse_flags()` log noise on `stdout`.
    - Zero `DuplicateFlagError` under `runpy.run_module("polymarket_insider_tracker.__main__", run_name="__main__")`.
    - Safe for Hypothesis property-based tests running hundreds of flag combinations in a single test function.

---

## 10. Research Notes for Non-CLI Open Rows

### 10.1 `FR-021` Custom HTTP(S) Proxy v2 Envelope
- **Checked**: `src/polymarket_insider_tracker/ingestor/acquisition.py:76,85-87,227-294,349-378`, `src/polymarket_insider_tracker/ingestor/v2_smoke.py:25,94-135`, `src/polymarket_insider_tracker/endpoints.py:15-68`, `tests/test_trades_v2_config.py:99-118`, `tests/ingestor/test_v2_smoke.py:49-54`, `tests/ingestor/test_trades_source.py`.
- **Result**: `V2TradesSource` and `V2SmokeSource` already map non-`{data, pagination}` JSON (including a v1 JSON array) to `TradesTerminalError(..., reason="incompatible-schema")`, which `TradePoller` transitions into `IngestionState.FAILED` without advancing the durable Redis boundary. Removing the `path == "/v2/trades"` gate in `make_trades_source` and `make_smoke_source` leaves `TradesSourceClient` still live as `V2SmokeSource`'s base class (no Vulture dead code); `V2_TRADES_PATH` in `acquisition.py:76` must be removed if no longer referenced so Vulture stays green.

### 10.2 `FR-060` & `FR-049` Alert Disclaimer vs `PROHIBITED_TERMS`
- **Checked**: `src/polymarket_insider_tracker/alerter/formatter.py:96-135,150-185,213-269,285-351,361-393`, `tests/test_readme_sample.py:25-131`, `tests/detector/test_capability_consistency.py:63-69,770-832`.
- **Result**: `tests/detector/test_capability_consistency.py:63-69,817-832` checks `PROHIBITED_TERMS = ("insider trading confirmed", "illegal", "guaranteed profit", "financial advice", "buy now")` by naive case-insensitive substring matching across `title`, `body`, `plain_text`, `telegram_markdown`, and `str(discord_embed)`. Because the canonical disclaimer (`README.md:193`, `FR-060`, slice 004 `FR-017`) contains `"not proof of illegal activity or financial advice"`, the test must be **strengthened** (not weakened) during implementation: assert that the exact disclaimer constant is present in every alert format AND assert that zero `PROHIBITED_TERMS` appear anywhere outside the exact disclaimer text.

### 10.3 `NFR-012` Health Server Bind Address & `NFR-014` Local Port Collision
- **Checked**: `src/polymarket_insider_tracker/ingestor/health.py:28,730-750`, `src/polymarket_insider_tracker/pipeline.py:408-419`, `src/polymarket_insider_tracker/config.py:465-471`, `docker-compose.yml:6,25,42,54`, `.env.example:17`, `README.md:103,141,294`, `tests/stories/test_cli_lifecycle.py:230-241`.
- **Result**:
  - `HealthMonitor.start_http_server` binds `"0.0.0.0"` (`health.py:746`), which container probes and `tests/stories/test_cli_lifecycle.py:234` rely on. Adding optional `HEALTH_HOST` (default `"0.0.0.0"`) wired into `start_http_server(port=..., host=...)` plus explicit security documentation in `README.md` (unauthenticated server; binds `0.0.0.0` by default; set `HEALTH_HOST=127.0.0.1` for loopback-only operation) satisfies `NFR-012` with zero breaking change.
  - Keeping `HEALTH_PORT=8080` and changing optional Compose `ADMINER_PORT` default from `8080` to `8081` (`docker-compose.yml:42`, `.env.example:17`, `README.md:294`) resolves `NFR-014` without breaking `HEALTH_PORT=8080` expectations.

### 10.4 `NFR-015` Automated Help / README / Contract Drift Check
- **Checked**: `tests/test_readme_sample.py:14,25-163`, `pyproject.toml:37,51` (`hypothesis==6.170.1`, `markdown-it-py==4.2.0`), `scripts/_verify_policy.py:122,160`.
- **Result**: Both `markdown-it-py` and `hypothesis` are already locked dependencies. Implementing drift checks as ordinary pytest tests (`tests/test_cli_contract_drift.py` and `tests/test_cli_properties.py`) requires zero new homemade gate scripts, automatically runs under `scripts/verify.py --profile compatibility` and CI, and reuses the exact marker pattern (`<!-- cli-help:start -->` / `<!-- cli-help:end -->`) established by `tests/test_readme_sample.py`.
