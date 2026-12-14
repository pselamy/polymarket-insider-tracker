# Data Model: Command-Line Interface & Configuration Deltas

**Feature**: `specs/005-readme-promised-cli`
**Date**: 2026-12-14
**Spec**: [spec.md](spec.md)

This document defines the typed boundary entities, configuration deltas, alert payload structures, and CLI execution state transitions introduced or updated by feature `005-readme-promised-cli`. *(Break #1–#5 Option A [Preserve / Keep today's behavior] structures are shown as the active default; Option B alternatives are noted per [plan.md](plan.md#behavior-changes-that-need-the-owners-approval).)*

**Storage schema impact**: **None.** Feature 005 adds no Alembic migrations, alters no PostgreSQL tables (`risk_assessments`, `funding_transfers`, etc.), and alters no Redis key patterns (`alert:dedup:*`, `alert:ambiguous:*`, observation boundary keys).

---

## 1. Command-Line Flag Entities (`src/polymarket_insider_tracker/cli_flags.py`)

### 1.1 `_FlagBundle` (Private Flag Template)

Holds an isolated `absl.flags.FlagValues` instance (cloned from `flags.FLAGS` and cleared via `remove_flag_values`, never mutating global `flags.FLAGS`) paired with its strongly typed `absl.flags.FlagHolder[T]` handles:

| Field | Type | Registered Flag Name | Short Name | Default | Parser |
|---|---|---|---|---|---|
| `flag_values` | `flags.FlagValues` | — | — | Isolated empty clone | `FlagValues.__call__` |
| `help` | `flags.Flag[bool]` | `help` | `h` | `False` | `_EagerBoolParser(_EarlyHelp)` on `flags.Flag(..., boolean=True)` *(Option A; plain `BooleanParser` under Option B)* |
| `version` | `flags.Flag[bool]` | `version` | `None` | `False` | `_EagerBoolParser(_EarlyVersion)` on `flags.Flag(..., boolean=True)` *(Option A; plain `BooleanParser` under Option B)* |
| `config_check` | `flags.FlagHolder[bool]` | `config-check` | `None` | `False` | `BooleanParser` |
| `log_level` | `flags.FlagHolder[str \| None]` | `log-level` | `None` | `None` | `EnumParser(["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"], case_sensitive=True)` |
| `dry_run` | `flags.FlagHolder[bool \| None]` | `dry-run` | `None` | `None` | `BooleanParser` |
| `health_port` | `flags.FlagHolder[int \| None]` | `health-port` | `None` | `None` | `_Base10IntParser` (Python `int(argument)` base-10 rules, matching `argparse` `type=int` at `__main__.py:99`; `1`–`65535` range validated in `validate_config`) |

### 1.2 `ParsedCliFlags` (Typed Public Boundary Output)

Frozen dataclass produced by `parse_cli_flags(argv: Sequence[str]) -> ParsedCliFlags`. Makes invalid flag states unrepresentable past the CLI boundary:

| Field | Type | Semantics |
|---|---|---|
| `help` | `bool` | `True` when `-h` or `--help` (true) was triggered. |
| `version` | `bool` | `True` when `--version` (true) was triggered. |
| `config_check` | `bool` | `True` when `--config-check` (true) was requested. |
| `log_level` | `Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] \| None` | `None` if omitted (defer to `LOG_LEVEL` / `"INFO"`); otherwise the exact uppercase override. |
| `dry_run` | `bool \| None` | `None` if omitted (defer to `DRY_RUN` / `False`); `True` on `--dry-run` / `--dry-run=true`; `False` on `--nodry-run` / `--dry-run=false`. |
| `health_port` | `int \| None` | `None` if omitted (defer to `HEALTH_PORT` / `8080`); otherwise the parsed base-10 integer (range `1`–`65535` validated by `validate_config`). |

### 1.3 `_CompatArgumentParser` Compatibility Shim *(Break #3 Option A + Break #4 Option A — active default)*

Real `argparse.ArgumentParser` subclass returned by `create_parser() -> argparse.ArgumentParser` in `__main__.py` solely for Python importers while `main()` parses exclusively via `absl-py` (`cli_flags.parse_cli_flags()`):
- Preserves `isinstance(create_parser(), argparse.ArgumentParser)` and `.add_argument(...)` mutability (`Break #4 Option A`).
- Registers matching option strings (`-h`/`--help`, `--version`, `--config-check`, `--log-level`, `--dry-run`, `--nodry-run`, `--health-port` with `type=int`) so `_actions` naturally exposes `.option_strings` (`tests/detector/test_capability_consistency.py:746-768`).
- `parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace`: while un-mutated via `.add_argument(...)`, delegates to `parse_cli_flags(...)`, prints help/version and raises `SystemExit(0)` (or `141` on `BrokenPipeError`), prints value-free 2-line error to `stderr` and raises `SystemExit(2)` on `CliUsageError`, or returns `argparse.Namespace(config_check=parsed.config_check, log_level=parsed.log_level, dry_run=bool(parsed.dry_run), dry_run_override=parsed.dry_run, health_port=parsed.health_port)` — preserving `args.dry_run is False` on `[]` (`tests/test_main.py:76-84`). If mutated by `.add_argument(...)`, falls back to `argparse.ArgumentParser.parse_args(...)`.
- `format_help() -> str`: returns `render_help_text()`.
- *(If owner approves Break #4 Option B instead, `create_parser()` returns the non-`ArgumentParser` `absl.flags`-backed `CliParser` adapter; if owner approves Break #3 Option B, `create_parser()` is removed.)*

### 1.4 `CliUsageError` (Value-Free Diagnostic Error)

Typed `Exception` raised by `parse_cli_flags()` whenever Stage 1 (banned `--flagfile`/`--undefok`), Stage 2 (ambiguous prefix / forbidden single-dash syntax), Stage 3 (`flags.Error` / `ValueError` from `FlagValues.__call__`), or Stage 4 (bare `--` or unexpected positional arguments) fails.

Carries strictly one fixed value-free message from [contracts/cli.md §5.1](contracts/cli.md#51-exact-value-free-cli-usage-error-messages-stderr-exit-2--new-in-005) — **never** interpolating raw user input, unknown flag tokens, positional arguments, or raw `str(exc)` from `absl.flags`. Mapped by `main()` to the exact 2-line LF format on `stderr`, `0` bytes on `stdout`, and `EXIT_CONFIG_ERROR` (`2`).

### 1.5 `_SettingsOverrides` (`TypedDict` for Pre-Validation CLI Precedence)

```python
class _SettingsOverrides(TypedDict, total=False):
    LOG_LEVEL: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]
    DRY_RUN: bool
    HEALTH_PORT: int
```

Populated by `validate_config(health_port=..., log_level=..., dry_run=...)` only for non-`None` CLI overrides and passed via `Settings(**overrides)` so `pydantic-settings`'s `init_settings` source overrides both valid and invalid process-environment and `.env` values **before** field validation executes ([research.md §9.1](research.md#91-unconditional-cli-over-environment-precedence-finding-1)). When empty, `validate_config` delegates to `get_settings()`.

---

## 2. Configuration Setting Delta (`src/polymarket_insider_tracker/config.py`)

All existing settings in `Settings` and its seven nested `BaseSettings` groups remain compatible. Feature 005 makes one additive runtime field change and closes three documentation/metadata discrepancies:

| Setting (Env Alias) | Owner Model | Type & Validation | Default | Change in 005 |
|---|---|---|---|---|
| `HEALTH_HOST` | `Settings.health_host` | `str`; stripped non-empty host/interface string (rejects empty/whitespace-only values) | `"0.0.0.0"` | **New optional setting** (`NFR-012`); wired to `HealthMonitor.start_http_server(port=..., host=...)`; documented in `README.md` and `.env.example`. |
| `DETECTOR_DEDUP_WINDOW_SECONDS` | `DetectorSettings.dedup_window_seconds` | `int`, `ge=0` | `3600` | Unchanged in code (`config.py:400-405`); **newly documented** in `README.md` and `.env.example` (`FR-059`). |
| `DETECTOR_SIZE_VOLUME_THRESHOLD` | `DetectorSettings.size_volume_threshold` | `StrictNonBoolFloat`, `gt=0.0`, `allow_inf_nan=False` | `0.02` | Unchanged in code (`config.py:418-424`); `README.md` and `.env.example` updated from `(0.0, 1.0]` to `> 0.0` (`FR-030`). |
| `POLYMARKET_TRADES_POLL_INTERVAL_SECONDS` | `PolymarketSettings.trades_poll_interval_seconds` | `int`, `ge=1`, `le=60` | `5` | Validation unchanged (`config.py:297-303`); `Field.description` updated to reflect the v2 `AttemptBudget` (`30/10 s`) instead of the stale v1 `5%` claim (`FR-033a`). |

### Complete Runtime Environment Variable Inventory (`FR-059`)

Every field alias on `Settings` (22 total, including `HEALTH_HOST` and the two deprecated settings) that the ordinary drift test (`tests/test_cli_contract_drift.py`) enforces across `config.py`, `README.md`, and `.env.example`:

1. `DATABASE_URL` (required)
2. `REDIS_URL` (default `redis://localhost:6379`)
3. `POLYGON_RPC_URL` (default `https://polygon-rpc.com`)
4. `POLYGON_FALLBACK_RPC_URL` (default unset)
5. `POLYMARKET_TRADES_URL` (default `https://data-api.polymarket.com/v2/trades`)
6. `POLYMARKET_TRADES_COVERAGE` (default `all`)
7. `POLYMARKET_TRADES_POLL_INTERVAL_SECONDS` (default `5`)
8. `POLYMARKET_TRADES_RECOVERY_HORIZON_SECONDS` (default `600`)
9. `POLYMARKET_WS_URL` (deprecated, default unset)
10. `POLYMARKET_API_KEY` (deprecated, default unset)
11. `DISCORD_WEBHOOK_URL` (default unset)
12. `TELEGRAM_BOT_TOKEN` (default unset)
13. `TELEGRAM_CHAT_ID` (default unset)
14. `DETECTOR_ALERT_THRESHOLD` (default `0.80`)
15. `DETECTOR_DEDUP_WINDOW_SECONDS` (default `3600`)
16. `DETECTOR_PERSIST_ASSESSMENTS` (default `true`)
17. `DETECTOR_FRESH_TRANSACTION_BOUNDARY` (default `5`)
18. `DETECTOR_SIZE_VOLUME_THRESHOLD` (default `0.02`)
19. `LOG_LEVEL` (default `INFO`)
20. `DRY_RUN` (default `false`)
21. `HEALTH_PORT` (default `8080`)
22. `HEALTH_HOST` (default `0.0.0.0`)

*(Docker Compose host-port variables `POSTGRES_PORT=5432`, `REDIS_PORT=6379`, `ADMINER_PORT=8081`, `REDIS_INSIGHT_PORT=5540` live in `docker-compose.yml` / `.env.example` / `README.md` and are separately checked for port uniqueness under `NFR-014`.)*

---

## 3. Formatted Alert Entity Delta (`src/polymarket_insider_tracker/alerter/formatter.py`)

`FormattedAlert` fields (`title`, `body`, `discord_embed`, `telegram_markdown`, `plain_text`, `links`) keep their exact dataclass shape (`src/polymarket_insider_tracker/alerter/models.py`). Feature 005 adds the invariant:

- **Invariant (`FR-060`)**: For every `RiskAssessment` and both `"compact"` and `"detailed"` verbosities, `RESEARCH_DISCLAIMER` appears in:
  - `body` (`Note: <RESEARCH_DISCLAIMER>`)
  - `plain_text` (`Note: <RESEARCH_DISCLAIMER>`)
  - `discord_embed["footer"]["text"]` (`Polymarket Insider Tracker | <RESEARCH_DISCLAIMER>`)
  - `telegram_markdown` (`_<escaped RESEARCH_DISCLAIMER>_`)
- Exact wording and sample rendering are owned by [contracts/alert-formatting.md](contracts/alert-formatting.md).

---

## 4. Trade-Source Envelope Selection State Transition (`FR-021`)

```text
POLYMARKET_TRADES_URL
        │
        ▼
  config validation (PolymarketSettings)
        ├── invalid HTTP(S) URL syntax  ──► ValidationError ──► stderr, exit 2
        ├── official v1 route           ──► ValidationError (value-free v2 migration msg) ──► stderr, exit 2
        └── any other valid HTTP(S) URL (official v2 OR custom proxy on any path)
                │
                ▼
      V2TradesSource (production) / V2SmokeSource (live smoke)
                │
                ├── valid {data, pagination} response ──► translate v2 rows ──► boundary proof/advance
                └── v1 JSON array or malformed schema ──► TradesTerminalError(reason="incompatible-schema")
                                                                │
                                                                ▼
                                                          IngestionState.FAILED
                                                          (Redis boundary unadvanced, /ready=503, exit 1)
```

---

## 5. CLI Execution Lifecycle & Exit-Code Transitions (`FR-056`, `FR-061`)

```text
argv (from polymarket-insider-tracker OR python -m polymarket_insider_tracker)
        │
        ▼
  parse_cli_flags(argv)   [Stage 1 banned-directive guard -> Stage 2 syntax/prefix guard ->
                           Stage 3 isolated FlagValues + _EagerBoolParser + _Base10IntParser ->
                           Stage 4 separator/positional check]
        ├── CliUsageError (value-free §5.1 Class 1..12)
        │       └──► exact 2-line LF stderr, 0 stdout bytes ──► exit 2
        ├── parsed.help == True    ──► stdout exact 2,136 bytes (§3.1) + flush ──► exit 0 (or 141 on EPIPE)
        ├── parsed.version == True ──► stdout exact 33 bytes (§3.2) + flush    ──► exit 0 (or 141 on EPIPE)
        └── valid operational flags
                │
                ▼
        validate_config(health_port=parsed.health_port, log_level=parsed.log_level, dry_run=parsed.dry_run)
                ├── health_port outside 1..65535 -> exact CLI-06.AC-1 stderr (echoes <N>, Break #5 Option A default) ──► exit 2
                ├── Settings(**overrides) raises ValidationError -> value-free redacted stderr ──► exit 2
                └── valid Settings (CLI overrides already won over invalid env / .env)
                        │
                        ▼
                configure_logging(settings.log_level)   [redacted stdout StreamHandler; no ABSLHandler]
                print_banner()                          [stdout exact 664 bytes (§6)]
                        │
                        ├── parsed.config_check == True
                        │       └──► run_config_check(settings) [stdout summary + Alert Path] ──► exit 0 (or 141 on EPIPE)
                        └── normal / dry-run pipeline
                                │
                                ▼
                        print_config_summary(settings)  [stdout]
                        asyncio.run(run_pipeline(settings, settings.dry_run))
                                ├── clean first SIGINT/SIGTERM within 30s & state != ERROR ──► exit 0
                                ├── PipelineState.ERROR / bind OSError / unhandled exc / stop timeout ──► exit 1
                                ├── KeyboardInterrupt (pre-loop or during run) / 2nd SIGINT ──► exit 130
                                ├── 2nd SIGTERM during shutdown / pre-handler SIGTERM (SIG_DFL) ──► exit 143 (-15)
                                └── other fatal OS signals (e.g. SIGKILL, SIGHUP) ──► OS default 128 + N (-N)
```
