# Quickstart & Validation Guide: README-Promised CLI

**Feature**: `specs/005-readme-promised-cli`
**Date**: 2026-12-14
**Contracts**: [cli.md](contracts/cli.md), [trades-url-envelope.md](contracts/trades-url-envelope.md), [alert-formatting.md](contracts/alert-formatting.md), [configuration-and-operations.md](contracts/configuration-and-operations.md)

This guide defines the runnable end-to-end validation steps for feature 005, including the newcomer walkthrough (`FR-046`, User Story 1, `SC-001`).

---

## 1. Foundation Setup (Under 5 Minutes, Offline & Isolated — `NFR-004`, `NFR-005`)

Prerequisites: CPython 3.11, 3.12, or 3.13; `uv >=0.11,<0.12`; Docker with Compose.

```bash
uv sync --locked --all-extras
cp .env.example .env
docker compose up -d --wait postgres redis
uv run --env-file .env python scripts/runtime_services.py --phase all
uv run --env-file .env alembic upgrade head
```

**Expected outcome**:
- Locked dependencies install including `absl-py==2.5.1` and the `polymarket-insider-tracker` console script.
- PostgreSQL (`5432`) and Redis (`6379`) start healthy; disposable migration cycle passes and cleans up without touching the configured application database; application database migrates to head.
- Zero requests are sent to Polymarket, Polygon, Discord, or Telegram.
- Total wall-clock time (excluding initial PostgreSQL/Redis image download) is `< 300 s`.

---

## 2. Newcomer Walkthrough — Default Unreachable Disclosure (`FR-046`, User Story 1 AS1)

Run configuration validation using the default `DETECTOR_ALERT_THRESHOLD=0.80` from `.env`:

```bash
uv run --env-file .env polymarket-insider-tracker --config-check
```

**Expected outcome** (`stdout`, exit code `0`, zero external network calls):
- Prints the 664-byte startup banner and offline-only notice (`Configuration is valid! Offline syntax and structure checks passed.`).
- Prints the redacted `Configuration:` summary including:
  ```text
  Alert Path: unreachable (threshold 0.800, best-case score 0.450, wallet group unqualified_pre_T027)
  ```
- Confirms `python -m polymarket_insider_tracker --config-check` produces identical output and exit code `0`.

---

## 3. Newcomer Walkthrough — Dry Run at Threshold `0.40` (`FR-046`, `FR-049`, `FR-060`, User Story 1 AS2)

### 3.1 Verify Reachable Alert Path Offline

Lower `DETECTOR_ALERT_THRESHOLD` to `0.40` and pass `--dry-run`:

```bash
DETECTOR_ALERT_THRESHOLD=0.40 uv run --env-file .env polymarket-insider-tracker --config-check --dry-run
```

**Expected outcome** (`stdout`, exit code `0`):
- `Dry Run: True`
- `Alert Path: reachable (threshold 0.400, best-case score 0.450, wallet group unqualified_pre_T027)`

### 3.2 Verify the Complete Deterministic Walkthrough End to End (`0.80` Disclosure + `0.40` Dry-Run Sample Receipt)

Run the dedicated deterministic newcomer walkthrough test (planned in feature 005 — zero external network contacts):

```bash
uv run pytest tests/integration/test_newcomer_walkthrough.py::test_newcomer_walkthrough_default_disclosure_and_040_dry_run -v -s
```

**Named deterministic fixture & observable receipt**:
- **Fixture**: `README_WALKTHROUGH_TRADE` and `README_WALKTHROUGH_MARKET` (shared with `tests/test_readme_sample.py::_fixture_assessment`: wallet `0x7a3c9e2f0d4b8a61c5e7f3b2d9a0c4e8f1a2f91d`, market `"Will X announce Y by March 2026?"`, category `"science"`, fresh stamped 24h volume `$10,000`, `BUY Yes`, `5000` shares @ `$0.65` = `$3,250.00`).
- **Assertions verified together in one test**:
  1. Default `main(["--config-check"])` (`DETECTOR_ALERT_THRESHOLD=0.80`) exits `0` and prints `Alert Path: unreachable (threshold 0.800, best-case score 0.450, wallet group unqualified_pre_T027)`.
  2. `main(["--config-check", "--dry-run"])` (`DETECTOR_ALERT_THRESHOLD=0.40`) exits `0` and prints `Dry Run: True` and `Alert Path: reachable (threshold 0.400, best-case score 0.450, wallet group unqualified_pre_T027)`.
  3. The deterministic v2-default dry-run pipeline (`DETECTOR_ALERT_THRESHOLD=0.40`, `dry_run=True`, `DETECTOR_PERSIST_ASSESSMENTS=true`) persists a `004.1` `risk_assessments` row with `weighted_score == Decimal("0.450")`, `signals_triggered == 1`, `should_alert is True`, and `delivery_disposition == "dry_run"`, performs `0` Discord/Telegram sends, writes `0` Redis `alert:dedup:*` or `alert:ambiguous:*` keys, and emits/displays the exact `AlertFormatter(verbosity="detailed")` plain-text alert matching `README.md`'s `<!-- sample-alert:start -->`...`<!-- sample-alert:end -->` block byte-for-byte (including the `FR-060` research-only disclaimer; see [contracts/alert-formatting.md §1–§2](contracts/alert-formatting.md#1-canonical-research-only-disclaimer-fr-060)).

Additionally run the full formatter and README sample suites:

```bash
uv run pytest tests/integration/test_end_to_end.py tests/test_readme_sample.py tests/alerter/test_formatter.py -v
```

### 3.3 Optional Live Dry Run Against Public Polymarket Data

To watch live public trades safely with zero external alert sends or Redis dedup writes:

```bash
DETECTOR_ALERT_THRESHOLD=0.40 uv run --env-file .env polymarket-insider-tracker --dry-run
```

Press `Ctrl+C` (`SIGINT`) once to verify graceful shutdown and exit code `0`. (If running on a multi-interface host where you want loopback-only health endpoints, set `HEALTH_HOST=127.0.0.1` in `.env` per `NFR-012`.)

---

## 4. CLI Interface, Parity & Property-Based Validation (`FR-055`–`FR-061`, `NFR-015`)

### 4.1 Console Script & Module Entry-Point Parity

```bash
uv run polymarket-insider-tracker --help
uv run python -m polymarket_insider_tracker --help
uv run polymarket-insider-tracker --version
uv run python -m polymarket_insider_tracker --version
```

**Expected outcome**:
- Both `--help` invocations emit the exact 2,404-byte literal help block in [contracts/cli.md §3.1](contracts/cli.md#31-literal---help---h-output-stdout-exit-0) to `stdout` and exit `0`, even with no `.env` or `DATABASE_URL` set.
- Both `--version` invocations emit the exact 33-byte `b"polymarket-insider-tracker 0.1.0\n"` to `stdout` and exit `0`.
- Banned Abseil directives (`--flagfile`, `-flagfile`, `--undefok`, `-undefok`, with or without `=value`) are neutralized in Stage 1 before `FlagValues.__call__` runs, so **no file named by `--flagfile` is ever opened or read under any invocation** and `--undefok` can never suppress unknown flags. When paired with an eager `-h`/`--help` or `--version` that fires (for example `--help --flagfile=x`, `--flagfile=x --help`, `--version --flagfile=x`, `--flagfile=x --version`, `--help --undefok=foo`, `--help -- --flagfile=x`), the CLI prints help/version and exits `0` with `0` files opened (`#2`, preserving `4380f24`). Otherwise (e.g. `--flagfile=x`, `--undefok=foo`, `--help=false --flagfile=x`, `--flagfile=x -- --help`, `-- --flagfile=x`, `--log-level --flagfile=x --help`), it writes a value-free usage error to `stderr` with `0` bytes on `stdout`, opens `0` files, and exits `2`.
- For invocations where **no eager `--help`/`-h` or `--version` fires** (defined in [contracts/cli.md §2.3](contracts/cli.md#23-exact-syntax-edge-cases--multi-error-selection-rules) Stages 1–3: no true help/version trigger in flag position before standalone `--` without an earlier Stage 2 step 1 known-flag error), banned directives (`--flagfile=x`, `--undefok=foo`), unknown, abbreviated, or single-dash flags in standalone flag position (`--unknown`, `--unknown --`, `--dry`, `--conf`, `--he`, `--h`, `--verbosity`, `--pdb`, `-dry-run`), invalid CLI values (`--log-level INVALID`, `--health-port 0x1f90`, `--health-port 8080.0`), missing values at end of `argv` or immediately before standalone `--` (`--log-level --`, `--health-port --`, `--log-level -- --help`, `--log-level -- INFO`), bare `--` (or `-- --help` / `-- --flagfile=x`, when Stage 2 succeeds without eager help/version), separated boolean values (`--dry-run false`), or unexpected positional arguments in standalone argument position (`extra`, never as the consumed value of `--log-level` or `--health-port`) write value-free usage errors to `stderr` with `0` bytes on `stdout`, open `0` files, and exit `2`. Valid Python `int()` `--health-port` integers outside `1`–`65535` (such as `--health-port 99999` or `--health-port -1`, when no CLI usage error or eager help/version fires) emit `health_port: Port must be between 1 and 65535, got <N>` to `stderr` with `0` bytes on `stdout` and exit `2` (unchanged from today, preserved per owner decision `#5`, `PIT-DEC-007`).
- Conversely, when an eager `--help`/`-h` or `--version` trigger **does** fire (a true help/version trigger appears in flag position before any standalone `--`, and no earlier Stage 2 step 1 known-flag error precedes the first such trigger — e.g. `--help --flagfile=x`, `--flagfile=x --help`, `--version --flagfile=x`, `--help --undefok=foo`, `--he --help`, `extra --help`, `--help --`, `--version --unknown`, `--help --log-level INVALID`, `--help --log-level --`), the CLI exits `0`, opens `0` files, and writes the exact 2,404-byte `--help` or 33-byte `--version` bytes to `stdout` with `0` bytes on `stderr` (`#2`).

### 4.2 Automated Drift & Property Tests (Ordinary Pytest — Zero Homemade Scripts)

```bash
uv run pytest tests/test_main.py tests/test_main_edges.py tests/test_cli_contract_drift.py tests/test_cli_properties.py tests/detector/test_capability_consistency.py -v
```

**Expected outcome**:
- Exact UTF-8 `bytes` parity for `--help`, `--version`, and `print_banner()` across `contracts/cli.md`, `polymarket-insider-tracker`, and `python -m polymarket_insider_tracker`.
- Every exit code defined in `contracts/cli.md` (`0`, `1`, `2`, `130`, `141`, `143`, and the `128 + N` unhandled-signal rule) agrees across `--help`, [the CLI reference](../../docs/configuration.md#exit-codes), and `contracts/cli.md`.
- 100% of `config.py` `BaseSettings` aliases documented in [the environment table](../../docs/configuration.md#environment-variables) and `.env.example`, and `pyproject.toml` `[project]` declares MIT `license` metadata (`FR-054` / `PIT-NFR-024`).
- All five default local ports pairwise distinct (`5432`, `6379`, `8080`, `8081`, `5540`).
- Hypothesis properties hold across unconditional CLI-over-env precedence (including invalid env/`.env` values), value-free secret non-echo on all CLI error paths, zero file opens on `--flagfile` and zero unknown-flag suppression on `--undefok`, fail-closed rejection (exit `2`, empty `stdout`) of non-eager banned directives, abbreviated/unknown flags (`#1`), missing values (including `--` directly after `--log-level`/`--health-port`), bare `--` (Stage 3 Class 10 only after Stage 2 succeeds, with `--flagfile=x --` reporting Stage 2 Class 1 and `--unknown --` reporting Stage 2 Class 3), and unexpected positional arguments — generated strictly in standalone argument position at atomic-chunk boundaries (never as the consumed value of `--log-level` or `--health-port`) — whenever no eager help/version fires, and the complementary eager help/version property (exit `0`, exact `--help`/`--version` bytes on `stdout`, empty `stderr`, `0` files opened) whenever one does fire (`#2`, including paired with `--flagfile`/`--undefok`).

### 4.3 Custom Proxy v2-Envelope Verification (`FR-021`)

```bash
uv run pytest tests/test_trades_v2_config.py tests/ingestor/test_v2_smoke.py tests/ingestor/test_v2_acquisition.py -v
```

**Expected outcome**:
- Custom HTTP(S) proxy URLs on any path (e.g., `/trades`, `/polymarket/v2/trades`) construct `V2TradesSource` / `V2SmokeSource`.
- Retired official v1 URL continues to fail validation with its value-free migration message.
- A custom proxy returning a v1 JSON-array body fails closed with terminal `incompatible-schema` without advancing the Redis boundary.

---

## 5. Local Port Collision & Full Verification Gates (`NFR-014`, Constitution Principle V)

Start optional development tools alongside the tracker to confirm zero port collisions (`Adminer` on `8081`, tracker health on `8080`, `RedisInsight` on `5540`):

```bash
docker compose --profile tools up -d --wait
```

Run the repository's required verification profiles before opening or merging the implementation PR:

```bash
uv run python scripts/verify.py --profile static
uv run python scripts/verify.py --profile compatibility
uv run --env-file .env python scripts/verify.py --profile services
uv run --locked --group dev python -m quality.verify
```
