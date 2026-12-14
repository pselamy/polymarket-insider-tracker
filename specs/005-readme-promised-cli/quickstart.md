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
- Prints the startup banner and offline-only notice (`Configuration is valid! Offline syntax and structure checks passed.`).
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

### 3.2 Verify End-to-End Dry-Run Assessment & Sample Alert Deterministically

Run the deterministic dry-run and sample-alert verification suites (no external network contacts):

```bash
uv run pytest tests/integration/test_end_to_end.py tests/test_readme_sample.py tests/alerter/test_formatter.py -v
```

**Expected outcome**:
- Qualifying niche-market size-anomaly fixture trade at threshold `0.40` persists a `004.1` risk assessment with `delivery_disposition="dry_run"`, performs zero Discord/Telegram sends, and writes zero Redis deduplication keys.
- Formatted alert output across plain text, Discord embed, and Telegram MarkdownV2 includes the canonical `FR-060` research-only disclaimer and matches the pinned `README.md` sample alert block verbatim ([contracts/alert-formatting.md §1–§2](contracts/alert-formatting.md#1-canonical-research-only-disclaimer-fr-060)).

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
- Both `--help` invocations emit the exact literal help block in [contracts/cli.md §3.1](contracts/cli.md#31-literal---help---h-output-stdout-exit-0) to `stdout` and exit `0`, even with no `.env` or `DATABASE_URL` set.
- Both `--version` invocations emit `polymarket-insider-tracker 0.1.0` to `stdout` and exit `0`.
- Unknown flags (`--unknown`, `--verbosity`, `--pdb`), invalid values (`--log-level INVALID`, `--health-port 99999`), or unexpected positional arguments (`extra`) write to `stderr` with nothing on `stdout` and exit `2`.

### 4.2 Automated Drift & Property Tests (Ordinary Pytest — Zero Homemade Scripts)

```bash
uv run pytest tests/test_main.py tests/test_main_edges.py tests/test_cli_contract_drift.py tests/test_cli_properties.py tests/detector/test_capability_consistency.py -v
```

**Expected outcome**:
- Byte-for-byte parity between `--help`, `README.md`, and `contracts/cli.md`.
- 100% of `config.py` `BaseSettings` aliases documented in `README.md` and `.env.example`.
- All five default local ports pairwise distinct (`5432`, `6379`, `8080`, `8081`, `5540`).
- Hypothesis properties hold across flag/env precedence, invalid flag values, unknown flags, and unexpected positional arguments.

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
