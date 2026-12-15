# Product Requirements Document: `polymarket-insider-tracker`

> **Monitor public Polymarket trades for size anomalies, niche-market context, and wallet observations.** *(Owner-approved headline, 2026-12-13; `specs/005-readme-promised-cli/spec.md:42`, `PIT-FR-001` [open in `README.md:3`].)*

- **Product**: `polymarket-insider-tracker` — public, MIT-licensed (`LICENSE:1-21`, `PIT-NFR-002`), read-only Python CLI research and monitoring tool (`PIT-NFR-001`, `.specify/memory/constitution.md:22-28`).
- **Requirements authority**: [`docs/requirements/REGISTER.md`](../requirements/REGISTER.md) (204 atomic rows: 158 `delivered`, 38 `open`, 5 `deferred`, 1 `dropped`, 2 `superseded`; `docs/requirements/REGISTER.md:30-36`).
- **Baseline commit**: `6c57d35` (`origin/main`). Statements about current behavior cite canonical register IDs (`PIT-FR-…`/`PIT-NFR-…`) or verified `path:line` references at this commit. Items marked `open`, `deferred`, `dropped`, or `superseded` in the register are labeled accordingly.

---

## 1. Purpose and Problem

Public prediction markets generate thousands of trades per minute alongside on-chain wallet activity, making manual inspection of unusually large trades in thin markets and low-activity wallet patterns impractical. Researchers and operators who want to study public Polymarket trading patterns need a reproducible, self-hosted tool that:

- Polls the documented anonymous public Polymarket Data API v2 trades endpoint on a bounded cadence without credentials, tracks a durable complete-through boundary in Redis, and makes unprovable gaps visible rather than silent (`PIT-FR-004`, `PIT-FR-011`, `PIT-FR-079`, `PIT-FR-080`, `PIT-FR-081`, `PIT-NFR-009`).
- Evaluates transparent, deterministic heuristic rules against bounded live data—size anomalies relative to recent 24-hour Gamma USD volume, niche-market context, and low-activity proxy-wallet observations—while refusing to fabricate missing or stale measurements as zero (`PIT-FR-018`, `PIT-FR-019`, `PIT-FR-020`, `PIT-FR-021`, `PIT-FR-022`, `PIT-FR-023`, `PIT-FR-024`, `PIT-FR-091`, `PIT-FR-094`, `PIT-FR-097`).
- Persists reproducible `004.1` research assessments in PostgreSQL when `DETECTOR_PERSIST_ASSESSMENTS=true` (default, `src/polymarket_insider_tracker/config.py:406-410`) for every signal-bearing trade (below-threshold and above-threshold, writing a pending `unrecorded` row before alert dispatch and updating it with the delivery outcome) and for detector-failure skip rows (`delivery_disposition="detector_failure"`), so every persisted score, threshold, input state, and delivery outcome can be audited or replayed; trades with neither a signal nor a detector failure are neither scored nor persisted, and `DETECTOR_PERSIST_ASSESSMENTS=false` skips all `risk_assessments` writes (`src/polymarket_insider_tracker/pipeline.py:557-561,583-606,723-769`, `PIT-FR-032`, `PIT-FR-110`, `PIT-FR-112`, `PIT-FR-125`, `PIT-FR-156`, `PIT-FR-157`).
- Optionally sends channel-scoped, deduplicated alerts to Discord or Telegram with safe dry-run isolation (`PIT-FR-034`, `PIT-FR-037`, `PIT-FR-114`, `PIT-FR-116`, `PIT-FR-121`).

This tool makes **no** lead-time, price-prediction, insider-detection, or profit claims (`PIT-FR-001` [open], `PIT-FR-065` [open], `specs/005-readme-promised-cli/spec.md:210-222`). Every signal is heuristic evidence for human investigation, never proof of wrongdoing or financial advice (`PIT-FR-002`, `.specify/memory/constitution.md:22-28`).

---

## 2. Target Users *(Proposed — Pending Owner Confirmation)*

> **Status: Proposed.** The repository owner has not described target users in his own words. The profiles below are proposed from existing repository documentation (`README.md:9,29-88,101-115,183-193,333-340`, `.specify/memory/constitution.md:22-28,64-71`, `specs/005-readme-promised-cli/spec.md:48-176`) and public support activity (such as open issue `#93`) and await owner confirmation.

### Who it is for *(proposed)*

- **Market-transparency researchers and analysts** who self-host a local PostgreSQL/Redis stack and query persisted `004.1` `risk_assessments` records to inspect size anomalies, niche-market context, low-activity proxy-wallet observations, and best-effort ERC20 USDC funding traces (`specs/005-readme-promised-cli/spec.md:114-126`, `PIT-FR-032`, `PIT-FR-157`).
- **Technical CLI operators** comfortable with Git, `uv`, Docker Compose, environment variables, HTTP health probes, Prometheus metrics, and optional Discord/Telegram webhooks who run the tracker unattended (`specs/005-readme-promised-cli/spec.md:84-95`, `README.md:35-115`).
- **Newcomers and contributors** evaluating or extending the repository from a clean checkout using deterministic offline tests and dry-run mode (`specs/005-readme-promised-cli/spec.md:48-80,148-161`).

### Who it is not for *(proposed)*

- **Traders or copy-trading users** seeking automated order execution, trade signals, or financial advice (`PIT-NFR-001`, `.specify/memory/constitution.md:22-28`, `README.md:333-340`).
- **Users expecting a hosted service, web dashboard, or pre-built binary/container** (no web UI or BFF layer, `.specify/memory/constitution.md:67`; checkout-only distribution for v1, Section 7).
- **Legal or compliance teams seeking proof of illegal insider trading or statistically calibrated predictions** (`PIT-FR-002`; backtesting and calibration are `deferred`, `PIT-FR-028`, `PIT-FR-155`).

---

## 3. Scope and Exclusions

### In scope *(owner-decided / constitutional)*

- A read-only Python CLI monitoring pipeline combining public Polymarket Data API v2 trade polling, public CLOB metadata sync, Gamma 24-hour volume refresh, Polygon RPC proxy-wallet profiling and best-effort ERC20 USDC funding enrichment, Redis state, PostgreSQL persistence, HTTP health/metrics endpoints, and optional Discord/Telegram alert delivery (`.specify/memory/constitution.md:64-66`, `PIT-FR-059`).
- Public MIT-licensed source distribution (`LICENSE:1-21`, `PIT-NFR-002`).

### Explicit exclusions

- **No trading or money movement**: The tool never places, simulates as real, recommends, or automates trades (`PIT-NFR-001`, `.specify/memory/constitution.md:22-28,67`).
- **No web interface or BFF**: Web UIs, BFF layers, and monetization are out of scope without a separately approved specification (`.specify/memory/constitution.md:67`).
- **No Polymarket credentials**: Public trades and CLOB REST endpoints are accessed anonymously; no Polymarket credential is required or sent (`PIT-NFR-009`, `PIT-NFR-045`, `PIT-NFR-046`). `POLYMARKET_API_KEY` is deprecated and ignored (`PIT-FR-051`; removal `deferred` in `PIT-FR-052`).
- **Removed/superseded mechanisms**: WebSocket trade ingestion is deprecated and unused (`POLYMARKET_WS_URL` warned/ignored `PIT-FR-049`, `PIT-FR-139`; legacy handler `superseded` in `PIT-FR-050`). Standalone sniper clustering was removed (`superseded` in `PIT-FR-027`). Compile-time `assessment_only` suppression was `dropped` (`PIT-FR-031`, owner decision `D2 = R0` at `specs/004-truthful-detection-contract/spec.md:349`).
- **Non-operational / deferred analytics**: Order-book depth impact is non-operational (`PIT-FR-022`), live wallet age has no operational source (`PIT-FR-097`), and executable backtesting and statistical calibration are `deferred` (`PIT-FR-028`, `PIT-FR-155`, `.specify/memory/constitution.md:69-71`).

### Research-only and not-financial-advice position

Per Constitution Principle I (`.specify/memory/constitution.md:22-28`) and the five-point public disclaimer in `README.md:193,333-340` (`PIT-FR-002`): this software is for educational and research purposes only; heuristic signals are evidence for investigation and never proof of illegal activity; trading prediction markets involves significant financial risk and this tool is not financial advice; insider trading is illegal in regulated markets; users are responsible for legal compliance. Embedding this disclaimer directly inside formatted alert payloads is currently `open` (`PIT-FR-038`).

---

## 4. Capabilities

Capability tiers distinguish operational scoring, non-scoring observation, enrichment-only, gated, and deferred behavior (`PIT-FR-003`, `README.md:183-193,228-236`; developer/contributor doc alignment is `open` in `PIT-FR-152`).

| Capability | Status Today | What It Does & Current Limits | Register Rows |
|---|---|---|---|
| **Public Trade Ingestion** | Shipped with stated limit | Polls official Data API v2 (`20 × 1,000`-row cursor walk, default 5 s cadence, `all` or `taker-only` coverage), validates rows, assigns composite SHA-256 identity, stores atomic Redis boundaries, exposes `possible-data-loss` and durable loss events, and delivers at-most-once on callback failure (owner decision D1). **Limits**: custom non-`/v2/trades` proxy URLs still route to legacy v1 (`PIT-FR-006`, `PIT-FR-067` `open`); README/config/contributor docs still have stale v1 and `"exactly once"` text (`PIT-FR-008`, `PIT-FR-069`, `PIT-FR-070`, `PIT-FR-075`, `PIT-FR-084`, `PIT-FR-153`, `PIT-FR-154` `open`). | Delivered: `PIT-FR-004`, `PIT-FR-005`, `PIT-FR-007`, `PIT-FR-009`, `PIT-FR-010`, `PIT-FR-011`, `PIT-FR-012`, `PIT-FR-013`, `PIT-FR-014`, `PIT-FR-015`, `PIT-FR-066`, `PIT-FR-068`, `PIT-FR-071`, `PIT-FR-072`, `PIT-FR-073`, `PIT-FR-074`, `PIT-FR-076`, `PIT-FR-077`, `PIT-FR-078`, `PIT-FR-079`, `PIT-FR-080`, `PIT-FR-081`, `PIT-FR-082`, `PIT-FR-083`, `PIT-NFR-003`, `PIT-NFR-005`, `PIT-NFR-006`, `PIT-NFR-009`, `PIT-NFR-027`, `PIT-NFR-046`, `PIT-NFR-047`; Open: `PIT-FR-006`, `PIT-FR-008`, `PIT-FR-067`, `PIT-FR-069`, `PIT-FR-070`, `PIT-FR-075`, `PIT-FR-084`, `PIT-FR-153`, `PIT-FR-154` |
| **Size Anomalies** | Shipped with stated limit | Flags trade notional strictly `>` `DETECTOR_SIZE_VOLUME_THRESHOLD` (default `0.02`) of usable 24 h Gamma USD volume within `0–600 s` recency (`GammaVolumeRefresh` 180 s cadence, 1200 s TTL), using exact rational ratio rounding (`0.0001`) and fail-closed 8-state volume classification. **Limits**: order-book depth impact is non-operational (`PIT-FR-022`); live Gamma qualification receipt `T018` is `open` (`PIT-FR-092`); README/env range text is stale (`PIT-FR-136` `open`). | Delivered: `PIT-FR-018`, `PIT-FR-019`, `PIT-FR-020`, `PIT-FR-021`, `PIT-FR-022`, `PIT-FR-090`, `PIT-FR-091`, `PIT-FR-093`, `PIT-FR-094`; Open: `PIT-FR-092`, `PIT-FR-136` |
| **Niche Market Context** | Shipped | Modifies the size group (never a standalone third detector group): `1.5x` multiplier on size confidence (or `0.20` base on trades `>= $500`) when usable 24 h volume `< $50,000`, or from real metadata categories (`science`, `tech`, `finance`, `other`) only when volume is `unavailable`/`missing`. | Delivered: `PIT-FR-018`, `PIT-FR-023`, `PIT-FR-095`, `PIT-FR-096` |
| **Low-Activity Proxy-Wallet Observations** | Shipped with stated limit | Profiles trade `proxyWallet` Polygon nonce `< DETECTOR_FRESH_TRANSACTION_BOUNDARY` (default `5`) on trades `>= $1,000`, recording `age_state="unknown"`, `confidence=null`, score contribution `0`, and `retrieval_failed` on RPC error (with optional fallback RPC failover). **Limits**: no live wallet-age source (`PIT-FR-097`); non-scoring pre-T027 (`PIT-FR-089`); public Polygon RPC has low rate limits (`PIT-FR-135`). | Delivered: `PIT-FR-024`, `PIT-FR-089`, `PIT-FR-097`, `PIT-FR-098`, `PIT-FR-099`, `PIT-FR-134`, `PIT-FR-135` |
| **Two-Group Wallet Scoring & `1.2x` Bonus** | Gated (on T027) | Scoring unknown-age low-activity wallets at `0.50` confidence and activating the two-group `1.2x` multi-signal bonus remain non-configurable and disabled (`deferred`) until owner adjudication of wallet qualification gate T027 Part B (run 1 failed Q1 recall at `specs/004-truthful-detection-contract/evidence/t027-partb-run1.md:3-5,60-61`; amendment PR `#237` awaits owner decision) and Follow-up O6. | Delivered gate: `PIT-FR-089`; Deferred: `PIT-FR-025`, `PIT-FR-101` |
| **Funding-Chain Enrichment** | Shipped with stated limit | Best-effort Polygon ERC20 USDC (`USDC_BRIDGED`, `USDC_NATIVE`) transfer tracing persisted as research context for candidate wallets; isolated from risk score, signal count, and alert wording. **Limit**: ERC20 USDC only, not native MATIC (`README.md:190` wording `open` in `PIT-FR-103`; docstring drift in `PIT-FR-152`). | Delivered: `PIT-FR-026`, `PIT-FR-102`, `PIT-NFR-028`; Open: `PIT-FR-103`, `PIT-FR-152` |
| **Risk Scoring & `004.1` Research Assessments** | Shipped | Pure-compute `RiskScorer` with immutable default weights (`fresh_wallet: 0.40`, `size_anomaly: 0.35`, `niche_market: 0.25`), `0.001` `Decimal` quantization, inclusive `>=` threshold check, and PostgreSQL `risk_assessments` rows carrying `scoring_algorithm_version="004.1"` and full evidence envelopes for signal-bearing assessments (below- and above-threshold) plus detector-failure skip rows when `DETECTOR_PERSIST_ASSESSMENTS=true` (default; trades with neither a signal nor a detector failure are not scored or persisted; `src/polymarket_insider_tracker/pipeline.py:557-561,583-606,723-769`, `src/polymarket_insider_tracker/config.py:406-410`). | Delivered: `PIT-FR-029`, `PIT-FR-030`, `PIT-FR-032`, `PIT-FR-033`, `PIT-FR-035`, `PIT-FR-104`, `PIT-FR-105`, `PIT-FR-106`, `PIT-FR-108`, `PIT-FR-110`, `PIT-FR-111`, `PIT-FR-112`, `PIT-FR-113`, `PIT-FR-125`, `PIT-FR-156`, `PIT-FR-157` |
| **Multi-Channel Alerting & Dry-Run Safety** | Shipped with stated limit | Rate-paced Discord embed and Telegram `MarkdownV2` delivery with retries, `no_channels` handling, channel-scoped Redis dedup, atomic CAS claims, 45 s send deadline / 60 s ambiguity suppression, unknown-age omission, and `--dry-run` safety (zero external sends, zero Redis dedup writes). **Limits**: formatted alerts omit the research-only disclaimer (`PIT-FR-038` `open`) and effective threshold (`PIT-FR-039` `open`); README omits ambiguous-duplicate, conditional dry-run persistence, and outbound-payload privacy disclosures (`PIT-FR-120`, `PIT-FR-123`, `PIT-NFR-012` `open`). | Delivered: `PIT-FR-034`, `PIT-FR-036`, `PIT-FR-037`, `PIT-FR-100`, `PIT-FR-114`, `PIT-FR-115`, `PIT-FR-116`, `PIT-FR-117`, `PIT-FR-118`, `PIT-FR-119`, `PIT-FR-121`, `PIT-FR-122`, `PIT-FR-124`, `PIT-NFR-007`, `PIT-NFR-026`, `PIT-NFR-030`; Open: `PIT-FR-038`, `PIT-FR-039`, `PIT-FR-120`, `PIT-FR-123`, `PIT-NFR-012` |
| **Health, Metrics & Graceful Shutdown** | Shipped with stated limit | HTTP `/live`, `/ready`, `/health` (with `alert_path` and redacted `last_error`), `/metrics` (core + 8 `polymarket_ingest_*` Prometheus metrics), terminal-error DB persistence and exit `1` within 5 s, and bounded `SIGINT`/`SIGTERM` cleanup. **Limits**: unauthenticated `0.0.0.0` health bind is neither configurable nor documented (`PIT-NFR-011` `open`); default port `8080` collides with optional Adminer (`PIT-NFR-017` `open`); README `/ready`, `/metrics`, and terminal-exit doc gaps (`PIT-FR-143`, `PIT-FR-144`, `PIT-FR-146` `open`). | Delivered: `PIT-FR-053`, `PIT-FR-054`, `PIT-FR-055`, `PIT-FR-056`, `PIT-FR-057`, `PIT-FR-058`, `PIT-FR-059`, `PIT-FR-060`, `PIT-FR-083`, `PIT-FR-107`, `PIT-FR-140`, `PIT-FR-141`, `PIT-FR-142`, `PIT-FR-145`, `PIT-NFR-004`, `PIT-NFR-008`, `PIT-NFR-013`, `PIT-NFR-029`; Open: `PIT-FR-143`, `PIT-FR-144`, `PIT-FR-146`, `PIT-NFR-011`, `PIT-NFR-017` |
| **Smoke & Local Verification Tooling** | Shipped with stated limit | `--live`-gated aggregate-only `scripts/trades_smoke.py` (zero wallet IDs, zero alerts), loopback-only `scripts/runtime_services.py` with disposable migration cycle, and `scripts/verify.py` profiles. **Limits**: current `< 5 min` quick-start timing receipt is `open` (`PIT-NFR-016`); README static-gate scope is stale (`PIT-FR-151` `open`). | Delivered: `PIT-FR-016`, `PIT-FR-017`, `PIT-FR-062`, `PIT-FR-063`, `PIT-FR-064`, `PIT-FR-085`, `PIT-FR-086`, `PIT-FR-087`, `PIT-FR-088`, `PIT-FR-147`, `PIT-FR-148`, `PIT-FR-149`, `PIT-FR-150`; Open: `PIT-FR-151`, `PIT-NFR-016` |
| **Backtesting & Statistical Calibration** | Deferred | Persisted `risk_assessments` records are future-compatible (`PIT-FR-156`), but executable backtesting (`--backtest`) and statistical calibration (`--calibrate`) are `deferred` to separate approved specifications (`.specify/memory/constitution.md:69-71`, `README.md:191`). | Delivered storage: `PIT-FR-156`; Deferred: `PIT-FR-028`, `PIT-FR-155` |

### Default `0.80` Threshold vs `0.450` Pre-T027 Ceiling *(Owner-Decided)*

In the current pre-T027 posture, only the size signal group scores (`PIT-FR-089`), so the highest attainable risk score is **`0.450`** (`0.75 * (0.35 + 0.25)`, `PIT-FR-029`, `README.md:193`). By owner decision recorded in slice 004 (`D2 = R0`, 2026-10-20, `specs/004-truthful-detection-contract/spec.md:349`) and reaffirmed on 2026-12-13 (`specs/005-readme-promised-cli/spec.md:41`), `DETECTOR_ALERT_THRESHOLD` remains **`0.80`** (`PIT-FR-030`, `PIT-FR-105`).

**What this means for a newcomer**: Under default settings (`DETECTOR_PERSIST_ASSESSMENTS=true`, `src/polymarket_insider_tracker/config.py:406-410`), trades are ingested and evaluated, signal-bearing trades are scored and persisted as `004.1` `below_threshold` research assessments, and trades with no signal but a detector failure get a `detector_failure` skip row—while trades with neither a signal nor a detector failure are neither scored nor persisted, and setting `DETECTOR_PERSIST_ASSESSMENTS=false` disables all `risk_assessments` writes (`src/polymarket_insider_tracker/pipeline.py:557-561,583-606,723-769`, `PIT-FR-032`, `PIT-FR-110`, `PIT-FR-112`, `PIT-FR-156`, `PIT-FR-157`)—**and no alert can trigger**. The tracker discloses `default alert path unreachable` on the startup log, startup console / `--config-check` (`Alert Path:`), and `GET /health` (`alert_path`, `PIT-FR-107`). To see formatted alerts or test alert delivery safely in dry-run mode (which also persists `dry_run` assessments only when `DETECTOR_PERSIST_ASSESSMENTS=true`, `src/polymarket_insider_tracker/pipeline.py:711-721,750-761`, `PIT-FR-122`, `PIT-FR-123` [`open`]), a newcomer must explicitly set a threshold at or below `0.450` (for example, `DETECTOR_ALERT_THRESHOLD=0.40`, `PIT-FR-125`). Adding that `0.40` `--dry-run` newcomer walkthrough to `README.md` is currently `open` (`PIT-FR-109`).

---

## 5. The Command-Line Product

As specified in `specs/005-readme-promised-cli/spec.md` on `main`:

- **Command shape**: One flat installed console command, `polymarket-insider-tracker`, invoking the exact same entry point as `python -m polymarket_insider_tracker`, with **no sub-commands** (`specs/005-readme-promised-cli/spec.md:43,1069-1096`; `[project.scripts]` entry is `open` in `PIT-FR-040`, `pyproject.toml:1-20`).
- **CLI library**: Migrating from `argparse` to `absl-py` per owner decision 2026-12-13 (`specs/005-readme-promised-cli/spec.md:43,1072-1075`; `open` in `PIT-FR-126` — today `src/polymarket_insider_tracker/__main__.py:12,53-104` still uses `argparse`).
- **Five flags (plus `--help`)**: Exact hyphenated spellings (`PIT-FR-127` delivered on `python -m`; override wiring and offline config check delivered in `PIT-FR-044`, `PIT-FR-045`, `PIT-FR-131`):
  - `--version` — print version and exit `0` before configuration validation.
  - `--config-check` — validate offline configuration syntax, print the redacted summary and `Alert Path:` disclosure, and exit without starting the pipeline or contacting external services.
  - `--log-level <level>` — override `LOG_LEVEL` (`DEBUG`, `INFO`, `WARNING`, `ERROR`, `CRITICAL`).
  - `--dry-run` — override `DRY_RUN`; run the pipeline with zero external alert sends and zero Redis dedup writes (`PIT-FR-037`, `PIT-FR-121`).
  - `--health-port <port>` — override `HEALTH_PORT` (`1–65535`).
  - Help/README parity for defaults, env fallbacks, and precedence rules is `open` (`PIT-FR-042`, `PIT-FR-130`, `PIT-NFR-023`).
- **Exit codes**: `0` success, `1` runtime/pipeline error, `2` configuration/usage error, `130` keyboard interrupt (`PIT-FR-041` delivered in `src/polymarket_insider_tracker/__main__.py:47-50`; README/contract documentation `open` in `PIT-FR-129`).
- **Repository-script boundary**: `scripts/runtime_services.py`, `scripts/trades_smoke.py`, and `scripts/verify.py` stay separate repository scripts, not CLI sub-commands (`PIT-FR-128`, `specs/005-readme-promised-cli/spec.md:1077-1079`).
- **Compatibility & pending design PR**: Pre-existing invocations, flags, and environment variables remain protected under Constitution Principle V (`PIT-FR-043` `open`). The owner's 2026-12-14 compatibility decisions for the `absl-py` migration are captured in open draft design pull request **#262** and are **not yet merged on `main`**; those design details are not restated here.

---

## 6. Operating Requirements and Non-Functional Commitments

- **Python & platforms**: CPython `3.11`, `3.12`, and `3.13` (`requires-python = ">=3.11,<3.14"`, rejecting `3.10` and `3.14+`, `PIT-NFR-014`, `pyproject.toml:6`); Ubuntu 24.04 `x86_64` blocking CI (`PIT-NFR-031`); Apple Silicon macOS (`arm64`) local release evidence (`PIT-NFR-032`).
- **Reproducible install**: `uv >=0.11,<0.12` (CI pinned to `0.11.26`), checked-in `uv.lock`, and `uv sync --locked --all-extras` (`PIT-NFR-015`, `PIT-NFR-033`). Current `< 5 min` clean-checkout foundation timing receipt is `open` (`PIT-NFR-016`).
- **PostgreSQL & migrations**: PostgreSQL 15 (`docker-compose.yml:2-19`, `PIT-FR-061`), one canonical `postgresql+psycopg://` `DATABASE_URL` shared by app and Alembic (`PIT-FR-046`), temporary normalization with warning for `postgresql://` and `postgresql+asyncpg://` (`PIT-FR-132`), rejection of asyncpg-only query options (`PIT-FR-133`), `alembic upgrade head` (`PIT-FR-147`), and loopback-only disposable migration verification (`PIT-FR-062`, `PIT-FR-148`, `PIT-FR-149`).
- **Redis**: Redis 7 (`docker-compose.yml:21-35`, `PIT-FR-061`), validated `REDIS_URL` (`PIT-FR-047`), storing ingestion checkpoints/identities/loss events (`PIT-FR-011`, `PIT-FR-078`), Gamma volume cache (`PIT-FR-020`), and channel-scoped dedup/CAS claims (`PIT-FR-116`, `PIT-FR-036`, `PIT-NFR-007`), with `fakeredis` parity proved against real loopback Redis (`PIT-NFR-020`, `PIT-NFR-035`).
- **Health & metrics endpoints**: HTTP `/live`, `/ready` (`200` when dependencies and fresh acquisition can progress, `503` on down DB/Redis, terminal ingestion failure, or stale/unconnected source), `/health`, and `/metrics` with single-snapshot `/health`–gauge parity (`PIT-FR-053`, `PIT-FR-054`, `PIT-FR-055`, `PIT-FR-056`, `PIT-FR-057`, `PIT-FR-083`, `PIT-FR-140`, `PIT-FR-141`, `PIT-FR-142`, `PIT-NFR-004`, `PIT-NFR-013`). Unauthenticated `0.0.0.0` bind and port `8080` Adminer collision remain `open` (`PIT-NFR-011`, `PIT-NFR-017`).
- **Redaction, auth & isolation**: Centralized fail-closed credential redaction across logs, `/health`, `--config-check`, validation errors, and channel diagnostics (`PIT-NFR-010`, `PIT-NFR-030`); anonymous public requests with userinfo rejected and redirects disabled (`PIT-NFR-009`, `PIT-NFR-045`, `PIT-NFR-046`, `PIT-NFR-047`); zero external network contact or ambient `.env` leakage in foundation checks and deterministic tests (`PIT-FR-087`, `PIT-NFR-018`, `PIT-NFR-034`).
- **Rate bounds & fault isolation**: Rolling 30-attempt-starts/10 s trades budget (`PIT-NFR-003`), 10 req/s CLOB limiter (`PIT-NFR-025`), Discord 30/min and Telegram 20/min pacing (`PIT-NFR-026`), jittered retry on transient errors vs immediate halt on terminal errors (`PIT-NFR-006`, `PIT-NFR-027`, `PIT-FR-058`, `PIT-FR-145`), and non-blocking isolation of persistence and per-trade failures (`PIT-NFR-008`, `PIT-NFR-028`, `PIT-NFR-029`).
- **Quality gates**: Aggregate `scripts/verify.py` (`PIT-FR-064`, `PIT-FR-150`), AST prohibition of `unittest.mock` (`PIT-NFR-019`), blocking Black/Ruff/mypy/Pyright/Vulture/Complexipy/cyclomatic gates (`PIT-NFR-021`, `PIT-NFR-036`, `PIT-NFR-037`, `PIT-NFR-038`, `PIT-NFR-039`, `PIT-NFR-040`, `PIT-NFR-041`), and deterministic test suites (`PIT-NFR-022`, `PIT-NFR-042`, `PIT-NFR-043`, `PIT-NFR-044`).

---

## 7. Distribution *(Owner-Decided D3, 2026-12-14)*

For v1, distribution is **checkout-only**:

```bash
git clone https://github.com/pselamy/polymarket-insider-tracker.git
cd polymarket-insider-tracker
uv sync --locked --all-extras
cp .env.example .env
docker compose up -d --wait postgres redis
```

(`README.md:37-65`, `docker-compose.yml:1-35`, `PIT-FR-061`, `PIT-FR-063`, `PIT-FR-138`, `PIT-NFR-015`.)

- **No PyPI wheel release or container image release is promised for v1.**
- Editable `pip` installation is an unsupported convenience (`README.md:44-45`).

---

## 8. Known Gaps

### Known delivery guarantee *(Owner-Decided D1, 2026-12-14)*

Trade delivery from `TradePoller` to the detection callback is **at-most-once** when a trade callback raises an exception (`PIT-FR-074`, `delivered`): the error is logged and counted, the observation identity is recorded, and the boundary advances without retrying that trade. Updating the stale `"exactly once"` wording at `README.md:153` is tracked below (`PIT-FR-075`).

### Open register rows (38 total, grouped by topic)

**Ingestion (9)**
- `PIT-FR-006`: Route every accepted custom HTTP(S) `POLYMARKET_TRADES_URL` on any path through the Data API v2 client in acquisition and `scripts/trades_smoke.py`.
- `PIT-FR-067`: Fail closed with terminal `incompatible-schema` without advancing the Redis boundary if any custom `POLYMARKET_TRADES_URL` returns a v1 JSON array.
- `PIT-FR-008`: Update `README.md:148-167,309` trade-acquisition mechanics and troubleshooting from retired v1 descriptions to live Data API v2 cursor-walk mechanics.
- `PIT-FR-069`: Update `README.md:149-150` rate-budget figures from retired v1 `200 req/10 s` (`1%`/`5%`) to live v2 (`30` attempts/10 s vs `300/10 s`; `0.67%`/`3.33%`).
- `PIT-FR-153`: Update `README.md:164-166` reachable-depth text to state the live v2 `20 × 1,000`-row bounded walk (rate-dependent span) and remove the 5–7 minute estimate.
- `PIT-FR-070`: Update `POLYMARKET_TRADES_POLL_INTERVAL_SECONDS` descriptions in `config.py:300` and `.env.example:32` from v1 `200 req/10 s` figures to live v2 `300 req/10 s`.
- `PIT-FR-154`: Align contributor docs (`AGENTS.md:15-18`, `CHANGELOG.md:36-55`) with live Data API v2 acquisition mechanics and rate figures.
- `PIT-FR-075`: Update `README.md:153` from `"exactly once"` to document at-most-once delivery on callback failure (owner decision D1).
- `PIT-FR-084`: Clarify in `README.md:169-171` that enumerated ingestion status fields are Python `IngestionStatus` attributes, not top-level `/health` keys (`OPEN-01`, owner decision D11).

**Alerts (2)**
- `PIT-FR-038`: Include the research-only, non-accusatory, non-financial-advice disclaimer inside every formatted alert (plain text, Discord embed, Telegram MarkdownV2).
- `PIT-FR-039`: Display the exact effective alert threshold on every formatted alert surface (`T019a`, `G-024`).

**Configuration (2)**
- `PIT-FR-137`: Remove or explicitly document unread `POSTGRES_HOST` and `REDIS_HOST` entries in `.env.example:2,12`.
- `PIT-NFR-017`: Eliminate the default local port `8080` collision between `HEALTH_PORT` and optional Docker Compose `ADMINER_PORT`.

**Command Line (5)**
- `PIT-FR-040`: Expose the installed `[project.scripts]` console command `polymarket-insider-tracker` in `pyproject.toml` invoking the flat entry point.
- `PIT-FR-126`: Migrate the CLI flag parser in `__main__.py` from `argparse` to `absl-py` (isolated `FlagValues`) while preserving flat hyphenated flags.
- `PIT-FR-042`: State every CLI option's default, environment-variable fallback, and CLI-over-environment precedence rule in `--help`.
- `PIT-FR-043`: Preserve backward compatibility for pre-existing CLI invocations, flags, and env vars across the Feature 005 CLI migration per Constitution Principle V.
- `PIT-NFR-023`: Enforce an automated drift gate verifying `--help`, `README.md`, and the CLI contract agree on options, defaults, env fallbacks, precedence, and exit codes.

**Operations (2)**
- `PIT-NFR-011`: Make the unauthenticated health HTTP bind interface configurable (with a safe default) or explicitly document its `0.0.0.0` exposure in `README.md`.
- `PIT-NFR-016`: Record a current `< 5 minute` end-to-end timing receipt for the clean-checkout `README.md:29-88` foundation quick-start path.

**Quality (1)**
- `PIT-NFR-024`: Declare the MIT license in `pyproject.toml` `[project]` package metadata.

**Records (17)**
- `PIT-FR-001`: Update `README.md:3` to the approved headline `"Monitor public Polymarket trades for size anomalies, niche-market context, and wallet observations."`.
- `PIT-FR-065`: Align `pyproject.toml:4` and CLI `--help` short descriptions with verified capabilities (no lead-time or insider-detection claims).
- `PIT-FR-152`: Align capability-tier descriptions across developer/contributor docs (`detector/fresh_wallet.py`, `detector/scorer.py`, `profiler/funding.py`, `__init__.py`, `AGENTS.md`).
- `PIT-FR-103`: Correct `README.md:190` from `"USDC/MATIC transfer tracing"` to ERC20 USDC transfer tracing only.
- `PIT-FR-092`: Record a bounded live Gamma field/schema qualification receipt (`T018`) once external read-only probing is authorized.
- `PIT-FR-123`: Document in `README.md:112` that `--dry-run` assessment persistence depends on `DETECTOR_PERSIST_ASSESSMENTS=true`.
- `PIT-FR-109`: Add a newcomer walkthrough in `README.md` showing the default `0.80` disclosure and an explicit `DETECTOR_ALERT_THRESHOLD=0.40 --dry-run` run.
- `PIT-FR-120`: Document in `README.md:114` that a duplicate alert remains possible after an ambiguous delivery timeout.
- `PIT-FR-129`: Document every CLI exit code (`0`, `1`, `2`, `130`) and its meaning in `README.md` and the CLI contract.
- `PIT-FR-130`: Document every CLI option's default, env fallback, and precedence rule in `README.md` matching `--help` and the CLI contract.
- `PIT-FR-048`: Document `DETECTOR_DEDUP_WINDOW_SECONDS` (default `3600` s) in `README.md` and `.env.example`.
- `PIT-FR-136`: Correct `DETECTOR_SIZE_VOLUME_THRESHOLD` range in `README.md:137` and `.env.example:51` from `(0.0, 1.0]` to any finite float `> 0.0`.
- `PIT-FR-143`: Document the `"components"` field in the `GET /ready` `200` body description at `README.md:106` (`OPEN-03`, owner decision D11).
- `PIT-FR-144`: List `polymarket_event_latency_seconds` and exported `polymarket_ingest_*` metric names accurately in `README.md:108`.
- `PIT-FR-146`: Document nonzero terminal exit (`1`) on terminal ingestion worker failure in `README.md:301-312`.
- `PIT-FR-151`: Update `README.md:249-277` static-gate docs to include `quality` in the 6-path Vulture/Complexipy scope and Ruff `C901`/`E902` cyclomatic checking.
- `PIT-NFR-012`: Disclose in `README.md` every data field sent outbound to Discord and Telegram when alerts are enabled.

---

## 9. Roadmap

Ordered from the register's `open` and `deferred` rows and recorded owner decisions; **items or sequencing without an explicit owner decision are marked *(proposed)***:

1. **Product records & Spec Kit alignment** *(owner-decided sequence)*: Requirement register landed ([`docs/requirements/REGISTER.md`](../requirements/REGISTER.md)); decision register landed ([`docs/decisions/README.md`](../decisions/README.md), PR `#252` commit `7bb23bb`, extended in PR `#265` commit `bdae9ef`); this PRD landed (PR `#264`, commit `e317f18`); Spec Kit configuration audit and constitution v2.1.0 alignment (owner decisions D6, D7).
2. **Feature 005 CLI design & installed flat command** *(owner-decided scope; internal sequencing proposed)*: Finalize and merge open design PR `#262`, then deliver `polymarket-insider-tracker` console script, `absl-py` migration, MIT `pyproject.toml` metadata, truthful headline/descriptions, complete `--help`/`README.md` reference, and drift gate (`PIT-FR-040`, `PIT-FR-126`, `PIT-FR-042`, `PIT-FR-043`, `PIT-NFR-023`, `PIT-NFR-024`, `PIT-FR-001`, `PIT-FR-065`, `PIT-FR-129`, `PIT-FR-130`).
3. **Truthful ingestion, alert framing, operational safety & docs reconciliation** *(owner-decided D1, D8, D11, custom v2 envelope; sub-slice ordering proposed)*: Enforce v2 envelope across all custom `POLYMARKET_TRADES_URL` paths (`PIT-FR-006`, `PIT-FR-067`), then remove unused `RiskScorer` `redis`/`key_prefix` and legacy `TradesSourceClient` (owner decision D8); embed research-only alert disclaimers (`PIT-FR-038`); close health-bind, port `8080` collision, newcomer walkthrough, `< 5 min` timing receipt, and remaining README/config/contributor doc gaps (`PIT-FR-008`, `PIT-FR-048`, `PIT-FR-069`, `PIT-FR-070`, `PIT-FR-075`, `PIT-FR-084`, `PIT-FR-103`, `PIT-FR-109`, `PIT-FR-120`, `PIT-FR-123`, `PIT-FR-136`, `PIT-FR-137`, `PIT-FR-143`, `PIT-FR-144`, `PIT-FR-146`, `PIT-FR-151`, `PIT-FR-152`, `PIT-FR-153`, `PIT-FR-154`, `PIT-NFR-011`, `PIT-NFR-012`, `PIT-NFR-016`, `PIT-NFR-017`).
4. **Pre-T027 Slice 004 completion** *(proposed sequencing)*: Display effective alert threshold on every alert surface (`PIT-FR-039`, open PR `#244` / `#247`) and record authorized live Gamma qualification `T018` (`PIT-FR-092`).
5. **Test standard retrofit** *(owner standard `#240` and decision D9; per-module ordering proposed)*: Retrofit unenrolled modules to AAA, single assertion per test, property-based tests, and mutation-testing floor.
6. **Later breaking removal** *(deferred)*: Remove deprecated `POLYMARKET_API_KEY` under a separately approved Constitution Principle V specification (`PIT-FR-052`).

### Out of scope for now

- **Backtesting and statistical calibration** — **deferred** to separate approved specifications (`PIT-FR-028`, `PIT-FR-155`, `.specify/memory/constitution.md:69-71`).
- **Two-group wallet scoring (`0.50` confidence + `1.2x` bonus)** — **gated on T027** (`PIT-FR-025`, `PIT-FR-101`, `deferred`); owner adjudication on T027 Part B (PR `#237` / `#248`, decision D2) is **pending**.

---

## 10. Success Measures

Each measure is directly observable by a user or the owner and maps to canonical register rows:

- **Fast, isolated local setup**: A clean checkout completes install, Compose Postgres/Redis startup, loopback service/disposable-migration probes, real-Redis contract, and `--config-check` in `< 5 minutes` with zero external network contact (`PIT-NFR-015`, `PIT-NFR-016` [`open`], `PIT-NFR-018`, `PIT-FR-062`, `PIT-FR-148`, `PIT-NFR-020`, `PIT-FR-045`).
- **Transparent newcomer alert path**: Default `--config-check`, startup logs, and `/health` disclose `0.80` vs `0.450` unreachability, and running with `DETECTOR_ALERT_THRESHOLD=0.40 --dry-run` formats the expected alert with zero external sends and zero Redis dedup writes—and persists a `dry_run` assessment for qualifying signal-bearing trades when `DETECTOR_PERSIST_ASSESSMENTS=true` (default; `src/polymarket_insider_tracker/pipeline.py:711-721,750-761`, `src/polymarket_insider_tracker/config.py:406-410`, `PIT-FR-030`, `PIT-FR-107`, `PIT-FR-109` [`open`], `PIT-FR-037`, `PIT-FR-121`, `PIT-FR-122`, `PIT-FR-123` [`open`], `PIT-FR-125`).
- **Single source of truth for the CLI**: `polymarket-insider-tracker --help`, `README.md`, and the CLI contract match on every flag, default, environment fallback, precedence rule, and exit code (`0`/`1`/`2`/`130`), enforced by an automated drift gate (delivered: `PIT-FR-041`, `PIT-FR-127`, `PIT-FR-128`; `open`: `PIT-FR-040`, `PIT-FR-042`, `PIT-FR-043`, `PIT-FR-126`, `PIT-FR-129`, `PIT-FR-130`, `PIT-NFR-023`).
- **Trustworthy unattended operation**: `/live`, `/ready` (`200` vs `503`), `/health`, and `/metrics` agree on state, unprovable gaps become visible `possible-data-loss` + durable loss events, secrets never appear in diagnostics, and terminal worker errors persist and exit `1` within 5 s (`PIT-FR-011`, `PIT-FR-053`, `PIT-FR-054`, `PIT-FR-055`, `PIT-FR-056`, `PIT-FR-057`, `PIT-FR-058`, `PIT-FR-060`, `PIT-FR-080`, `PIT-FR-081`, `PIT-FR-083`, `PIT-FR-141`, `PIT-FR-142`, `PIT-FR-145`, `PIT-NFR-004`, `PIT-NFR-010`, `PIT-NFR-013`).
- **Auditable research records & truthful alerts**: Every persisted `004.1` assessment reconstructs its quantized score and decision within `0.01`, and every alert includes the research-only disclaimer and exact effective threshold (delivered: `PIT-FR-032`, `PIT-FR-125`, `PIT-FR-157`; `open`: `PIT-FR-038`, `PIT-FR-039`).
- **Green verification baseline**: Blocking `static`, `compatibility` (CPython 3.11–3.13 on Ubuntu 24.04), and `services` verification profiles pass with zero suppressions (`PIT-FR-064`, `PIT-NFR-014`, `PIT-NFR-019`, `PIT-NFR-021`, `PIT-NFR-031`, `PIT-NFR-035`, `PIT-NFR-036`, `PIT-NFR-037`, `PIT-NFR-038`, `PIT-NFR-039`, `PIT-NFR-040`, `PIT-NFR-041`).

---

## 11. Maintenance

- **Requirements**: [`docs/requirements/REGISTER.md`](../requirements/REGISTER.md) is the authoritative register of atomic requirements (`docs/requirements/REGISTER.md:3`). Update this PRD whenever a register row changes lifecycle state (`open` → `delivered`, `deferred` → `open`, etc.) or an owner decision alters scope, distribution, or roadmap.
- **Decisions**: Product and governance decisions live in [`docs/decisions/README.md`](../decisions/README.md).
- **Governance & slices**: Core principles live in [`.specify/memory/constitution.md`](../../.specify/memory/constitution.md), and per-slice specifications live under [`specs/README.md`](../../specs/README.md).
