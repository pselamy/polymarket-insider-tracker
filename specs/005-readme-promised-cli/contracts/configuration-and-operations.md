# Interface Contract: Configuration Completeness, Operational Safety & Automated Drift Verification

**Feature**: `specs/005-readme-promised-cli`
**Date**: 2026-12-14
**Governing Requirements**: `FR-014`, `FR-030`, `FR-046`, `FR-059`, `NFR-004`, `NFR-012`, `NFR-014`, `NFR-015`

---

## 1. Documented-Settings Completeness Rule (`FR-059` & `FR-030`)

Every runtime environment variable declared via `Field(alias=...)` on `Settings` and its nested `BaseSettings` groups in `src/polymarket_insider_tracker/config.py` MUST appear in **both**:
1. The `README.md` Environment Variables table, with its requiredness, default, accepted range, and behavior; and
2. `.env.example` (either as an active default entry or, for deprecated settings `POLYMARKET_WS_URL` and `POLYMARKET_API_KEY`, as an explicit documented comment explaining that it is deprecated and should be left unset).

### Gaps Closed in Feature 005

| Setting | Current State (`4380f24`) | Feature 005 Resolution |
|---|---|---|
| `DETECTOR_DEDUP_WINDOW_SECONDS` | Read at `config.py:400-405` (default `3600`, integer `>= 0`) and wired at `pipeline_components.py:217-218`, but absent from `README.md:118-141` and `.env.example:1-54`. | Add row to `README.md` Environment Variables table (`Optional`, default `3600`, integer `>= 0`, per-`(channel, wallet, market)` Redis deduplication window in seconds) and add `DETECTOR_DEDUP_WINDOW_SECONDS=3600` with comment to `.env.example`. |
| `DETECTOR_SIZE_VOLUME_THRESHOLD` (`FR-030`) | `config.py:418-424` intentionally allows any finite non-boolean float `> 0.0` (including ratios `> 1.0`, pinned by `tests/test_config.py:690-696`), while `README.md:137` and `.env.example:51` state `(0.0, 1.0]`. | Update `README.md:137` and `.env.example:51` to `> 0.0` (finite float; ratios `> 1.0` permitted for trades exceeding 24h volume; strict `>` comparison). |
| `HEALTH_HOST` (`NFR-012`) | Not configurable (`health.py:746` hardcodes `"0.0.0.0"`). | Add optional `HEALTH_HOST` (default `0.0.0.0`, non-blank string) in `Settings`, `.env.example`, and `README.md` (see §2). |
| `POLYMARKET_API_KEY` | Documented in `README.md:131`, absent as comment in `.env.example`. | Add explicit deprecation comment in `.env.example` beside the `POLYMARKET_WS_URL` comment so both deprecated settings are consistently documented in both files. |

---

## 2. Health HTTP Server Bind Address & Security Disclosure (`NFR-012`)

- **Runtime behavior**:
  - Add `health_host: str = Field(default="0.0.0.0", alias="HEALTH_HOST", ...)` on `Settings` (`src/polymarket_insider_tracker/config.py`), rejecting blank/whitespace-only host strings.
  - Extend `HealthMonitor.start_http_server(self, port: int = DEFAULT_HTTP_PORT, host: str = "0.0.0.0") -> None` (`src/polymarket_insider_tracker/ingestor/health.py:730-750`) so existing callers passing only `port=` remain 100% compatible (`host` defaults to `"0.0.0.0"`).
  - `Pipeline._start_health_server` (`src/polymarket_insider_tracker/pipeline.py:408-419`) passes `host=self._settings.health_host, port=self._settings.health_port` and logs both host and port on startup and bind failure (preserving the `"Failed to bind health server on port %d"` substring asserted by `tests/stories/test_cli_lifecycle.py:240`).
  - `Settings.redacted_summary()` and `config_summary.py` include `Health Host` (or `Health Bind: <host>:<port>`, preserving `Health Port: <port>` asserted by `tests/stories/test_cli_lifecycle.py:137`).
- **Documentation (`README.md`)**:
  - Under **Health & Observability Endpoints**, explicitly disclose that the health/metrics HTTP server is **unauthenticated** and binds **`0.0.0.0`** by default (all interfaces, for container/Kubernetes probes) on `HEALTH_PORT` (`8080`).
  - Instruct local / single-host operators to set `HEALTH_HOST=127.0.0.1` in `.env` (or apply host firewall / network policy) when external interface exposure is not desired.
- **Compatibility**: Zero breaking change (default remains `0.0.0.0` on port `8080`; no new CLI flag added).

---

## 3. Non-Colliding Default Local Ports (`NFR-014`)

At `4380f24`, both `HEALTH_PORT` (`config.py:466`, `README.md:141`) and Compose `adminer` (`docker-compose.yml:42`, `.env.example:17`, `README.md:294`) default to `8080`.

### Resolution & Principle V Migration Note

| Service | Env Variable | Default Port (005) | Change from `4380f24` |
|---|---|---|---|
| PostgreSQL 15 | `POSTGRES_PORT` | `5432` | Unchanged (`docker-compose.yml:6`) |
| Redis 7 | `REDIS_PORT` | `6379` | Unchanged (`docker-compose.yml:25`) |
| Tracker Health HTTP Server | `HEALTH_PORT` | `8080` | Unchanged (`config.py:466`) |
| Adminer (`--profile tools`) | `ADMINER_PORT` | **`8081`** | **Changed from `8080` → `8081`** (`docker-compose.yml:42`, `.env.example:17`, `README.md:294`) |
| RedisInsight (`--profile tools`) | `REDIS_INSIGHT_PORT` | `5540` | Unchanged (`docker-compose.yml:54`) |

- **Migration note (Principle V)**: Developers using `docker compose --profile tools up` without an explicit `ADMINER_PORT` override in `.env` now reach Adminer at `http://localhost:8081` instead of `http://localhost:8080`. Anyone preferring Adminer on `8080` can set `ADMINER_PORT=8080` and a different `HEALTH_PORT` (or `--health-port`) in `.env`.
- All five default local ports (`5432`, `6379`, `8080`, `8081`, `5540`) are pairwise distinct and verified by an ordinary pytest test (§6).

---

## 4. Dry-Run Persistence Nuance (`FR-014`) & Newcomer Walkthrough (`FR-046`)

- **`FR-014` README clarification**: Update `README.md:112` so it accurately states that `--dry-run` (and `DRY_RUN=true`) processes all trades and, when `DETECTOR_PERSIST_ASSESSMENTS=true` (the default), persists qualifying risk assessments with `delivery_disposition="dry_run"` (skipping persistence when `DETECTOR_PERSIST_ASSESSMENTS=false`), while always performing zero external notification sends and writing zero Redis deduplication or ambiguity-claim keys.
- **`FR-046` newcomer walkthrough**: Keep `DETECTOR_ALERT_THRESHOLD=0.80`, slice 004 `FR-002`, owner decision `D2 = R0`, and the `0.450` pre-T027 ceiling unchanged. Add a concise newcomer walkthrough to `README.md` (and [quickstart.md](../quickstart.md)) showing:
  1. Running `polymarket-insider-tracker --config-check` under default `DETECTOR_ALERT_THRESHOLD=0.80` and observing:
     `Alert Path: unreachable (threshold 0.800, best-case score 0.450, wallet group unqualified_pre_T027)`.
  2. Running with `DETECTOR_ALERT_THRESHOLD=0.40` and `--dry-run` (`--config-check` first showing `Alert Path: reachable (threshold 0.400, best-case score 0.450, wallet group unqualified_pre_T027)`, followed by running the deterministic dry-run fixture test and/or live `--dry-run` command).

---

## 5. Clean-Checkout Foundation Quick-Start Timing Protocol (`NFR-004`)

During the implement / converge step, record a reproducible wall-clock timing receipt under `specs/005-readme-promised-cli/evidence/` on a clean checkout after `docker compose pull postgres redis` (excluding first image download per `NFR-004`), timing the exact sequence:
1. `uv sync --locked --all-extras`
2. `cp .env.example .env`
3. `docker compose up -d --wait postgres redis`
4. `uv run --env-file .env python scripts/runtime_services.py --phase all`
5. `uv run --env-file .env alembic upgrade head`
6. `uv run --env-file .env polymarket-insider-tracker --config-check`

Acceptance threshold: total elapsed wall-clock time `< 300 s` (under 5 minutes), with zero external network contacts to Polymarket, Polygon, Discord, or Telegram (`NFR-005`).

---

## 6. Automated Help / README / Contract Drift Check (`NFR-015`)

**No new homemade checker or gate scripts** are added under `scripts/`, `scripts/_verify_policy.py`, or `quality/checks.json`. Instead, drift enforcement lives in ordinary pytest test modules automatically executed by `scripts/verify.py --profile compatibility` and CI:

1. **`tests/test_cli_contract_drift.py`** (using `markdown-it-py`, already locked in `pyproject.toml:51`, and standard `tomllib` / `yaml` / `re`):
   - **Exact `--help` parity**: Extracts the literal block between `<!-- cli-help:start -->` and `<!-- cli-help:end -->` in `specs/005-readme-promised-cli/contracts/cli.md` and asserts byte-for-byte equality with `render_help_text()`, `main(["--help"])` `stdout`, `main(["-h"])` `stdout`, and a subprocess run of `polymarket-insider-tracker --help` and `python -m polymarket_insider_tracker --help`.
   - **README CLI options & exit codes parity**: Parses the `README.md` CLI Options and Exit Codes sections with `markdown-it-py` and asserts 100% agreement with `contracts/cli.md` and `--help` on every registered flag (`-h`, `--help`, `--version`, `--config-check`, `--log-level`, `--dry-run`, `--nodry-run`, `--health-port`), default, environment-variable fallback (`LOG_LEVEL`, `DRY_RUN`, `HEALTH_PORT`), precedence rule, and exit code (`0`, `1`, `2`, `130`).
   - **Headline & short descriptions (`FR-001`)**: Asserts exact expected headline on `README.md` line 3, matching `pyproject.toml` `project.description`, matching CLI `--help` description, and absence of prohibited claims (`"before the market moves"`, `"informed money"`, `"detect insider"`).
   - **Settings completeness (`FR-059`) & range (`FR-030`)**: Reflects over every `BaseSettings` field alias in `Settings` and its nested settings models (`config.py`) and asserts 100% appear in `README.md`'s Environment Variables table and `.env.example`, and that `DETECTOR_SIZE_VOLUME_THRESHOLD` does not claim `(0.0, 1.0]`.
   - **Port collision ratchet (`NFR-014`)**: Parses default ports from `Settings`, `docker-compose.yml`, `.env.example`, and `README.md`, asserting they agree per service and are pairwise distinct (`5432`, `6379`, `8080`, `8081`, `5540`).
   - **Outbound payload & bind-host disclosure (`NFR-012`, `NFR-013`)**: Asserts `README.md` documents `0.0.0.0`, `HEALTH_HOST`, unauthenticated access, and the outbound Discord/Telegram payload fields.
2. **`tests/test_cli_properties.py`** (property-based tests using `hypothesis`, already locked at `hypothesis==6.170.1` in `pyproject.toml:37`):
   - Precedence invariant across arbitrary valid `(CLI flag, env var)` combinations for `--log-level` / `LOG_LEVEL`, `--dry-run` / `--nodry-run` / `DRY_RUN`, and `--health-port` / `HEALTH_PORT`.
   - Out-of-range integer property (`< 1` or `> 65535`) for `--health-port` always exits `2`, writes `health_port` and `Port must be between 1 and 65535` to `stderr`, and writes nothing to `stdout`.
   - Arbitrary unknown flag names (excluding registered flags and absl built-ins `--flagfile`/`--undefok`) and arbitrary unexpected positional tokens always exit `2` on `stderr` with empty `stdout` and never invoke `validate_config` or `run_pipeline`.
   - Arbitrary invalid `--log-level` tokens (outside the 5 uppercase names) always exit `2` on `stderr` with empty `stdout`.
