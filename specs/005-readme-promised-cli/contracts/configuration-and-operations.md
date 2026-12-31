# Interface Contract: Configuration Completeness, Operational Safety & Automated Drift Verification

**Feature**: `specs/005-readme-promised-cli`
**Date**: 2026-12-14
**Governing Requirements**: `FR-014`, `FR-030`, `FR-046`, `FR-059`, `NFR-004`, `NFR-012`, `NFR-014`, `NFR-015`

---

## 1. Documented-Settings Completeness Rule (`FR-059` & `FR-030`)

Every runtime environment variable declared via `Field(alias=...)` on `Settings` and its nested `BaseSettings` groups in `src/polymarket_insider_tracker/config.py` MUST appear in **both**:
1. The [Environment Variables table](../../../docs/configuration.md#environment-variables), with its requiredness, default, accepted range, and behavior; and
2. `.env.example` (either as an active default entry or, for deprecated settings `POLYMARKET_WS_URL` and `POLYMARKET_API_KEY`, as an explicit documented comment explaining that it is deprecated and should be left unset).

**Amendment for #330 (PIT-DEC-032):** `DETECTOR_DEDUP_WINDOW_SECONDS` is a positive integer in seconds, the per-`(channel, wallet, market)` Redis delivery deduplication window. Configuration loading rejects zero and negative values with `Input should be greater than 0`; zero does not disable deduplication. The default remains `3600`. Operators using zero must choose a positive value.

### Gaps Closed in Feature 005

| Setting | Current State (`4380f24`) | Feature 005 Resolution |
|---|---|---|
| `DETECTOR_DEDUP_WINDOW_SECONDS` | Read at `config.py:400-405` (default `3600`, integer `>= 0`) and wired at `pipeline_components.py:217-218`, but absent from `README.md:118-141` and `.env.example:1-54`. | Add row to the Environment Variables table (`Optional`, default `3600`, integer `>= 0`, per-`(channel, wallet, market)` Redis deduplication window in seconds) and add `DETECTOR_DEDUP_WINDOW_SECONDS=3600` with comment to `.env.example`. |
| `DETECTOR_SIZE_VOLUME_THRESHOLD` (`FR-030`) | `config.py:418-424` intentionally allows any finite non-boolean float `> 0.0` (including ratios `> 1.0`, pinned by `tests/test_config.py:690-696`), while `README.md:137` and `.env.example:51` state `(0.0, 1.0]`. | Update the environment table and `.env.example:51` to `> 0.0` (finite float; ratios `> 1.0` permitted for trades exceeding 24h volume; strict `>` comparison). |
| `HEALTH_HOST` (`NFR-012`) | Not configurable (`health.py:746` hardcodes `"0.0.0.0"`). | Add optional `HEALTH_HOST` (default `0.0.0.0`, non-blank string) in `Settings`, `.env.example`, and the environment table (see §2). |
| `POLYMARKET_API_KEY` | Documented in `README.md:131`, absent as comment in `.env.example`. | Add explicit deprecation comment in `.env.example` beside the `POLYMARKET_WS_URL` comment so both deprecated settings are consistently documented in both files. |

---

## 2. Health HTTP Server Bind Address & Security Disclosure (`NFR-012`)

- **Runtime behavior**:
  - Add `health_host: str = Field(default="0.0.0.0", alias="HEALTH_HOST", ...)` on `Settings` (`src/polymarket_insider_tracker/config.py`), rejecting blank/whitespace-only host strings.
  - Extend `HealthMonitor.start_http_server(self, port: int = DEFAULT_HTTP_PORT, host: str = "0.0.0.0") -> None` (`src/polymarket_insider_tracker/ingestor/health.py:730-750`) so existing callers passing only `port=` remain 100% compatible (`host` defaults to `"0.0.0.0"`).
  - `Pipeline._start_health_server` (`src/polymarket_insider_tracker/pipeline.py:408-419`) passes `host=self._settings.health_host, port=self._settings.health_port` and logs both host and port on startup and bind failure (preserving the `"Failed to bind health server on port %d"` substring asserted by `tests/stories/test_cli_lifecycle.py:240`).
  - `Settings.redacted_summary()` and `config_summary.py` include `Health Host` (preserving `Health Port: <port>` asserted by `tests/stories/test_cli_lifecycle.py:137`).
- **Documentation ([Service checks](../../../docs/service-checks.md#health-and-observability-endpoints))**:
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
| Adminer (`--profile tools`) | `ADMINER_PORT` | **`8081`** | **Changed from `8080` → `8081`** (`docker-compose.yml:42`, `.env.example:17`, [Service checks](../../../docs/service-checks.md#docker-services)) |
| RedisInsight (`--profile tools`) | `REDIS_INSIGHT_PORT` | `5540` | Unchanged (`docker-compose.yml:54`) |

- **[Migration note](../../../docs/migration-notes.md#local-ports) (Principle V)**: Developers using `docker compose --profile tools up` without an explicit `ADMINER_PORT` override in `.env` now reach Adminer at `http://localhost:8081` instead of `http://localhost:8080`. Anyone preferring Adminer on `8080` can set `ADMINER_PORT=8080` and a different `HEALTH_PORT` (or `--health-port`) in `.env`.
- All five default local ports (`5432`, `6379`, `8080`, `8081`, `5540`) are pairwise distinct and verified by an ordinary pytest test (§6).

---

## 4. Dry-Run Persistence Nuance (`FR-014`) & Deterministic Newcomer Walkthrough (`FR-046`)

- **`FR-014` [Safe alert delivery](../../../docs/alert-data.md#safe-alert-delivery-and-deduplication)**: The page MUST state that `--dry-run` (and `DRY_RUN=true`) processes all trades and, when `DETECTOR_PERSIST_ASSESSMENTS=true` (the default), persists qualifying risk assessments with `delivery_disposition="dry_run"` (skipping persistence when `DETECTOR_PERSIST_ASSESSMENTS=false`), while always performing zero external notification sends and writing zero Redis deduplication or ambiguity-claim keys.
- **`FR-046` newcomer walkthrough & deterministic test**: Keep `DETECTOR_ALERT_THRESHOLD=0.80`, slice 004 `FR-002`, owner decision `D2 = R0` (affirmed `PIT-DEC-006`), and the `0.450` pre-T027 ceiling unchanged. Publish the [newcomer walkthrough](../../../docs/walkthrough.md) linked from the README backed by the dedicated deterministic integration test **`tests/integration/test_newcomer_walkthrough.py::test_newcomer_walkthrough_default_disclosure_and_040_dry_run`** using the named shared fixture **`README_WALKTHROUGH_TRADE`** / **`README_WALKTHROUGH_MARKET`** (shared with `tests/test_readme_sample.py::_fixture_assessment`: wallet `0x7a3c9e2f0d4b8a61c5e7f3b2d9a0c4e8f1a2f91d`, market `"Will X announce Y by March 2026?"`, category `"science"`, fresh stamped 24h volume `$10,000`, `BUY Yes` `5000` shares @ `$0.65` = `$3,250.00`), proving in one deterministic offline run:
  1. Default `--config-check` (`DETECTOR_ALERT_THRESHOLD=0.80`) prints `Alert Path: unreachable (threshold 0.800, best-case score 0.450, wallet group unqualified_pre_T027)` and exits `0`.
  2. `DETECTOR_ALERT_THRESHOLD=0.40` `--config-check --dry-run` prints `Dry Run: True` and `Alert Path: reachable (threshold 0.400, best-case score 0.450, wallet group unqualified_pre_T027)` and exits `0`.
  3. Running the deterministic v2-default dry-run pipeline at `DETECTOR_ALERT_THRESHOLD=0.40` with `DETECTOR_PERSIST_ASSESSMENTS=true` on `README_WALKTHROUGH_TRADE` / `README_WALKTHROUGH_MARKET` persists a `004.1` assessment with `weighted_score == Decimal("0.450")` and `delivery_disposition == "dry_run"`, performs `0` Discord/Telegram sends, writes `0` Redis dedup/ambiguity keys, and renders `AlertFormatter(verbosity="detailed").plain_text` matching the `README.md` sample alert block byte-for-byte (including the `FR-060` disclaimer).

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

**No new homemade checker or gate scripts** (`PIT-DEC-003`) are added under `scripts/`, `scripts/_verify_policy.py`, or `quality/checks.json`. Instead, drift enforcement lives in ordinary pytest test modules automatically executed by `scripts/verify.py --profile compatibility` and CI:

1. **`tests/test_cli_contract_drift.py`** (using `markdown-it-py`, already locked in `pyproject.toml:51`, and standard `tomllib` / `yaml` / `re`):
   - **Exact-byte `--help`, `--version`, and banner parity**: Extracts the fenced ` ```text ` body (excluding HTML markers and fence lines) plus 1 trailing LF (`\n`) encoded as UTF-8 `bytes` from `contracts/cli.md` (`<!-- cli-help:start/end -->` → 2,404 bytes; `<!-- cli-version:start/end -->` → 33 bytes; `<!-- cli-banner:start/end -->` → 664 bytes, asserting `b"\r"` absent) and asserts **exact `bytes` equality** against `render_help_text().encode("utf-8")`, `main(["--help"])` stdout bytes, `main(["-h"])` stdout bytes, `main(["--version"])` stdout bytes, `print_banner()` stdout bytes, and raw subprocess `stdout` bytes (without universal-newlines decoding) from both `polymarket-insider-tracker` and `python -m polymarket_insider_tracker`.
   - **Public CLI options & exit codes parity**: Parses the CLI Options and Exit Codes sections of [the configuration reference](../../../docs/configuration.md) with `markdown-it-py` and asserts 100% agreement with `contracts/cli.md` and `--help` on every registered flag (`-h`, `--help`, `--version`, `--config-check`, `--log-level`, `--dry-run`, `--nodry-run`, `--health-port`), default, environment-variable fallback (`LOG_LEVEL`, `DRY_RUN`, `HEALTH_PORT`), unconditional precedence rule, and **every** exit code defined in `contracts/cli.md` (`0`, `1`, `2`, `130`, `141`, `143`, and the `128 + N` unhandled-signal rule).
   - **Headline, short descriptions (`FR-001`) & package license metadata (`FR-054` / `PIT-NFR-024`)**: Asserts the exact goal line on `README.md` line 3 (`PIT-DEC-033`), the approved headline in `pyproject.toml` `project.description` and the CLI `--help` description, absence of prohibited claims (`"before the market moves"`, `"informed money"`, `"detect insider"`) outside that goal line, and `pyproject.toml` `[project]` MIT license metadata (`license == "MIT"` and `"LICENSE"` in `license-files`).
   - **Settings completeness (`FR-059`) & range (`FR-030`)**: Reflects over every `BaseSettings` field alias in `Settings` and its nested settings models (`config.py`) and asserts 100% appear in the configuration reference’s Environment Variables table and `.env.example`, and that `DETECTOR_SIZE_VOLUME_THRESHOLD` does not claim `(0.0, 1.0]`.
   - **Port collision ratchet (`NFR-014`)**: Parses default ports from `Settings`, `docker-compose.yml`, `.env.example`, the service checks and configuration reference, asserting they agree per service and are pairwise distinct (`5432`, `6379`, `8080`, `8081`, `5540`).
   - **Outbound payload & bind-host disclosure (`NFR-012`, `NFR-013`)**: Asserts [Service checks](../../../docs/service-checks.md) documents `0.0.0.0`, `HEALTH_HOST` and unauthenticated access, and [Alert delivery and data](../../../docs/alert-data.md) discloses the outbound Discord/Telegram payload fields.
   - **`cli_flags` API & zero-`argparse` ratchet (`#3` & `#4`)**: Asserts `polymarket_insider_tracker.__main__` does not import `argparse` and does not define `create_parser`, `cli_flags.registered_flag_names()` equals `frozenset({"-h", "--help", "--version", "--config-check", "--log-level", "--dry-run", "--nodry-run", "--health-port"})`, and `cli_flags.render_help_text()` matches `contracts/cli.md §3.1` byte-for-byte.
2. **`tests/test_cli_properties.py`** (property-based tests using `hypothesis`, already locked at `hypothesis==6.170.1` in `pyproject.toml:37`):
   - **Unconditional precedence invariant**: Across arbitrary valid CLI flags paired with **both valid and invalid** process environment and `.env` values for `--log-level`/`LOG_LEVEL`, `--dry-run`/`--nodry-run`/`--dry-run=false`/`DRY_RUN`, and `--health-port`/`HEALTH_PORT`, the valid CLI flag always wins and validates cleanly.
   - **Python `int()` `--health-port` parity property**: For arbitrary base-10 integer strings (including signs, underscores, leading zeros, and surrounding whitespace accepted by `int(text)` such as `8080`, `+8080`, `-1`, `8_080`, `' 8080 '`, `08080`), `_Base10IntParser` parses identically to Python `int(text)`, and any non-`--` string rejected by Python `int(text)` (`0x...`, `0o...`, `0b...`, `""`, floats like `8080.0`, non-numeric strings, or neutralized `--flagfile`/`--undefok`) passed to `--health-port` (when no earlier eager help/version trigger precedes it) fails with value-free Class 6 (exit `2`, `stderr`, `0` bytes on `stdout`, `0` files opened).
   - **Out-of-range integer property**: When no CLI usage error (Stages 1–3) and no eager help or version fires (for example `['--health-port', text]` alone or paired with other valid operational flags), valid Python `int(text)` integers `< 1` or `> 65535` for `--health-port` exit `2`, write `health_port` and `Port must be between 1 and 65535, got <N>` to `stderr` (echoing `<N>`, unchanged from today, preserved per owner decision `#5`, `PIT-DEC-007`), and write `0` bytes to `stdout`.
   - **Fail-closed & zero-unsupported-Abseil property (when no eager help or version fires)**:
     - *Exact eager-firing condition (Stages 1–2 of [contracts/cli.md §2.3](cli.md#23-exact-syntax-edge-cases--multi-error-selection-rules))*: An eager help or version **fires** on `argv` iff (1) Stage 1's pre-`--` normalized slice (truncated unconditionally at the first standalone `--`, with value-taking flags not exempt, and with every pre-`--` `--flagfile`/`-flagfile`/`--undefok`/`-undefok` neutralized into a safe sentinel so `0` files are ever opened) contains at least one true help trigger (`-h`, `--help`, or `--help=<true|t|1>` case-insensitively) or true version trigger (`--version` or `--version=<true|t|1>` case-insensitively) in flag position (not consumed as the space-separated value of an immediately preceding exact `--log-level` or exact `--health-port`), and (2) every known-flag token strictly to the left of that **first** eager trigger parses without a Stage 2 step 1 known-flag error (Classes 5–8).
     - *Zero-file-read & banned-directive invariant*: Arbitrary `--flagfile`/`-flagfile` (with or without `=<existing-temp-file>`) **never** opens or reads any file under **any** invocation (including when paired with `-h`/`--help`/`--version`, `--log-level`, `--health-port`, or `--`), and `--undefok`/`-undefok` **never** suppresses unknown flags. Whenever no eager help/version fires and no Stage 2 step 1 known-flag error precedes them, standalone pre-`--` banned directives exit `2` with Class 1 (`--flagfile`) or Class 2 (`--undefok`), `0` bytes on `stdout`, exact 2-line LF format on `stderr`, and never invoke `validate_config` or `run_pipeline` (taking precedence over Class 3 and Stage 3 Class 10); value-position banned directives after `--log-level`/`--health-port` exit `2` with Class 5/6; and post-`--` banned directives exit `2` with Class 10.
     - *Generator position constraint (standalone argument position)*: To ensure every generated unsupported token is treated by the parser as an argument in its own right — and **never** as the consumed space-separated value of `--log-level` or `--health-port` (for example, `INFO` in `--log-level INFO` or `8080`/`-1` in `--health-port 8080`/`--health-port -1`, which are valid consumed values rather than positional or single-dash arguments) — the Hypothesis strategy for the non-eager fail-closed invariant constructs any surrounding valid operational context exclusively from **complete, atomic, non-eager option chunks**:
       - 1-token non-eager boolean chunks (`["--config-check"]`, `["--noconfig-check"]`, `["--config-check=<BOOL>"]`, `["--dry-run"]`, `["--nodry-run"]`, `["--dry-run=<BOOL>"]`, `["--nohelp"]`, `["--help=<FALSE>"]`, `["--noversion"]`, `["--version=<FALSE>"]`);
       - 1-token inline value chunks (`["--log-level=<VALID_LEVEL>"]`, `["--health-port=<VALID_PORT>"]`); and
       - atomic 2-token paired value chunks (`["--log-level", <VALID_LEVEL>]`, `["--health-port", <VALID_PORT>]`) that the generator never splits.
       Every unsupported token or construct below is inserted **only at a chunk boundary** — equivalently, at an index `i` strictly before any standalone `--` where Stage 1's left-to-right `skip_next` state over `argv[:i]` is `False` (never immediately preceded by an unconsumed exact `"--log-level"` or exact `"--health-port"` in standalone flag position).
     - *Non-eager fail-closed invariant*: For every generated `argv` obeying the generator position constraint above in which **no eager help or version fires** (the exact 2-part condition above is false) and at least one unsupported construct is inserted at a chunk boundary — specifically:
       1. any banned Abseil directive (`--flagfile`, `-flagfile`, `--undefok`, `-undefok`, exact or `=<arbitrary>`),
       2. any single-dash long name or forbidden single-dash/`--h`/`--noh` form (any token starting with `-` other than exact `-h`, bare `-`, or `--...`, plus `--h`, `--h=...`, `--noh`, `--noh=...`),
       3. any arbitrary unknown `--<name>` or `--<name>=<val>` flag (with non-empty `<name>` containing no `=`, including abbreviated prefixes `--dry`, `--conf`, `--ver`, `--log`, `--hea`, `--hel`, `--he`, `--h`, and excluding only the 10 canonical registered/negated names `help`, `nohelp`, `version`, `noversion`, `config-check`, `noconfig-check`, `dry-run`, `nodry-run`, `log-level`, `health-port`),
       4. any arbitrary positional token (any string not starting with `-`, or bare `-`) in standalone argument position (never as the consumed value of `--log-level` or `--health-port`),
       5. any separated boolean value (`[<non-eager-bool-flag>, <positional-token>]`, e.g. `--dry-run false`),
       6. any invalid inline boolean assignment (`--<bool>=<non-bool>` or `--no<bool>=<any>`),
       7. any invalid `--log-level` value (`["--log-level", <bad>]` or `--log-level=<bad>`) or non-`int()` `--health-port` value (`["--health-port", <non-int>]` or `--health-port=<non-int>`, e.g. `0x...`, `0o...`, `0b...`, `""`, `8080.0`, non-numeric strings),
       8. any missing value at the end of `argv` or immediately before standalone `--` (`["--log-level"]` or `["--health-port"]` at end of `argv` or immediately followed by `["--", ...]`, e.g. `--log-level --`, `--health-port --`, `--log-level -- --help`, `--log-level -- INFO`), or
       9. any bare `--` or `["--", *tail]` —
       `main(argv)` exits `2` with `0` bytes on `stdout`, exact 2-line LF format on `stderr` (with Stage 3 Class 10 assigned only when Stage 2 succeeds without eager help/version, so e.g. `--flagfile=x --` reports Stage 2 Class 1 and `--unknown --` reports Stage 2 Class 3), opens `0` files, and never invokes `validate_config` or `run_pipeline`.
   - **Complementary eager help / version property (when an eager help or version fires)**: For every invocation satisfying the exact 2-part eager-firing condition above — including when arbitrary `--flagfile`/`-flagfile`/`--undefok`/`-undefok` directives (pointing at a real temporary file), unknown flags, abbreviated prefixes (`--he`, `--h`, `--dry`), Stage 1 sentinel-mapped single-dash/`--h`/`--noh` forms, or positional tokens appear before or after the first eager trigger, or when invalid known-flag values, `--log-level --`, or standalone `--` (including `-- --flagfile=<file>`) appear strictly after it (e.g. `--help --flagfile=<file>`, `--flagfile=<file> --help`, `--version --flagfile=<file>`, `--flagfile=<file> --version`, `--help --undefok=foo`, `--he --help`, `extra --help`, `--help --`, `--version --unknown`, `--help --log-level INVALID`, `--help --log-level --`, `--health-port 99999 --help`) — `main(argv)` exits `0`, writes the exact `--help` bytes (2,404 UTF-8 bytes, [contracts/cli.md §3.1](cli.md#31-literal---help---h-output-stdout-exit-0)) or exact `--version` bytes (33 UTF-8 bytes, [contracts/cli.md §3.2](cli.md#32-literal---version-output-stdout-exit-0)) corresponding to the **first** eager trigger left-to-right to `stdout`, writes `0` bytes to `stderr`, opens `0` files, and never invokes `validate_config` or `run_pipeline`.
   - **Value-free secret non-echo property**: Arbitrary credential-bearing URLs / non-integer secret strings supplied in **any** flag value, unknown flag name, banned directive, or positional argument NEVER appear in `stdout` or `stderr` (valid out-of-range integers on `--health-port` are the one documented unchanged exception preserved per owner decision `#5`, `PIT-DEC-007`).


## 7. README and reference page protections

[#456](https://github.com/pselamy/polymarket-insider-tracker/issues/456) makes the README the entry
point. Each reference page has one README link, checked by `test_readme_links_each_reference_once`.
These 24 existing test functions now read the destination of the same protected content. Each row
identifies the previous README check by the behavior it still enforces.

| Existing test file | Protection previously on the README | Current destination |
| --- | --- | --- |
| `tests/test_cli_contract_drift.py` | CLI flag set matches registration, help and contract | `docs/configuration.md` → CLI Options |
| `tests/test_cli_contract_drift.py` | Every option, default and environment fallback matches help and contract | `docs/configuration.md` → CLI Options |
| `tests/test_cli_contract_drift.py` | Configurable CLI defaults agree with settings, help, contract and environment table | `docs/configuration.md` → CLI Options and Environment Variables |
| `tests/test_cli_contract_drift.py` | Precedence statement agrees with help and contract | `docs/configuration.md` → CLI Options |
| `tests/test_cli_contract_drift.py` | Every exit code and its meaning agree with help and contract | `docs/configuration.md` → Exit Codes |
| `tests/test_cli_contract_drift.py` | Runtime exit constants agree with public docs and contract | `docs/configuration.md` → Exit Codes |
| `tests/test_cli_contract_drift.py` | Every runtime setting alias has an environment-table row | `docs/configuration.md` → Environment Variables |
| `tests/test_config_alias_ranges.py` | Exactly one row per numeric alias | `docs/configuration.md` → Environment Variables |
| `tests/test_config_alias_ranges.py` | Exact documented range per numeric alias | `docs/configuration.md` → Environment Variables |
| `tests/test_cli_validation_docs.py` | Validation text matches the CLI with and without `--config-check` | `docs/configuration.md` and `.env.example` |
| `tests/test_default_ports.py` | Four Compose ports agree with the Compose file and `.env.example` | `docs/service-checks.md` → Docker services |
| `tests/test_default_ports.py` | Health port agrees with settings and `.env.example` | `docs/configuration.md` → Environment Variables |
| `tests/test_health_host.py` | Bind default, loopback override and unauthenticated exposure | `docs/service-checks.md` → Health and observability endpoints |
| `tests/stories/test_open_docs.py` (`OPEN-01.AC-1`) | Ingestion status belongs to the Python snapshot, distinct from top-level `/health` fields | `docs/trade-ingestion.md` |
| `tests/stories/test_open_docs.py` (`OPEN-03.AC-1`) | `/ready` example includes `components` | `docs/service-checks.md` → Health and observability endpoints |
| `tests/test_cli_contract_drift.py` | v2 page size, cap, `taker_only` spelling, at-most-once callback delivery | `docs/trade-ingestion.md` |
| `tests/test_cli_contract_drift.py` | v2 steady-state rates and rolling physical attempt budget | `docs/trade-ingestion.md` |
| `tests/test_cli_contract_drift.py` | Troubleshooting exposes the runtime walk limit | `docs/troubleshooting.md` links directly to the figures asserted against runtime in `docs/trade-ingestion.md` |
| `tests/test_cli_contract_drift.py` | Disclosure table has both Discord and Telegram columns | `docs/alert-data.md` → Outbound Alert Data |
| `tests/test_cli_contract_drift.py` | Disclosure lists hosts and transmitted data | `docs/alert-data.md` → Outbound Alert Data |
| `tests/test_cli_contract_drift.py` | Disclosure lists data never sent | `docs/alert-data.md` → Outbound Alert Data |
| `tests/test_readme_sample.py` | Alert threshold documented in exactly the channels that send it | `docs/alert-data.md` → Risk Score row |
| `tests/test_readme_sample.py` | Alert threshold omitted from the never-sent list | `docs/alert-data.md` → Outbound Alert Data |
| `tests/integration/test_newcomer_walkthrough.py` | Both config-check commands and exact receipts, persisted `004.1` disposition, zero sends and deduplication or ambiguity writes, exact alert | `docs/walkthrough.md` for commands and receipts, README for the exact sample |

Four negative checks now cover all seven reference pages in addition to the README: prohibited
capability claims, stale v1 ingestion wording, exactly-once delivery claims, and unsupported MATIC
tracing claims. The goal and default alert status, capability row, sample text and disclaimer,
images and Markdown fences keep their README witnesses. Help/version/banner bytes, CLI properties,
port uniqueness and actual service behavior keep their existing witnesses. The CLI and custom proxy
migration paths and the Adminer and PostgreSQL migration notes live in [Migration notes](../../../docs/migration-notes.md).

The page must show its opening and both pictures, not only contain them
([#494](https://github.com/pselamy/polymarket-insider-tracker/issues/494)). The opening check asks
that the file begins with the title, the goal and the status, word for word, so nothing can stand
before or around them. It replaces four narrower tests: goal first, status under the goal, status link
and commented-out line. The picture check asks for a paragraph of its own and allows no HTML besides
the folded text copy of the sample. It reads the whole page first and only then sets the sample's
blocks aside, so a picture that touches the sample counts as GitHub shows it: as plain text, code or
folded content, not as a picture. `tests/hidden_markdown.py` lists the ways GitHub hides content;
each one has a failing example for the goal, the status and both pictures.
