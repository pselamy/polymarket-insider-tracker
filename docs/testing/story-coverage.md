# API story coverage audit

Audit of how well the test suite proves the tracker's API and operator user stories. It covers
five things: the story list, the test that proves each story in CI, the gaps, three
proof-by-breaking experiments, and a proposed suite shape. This change is documentation only. It
adds no tests and changes no product code.

| Item | Value |
|---|---|
| Revision audited | `4d8e0c4` (`origin/main` on 2026-12-10) |
| Audit date | 2026-12-11 |
| Python / uv | CPython 3.13.14, `uv run --locked` against the checked-in `uv.lock` |
| Paths | `src/polymarket_insider_tracker/` is shortened to `src/…/` |
| Navigation | CodeGraph was not initialised in this checkout, and this docs-only audit did not create an index. Searches used `rg`/`grep`. |

## 0. Corrections to the brief

- **The HTTP surface uses aiohttp, not FastAPI.** The repository has no FastAPI app. The only
  inbound HTTP surface is the `aiohttp.web.Application` built by `HealthMonitor._create_app`
  (`src/…/ingestor/health.py:721-728`). It serves four `GET` routes: `/health`, `/metrics`,
  `/ready` and `/live`. It binds `0.0.0.0:<HEALTH_PORT>` (`health.py:746`). Every "real HTTP
  client → real app" judgement below means a real `aiohttp.ClientSession` calling that real
  aiohttp server over loopback TCP.
- **There is no browser UI, so viewport coverage does not apply.** The tracker has no HTML, no
  inbound webhook and no WebSocket server (`docs/requirements/EXPOSED-API.md:103`). Its other
  operator surfaces are the CLI, outbound Discord/Telegram HTTP posts, and rows in
  PostgreSQL/Redis.
- **CI runs the real-service journeys only in the `services` job, and none of them calls an HTTP
  route.** The `services` job (`.github/workflows/ci.yml:66-110`) runs
  `scripts/verify.py --profile services`. That profile is `services`, `redis-contract` and
  `migrations` (`scripts/_verify_policy.py:154`). Its only pytest call is
  `pytest tests/integration/test_redis_contract.py` with `RUN_SERVICE_TESTS=1`
  (`_verify_policy.py:127-133`). That file re-exports the three tests of
  `test_postgres_journey.py` and the three tests of `test_v2_default_journey_services.py`
  (`tests/integration/test_redis_contract.py:34-55`), so those six journeys run against real
  PostgreSQL and Redis in that job. The `compatibility` job runs `pytest` with `DATABASE_URL`,
  `REDIS_URL` and `RUN_SERVICE_TESTS` removed from the environment
  (`scripts/verify.py:55-57,93-110`), so the same tests skip there.
  - **Runs in no CI job:** `tests/integration/test_migration_backfill.py`, which needs
    `RUN_SERVICE_TESTS=1` (`:90-91`) and is not re-exported. The service-dependent tests of
    `tests/integration/test_runtime_services.py` (`:382-383`) also never run. The `migrations`
    gate runs the `scripts/runtime_services.py` script itself, not this test file.
  - **None of the real-service journeys observes the HTTP API,** so every HTTP proof below runs on
    `fakeredis` and SQLite.

## 1. Stories

Story IDs are new and local to this file. Each row cites the record it comes from. The existing
local IDs are RP (README promise), EA (exposed API), FR/NFR (`docs/requirements/REQUIREMENTS.md`)
and the spec slice IDs.

The actors are:

- **Orchestrator**: a Kubernetes-style prober.
- **Operator**: a human running the tracker.
- **Scraper**: a Prometheus scraper.

### 1.1 Inbound HTTP API stories

| ID | Actor | Goal | Observable API outcome | Sources |
|---|---|---|---|---|
| API-01 | Orchestrator | Know the process is alive | `GET /live` → 200 `{"live": true}` | `README.md:105`; `specs/003-safe-observable-operation/contracts/health-endpoints.md:10-20`; `EXPOSED-API.md:91` (EA-50); RP-29 |
| API-02 | Orchestrator | Route work only to a ready monitor | `GET /ready` → 200 `{"ready": true, "components": {"database": "up", "redis": "up", "ingestion": "up"}}` | `README.md:106`; `health-endpoints.md:24-50`; spec 003 US1 AS1 (`spec.md:41-43`); FR-28, NFR-02 |
| API-03 | Orchestrator | Stop routing when a dependency is down | `GET /ready` → 503, `reason` = `<component>_unreachable`, the component shown `down` | `README.md:106`; `health-endpoints.md:51-63`; spec 003 FR-002 (`spec.md:129-131`) |
| API-04 | Orchestrator | Tell a dead ingestion worker apart from a dependency outage | `GET /ready` → 503, `reason` = `ingestion_worker_failed`, **even when a dependency is also down** | `health-endpoints.md:55,63`; spec 003 US1 AS4 (`spec.md:50-51`), FR-006 (`spec.md:138-139`); `health.py:586-598` (pipeline-lifecycle §3.3); fix `5660ccc` (#254) |
| API-05 | Orchestrator | Not trust a source that never connected or went stale | `GET /ready` → 503 with `ingestion: down` when there has been no successful acquisition, or the last one is older than the staleness threshold (60 s) | `README.md:106`; `health-endpoints.md:30-35`; NFR-02 (`REQUIREMENTS.md:61`) |
| API-06 | Operator | See recoverable trouble without losing readiness | A degraded or `possible-data-loss` source that still has a fresh success gives `/ready` → 200 with `ingestion: "degraded"`, and `/health` → 200 with `status: "degraded"` and the component's `last_error` | `README.md:106`; `health-endpoints.md:35-38,50`; spec 003 US1 AS3 (`spec.md:47-48`) |
| API-07 | Operator | Tell a quiet market apart from a dead source | `/health` reports `last_acquisition_time`, `last_trade_time` and both freshness values separately. A fresh acquisition with an old trade stays `healthy`. | `README.md:107`; `health-endpoints.md:67-68`; spec 003 US1 AS1-AS2 (`spec.md:41-46`), FR-003 (`spec.md:132-133`) |
| API-08 | Operator | See which component failed | `/health` → 503 `status: "unhealthy"`, with `components.<name>.status = "down"` and its `last_error` | `README.md:107`; `health-endpoints.md:70` |
| API-09 | Operator | See the latest processing error | `/health.last_error` holds the pipeline's most recent worker or per-trade error, and is `null` when there is none | `README.md:107`; `health-endpoints.md:114-117`; NFR-06 (`REQUIREMENTS.md:65`) |
| API-10 | Operator | Know whether the configured threshold can ever alert | `/health.alert_path` holds `reachable`/`unreachable`, the threshold and the ceiling. It never changes any status code. | `README.md:193`; RP-39; FR-15; `src/…/ingestor/alert_path_health.py:1-6` |
| API-11 | Operator | Never leak credentials through health output | No credential or credential-bearing URL appears in `/health` or `/metrics` bodies | `README.md:107`; NFR-08 (`REQUIREMENTS.md:67`) |
| API-12 | Scraper | Scrape Prometheus metrics | `GET /metrics` → 200 `text/plain; version=0.0.4` with the documented metric names | `README.md:108`; `health-endpoints.md:132`; EA-53; RP-33 |
| API-13 | Scraper | Get a health gauge that matches `/health` | `polymarket_health_status` is 1, 0.5 or 0 to match `/health`'s healthy, degraded or unhealthy, even when nothing called `/health` before the scrape | `README.md:108`; RP-34; NFR-12; `health-endpoints.md:145` |
| API-14 | Operator | Move the health server with `--health-port`/`HEALTH_PORT` | Every route answers on the effective port and none answers on the superseded one. An occupied port fails loudly. | `README.md:98,103,141`; spec 003 US1 AS5 (`spec.md:52-53`), FR-004, SC-006 (`spec.md:199-200`) |
| API-15 | Scraper | Watch ingestion through `/metrics` | The `polymarket_ingest_*` family (state, requests, rows by disposition, boundary, lag, page span, loss events, request duration) appears on `/metrics` | `README.md:171`; RP-72; EA-53 |
| API-16 | Orchestrator | Get a bounded readiness answer when a dependency hangs | A hung probe is marked `down` ("timed out") within one bounded budget, so `/ready` does not hang | spec 003 FR-005 (`spec.md:136-137`) |

### 1.2 Operator outcome stories observed through the running app

These outcomes are not HTTP responses of the tracker. Their caller-visible results are outbound
HTTP calls to Discord/Telegram, persisted rows, Redis keys and the process exit code. They are
listed because the integration suite claims them.

| ID | Actor | Goal | Observable outcome | Sources |
|---|---|---|---|---|
| OPS-01 | Operator | Rehearse with `--dry-run` safely | Assessments are persisted with `delivery_disposition = "dry_run"`, with zero Discord/Telegram calls and zero `alert:dedup:*` / `alert:ambiguous:*` keys | `README.md` (RP-26, RP-35); spec 003 US2, FR-009 (`spec.md:144-145`); FR-21 |
| OPS-02 | Operator | Receive one alert per wallet/market/channel | The first qualifying trade is delivered to every configured channel. A repeat is suppressed per channel, and a failed channel stays eligible. | RP-36; FR-18, FR-19; spec 003 SC-004 (`spec.md:195-196`) |
| OPS-03 | Operator | Keep alerting when the database fails | Delivery still happens, and the failure is visible in `/health.last_error` | NFR-06 (`REQUIREMENTS.md:65`); `README.md:107` |
| OPS-04 | Operator | Have the process fail visibly when ingestion dies | The pipeline enters `ERROR`, `/ready` → 503 `ingestion_worker_failed`, and the CLI exits 1 within 5 s | spec 003 US1 AS4 (`spec.md:50-51`), SC-002 (`spec.md:191-192`) |

### 1.3 Open stories: records disagree or are unclear

These stories are not mapped. They need an owner decision, not a test.

| ID | Issue | Evidence |
|---|---|---|
| OPEN-1 | `README.md:169-171` says "Status exposes the lifecycle state (…), last success and last trade times, provider timestamp lag …, duplicate and invalid-row counts, and recent loss events". It does not say which surface "Status" is. No HTTP route returns a lifecycle-state name, duplicate or invalid-row counts, or a list of recent loss events. `/health` shows only `components.ingestion.status` (`up`/`degraded`/`down`) plus `last_error`. `/metrics` has counters (`polymarket_ingest_rows_total{disposition}`, `polymarket_ingest_loss_events_total{reason}`) and a numeric state gauge, but not a list of loss events. `IngestionStatus` is a Python object only. | `src/…/ingestor/trade_poller.py:111-134`, `health.py:674-696` |
| OPEN-2 | `EXPOSED-API.md:93` (EA-52) lists top-level `/health` fields `ingestion` and `trades`. The served body has neither: they are `components.ingestion` and `streams.trades`. An appended correction in `EXPOSED-API.md` records this; the original row is not rewritten. | `health.py:674-696`, `alert_path_health.py:53-61` |
| OPEN-3 | `README.md:106` documents the `/ready` success body as `{"ready": true}`. The production body also carries `components` (`health-endpoints.md:39-48`). The components-free body comes from `_legacy_ready_response` (`health.py:600-604`), which runs only when no component checker is installed. The production `Pipeline` always installs three (`src/…/pipeline.py:245-249`). | as cited |
| OPEN-4 | On default settings no alert is reachable (threshold 0.80 against a ceiling of 0.450), so OPS-02 can only be shown with a lowered threshold. The suite uses 0.4 (`tests/integration/_journey_harness.py:63-65`). This is FR-16 and stays OPEN. | `REQUIREMENTS.md` FR-16 |
| OPEN-5 | The health server binds all interfaces with no authentication, and this is not documented (NFR-09, proposed). No story can say what an unauthenticated remote caller should get. | `health.py:746` |

## 2. Map: the test that proves each story in CI

### 2.1 CI jobs

The CI jobs that run these tests:

- **compatibility**: "Python {3.11, 3.12, 3.13} compatibility" (`ci.yml:41-64`). It runs
  `verify.py --profile compatibility`, which runs `pytest` with service configuration removed.
  The "Required checks" aggregator job depends on it (`ci.yml:173-192`). Branch-protection settings live outside the repository and were not inspected.
- **apple**: the macOS advisory job (`ci.yml:111-134`). It runs the same profile with
  `continue-on-error: true`, so it does not gate merges.
- **services**: runs no HTTP test.

Each test drives the HTTP surface in one of three ways:

- **APP**: real HTTP over a real app. A real `aiohttp.ClientSession` calls the real
  `AlertPathHealthMonitor` server of a started, real `Pipeline`. Only the outer boundaries are
  replaced:
  - the trades HTTP API, by `httpx.MockTransport` (`tests/fakes/trades.py`)
  - Redis, by `fakeredis`
  - PostgreSQL, by file-backed SQLite (`tests/conftest.py:56-80`)
  - Polygon web3, by `FakeEth`
  - the CLOB SDK, monkeypatched to `FakeBaseClobClient` (`tests/fakes/pipeline.py:164-173`)
  - delivery, by `FakeAlertChannel` objects in place of `DiscordChannel`/`TelegramChannel`

  **Caveat:** the collaborators are assembled by hand in `wire_pipeline`
  (`tests/fakes/pipeline.py:230-299`, via `install_components`). The production assembly from
  `Settings` (`pipeline_components.py`) never sits behind an HTTP assertion.
- **ROUTE**: the real HTTP route over stubbed components. A real client calls a real
  `HealthMonitor` server whose component checkers are static stubs (`wire_components`,
  `tests/ingestor/test_health_server.py:31-41`), or whose state is seeded by calling
  `record_event`/`record_acquisition`. This proves the route logic, not the pipeline's behaviour.
- **INTERNAL**: no HTTP at all. The test calls `pipeline.check_readiness()`,
  `health_monitor.evaluate_components()` or reads an attribute. `Pipeline.check_readiness`
  (`pipeline.py:304-312`) **duplicates** the readiness logic of the `/ready` handler
  (`health.py:606-620`). A test that passes through it does not prove what `/ready` returns
  (see §4, break 1).

### 2.2 Story map

| Story | Proving test(s), as `file::test` | Kind | CI | Clean boundary? |
|---|---|---|---|---|
| API-01 | `tests/integration/test_end_to_end.py::TestEndToEndPipelineHarness::test_end_to_end_dry_run_live_endpoint_answers`; `tests/ingestor/test_health_server.py::test_live_endpoint` | APP; ROUTE | compatibility | Yes |
| API-02 | `test_end_to_end.py::…::test_end_to_end_dry_run_ready_endpoint_answers`; `test_health_server.py::test_ready_endpoint_all_up` | APP (asserts only `ready is True`); ROUTE (stubbed checkers) | compatibility | APP yes; ROUTE stubs components |
| API-03 | `test_health_server.py::test_ready_endpoint_database_down`; `tests/test_pipeline_edges.py::test_unreachable_redis_is_reported_down` | ROUTE; INTERNAL | compatibility | **No APP-level test** |
| API-04 | `test_health_server.py::test_ready_endpoint_ingestion_crashed` (only ingestion is down); `tests/ingestor/test_health_edges.py::test_a_failed_ingestion_worker_outranks_a_down_dependency_registered_before_it` (calls the classmethod); `test_end_to_end.py::…::test_end_to_end_worker_crash_causes_pipeline_error_and_unready`, `tests/test_terminal_error_durable.py::TestTerminalErrorDurable::test_failure_persisted_after_worker_exit_and_read_by_health`, `tests/test_pipeline.py::TestWorkerSupervision::test_worker_crash_transitions_pipeline_to_error_and_fails_readiness` | ROUTE; INTERNAL ×4 | compatibility | **No HTTP test of the priority rule.** Break 1 survived. |
| API-05 | `tests/ingestor/test_readiness.py` (function level); `test_pipeline.py::TestReadinessRequiresSuccessfulAcquisition::*` | INTERNAL | compatibility | **No HTTP test** |
| API-06 | `test_health_server.py::test_ready_endpoint_reports_degraded_component_without_failing`, `::test_health_endpoint_reports_degraded_component_with_error`; `test_pipeline.py::TestIngestionComponentTruthfulness::*` | ROUTE; INTERNAL | compatibility | No APP-level test |
| API-07 | `test_health_server.py::test_health_endpoint_quiet_market_period` (monitor seeded directly); `test_pipeline_edges.py::test_polled_trade_arrival_time_reaches_the_health_monitor` (reads an attribute) | ROUTE; INTERNAL | compatibility | **Pipeline → `/health` freshness unproven.** Break 3b survived. |
| API-08 | `test_health_server.py::test_health_endpoint_returns_503_when_component_down`; `tests/ingestor/test_health.py::TestHealthMonitorHTTPEndpoints::test_health_endpoint_unhealthy`; `tests/test_redaction.py::…::test_health_endpoint_reports_failure_without_the_secret` | ROUTE; ROUTE; APP-lite (a real idle pipeline, with a fault injected into `fakeredis.hgetall` through `monkeypatch`) | compatibility | Mostly |
| API-09 | `test_pipeline.py::TestProcessingErrorVisibility::test_pipeline_wires_stats_last_error_into_health_body`; `test_health_server.py::test_health_endpoint_reports_pipeline_last_error`, `::test_health_endpoint_last_error_is_null_without_recorded_errors`; `test_health_edges.py::test_failing_last_error_provider_is_reported_not_raised` | real `Pipeline` monitor over HTTP, but `stats.last_error` is **assigned directly**; ROUTE ×3 | compatibility | Seeded state. Break 2 was caught by exactly one test. |
| API-10 | `tests/detector/test_alert_path.py::test_the_alert_path_object_never_changes_any_health_answer`, `::test_the_pipeline_sets_the_alert_path_on_its_monitor` | ROUTE over the monitor of a real, unstarted `Pipeline` | compatibility | Yes (pipeline not started) |
| API-11 | `test_redaction.py::TestHealthOutputRedaction::test_component_error_with_embedded_dsn_never_reaches_health_output`, `::test_metrics_output_contains_no_secret_after_failing_checks`; `::test_detector_failures_stay_redacted_through_stats_and_health`; `::test_health_endpoint_reports_failure_without_the_secret` | ROUTE; APP-lite (real pipeline, `process_trade` called directly) | compatibility | Yes |
| API-12 | `test_health_server.py::test_metrics_endpoint`; `test_health.py::TestHealthMonitorHTTPEndpoints::test_metrics_endpoint`; `test_end_to_end.py::…::test_end_to_end_dry_run_metrics_endpoint_answers` (status only) | ROUTE; ROUTE; APP | compatibility | Asserts 2 of 14 metric names |
| API-13 | `test_health_server.py::test_prometheus_health_gauge_agrees_with_health_endpoint`, `::test_prometheus_health_gauge_reports_degraded_component`, `::test_metrics_scrape_alone_evaluates_components_for_the_gauge` | ROUTE | compatibility | Yes. The gauge is a process-global `REGISTRY`. |
| API-14 | `test_health_server.py::test_health_routes_only_on_effective_port`, `::test_port_already_in_use_raises_actionable_error`; `test_pipeline_edges.py::test_unbindable_health_port_fails_start_and_closes_built_connections`; `tests/test_main.py::TestMain::test_main_with_health_port_override` (monkeypatches `cli.run_pipeline`); the APP tests bind `settings.health_port` | ROUTE; INTERNAL; CLI with a stubbed app | compatibility | **The chain is split.** No single test runs `--health-port N`, then the real bind, then a `GET` on N. |
| API-15 | none over HTTP. `tests/ingestor/test_trade_poller.py` reads `prometheus_client.REGISTRY` in-process (`:77`). | INTERNAL | compatibility | **Untested over HTTP** |
| API-16 | `test_health_server.py::test_hanging_component_check_is_bounded_and_marked_down`, `::test_probe_with_every_component_hung_stays_inside_one_budget` | INTERNAL (`evaluate_components`) | compatibility | No HTTP test |
| OPS-01 | `test_end_to_end.py::TestEndToEndPipelineHarness::test_end_to_end_dry_run_*` (21 tests sharing one `dry_run_observed` journey); `tests/integration/test_v2_default_journey.py::test_end_to_end_dry_run_pipeline_through_the_default_url` (no HTTP); `test_postgres_journey.py`, `test_v2_default_journey_services.py` (real services, via the `test_redis_contract.py` re-export in the **services** job; no HTTP) | APP; real-service (no HTTP) | compatibility; services | Yes, but the HTTP-observing journey uses the **non-default** v1 trades URL (`tests/fakes/pipeline.py:75`, `https://trades.invalid/trades`) |
| OPS-02 | `test_end_to_end.py::…::test_end_to_end_live_delivery_and_deduplication`; the channel wire format is in `tests/alerter/test_dispatcher.py` (a real `DiscordChannel`/`TelegramChannel` with `httpx.AsyncClient` routed to `FakeWebhookServer`, `:101`) | APP (`FakeAlertChannel`); boundary | compatibility | Yes. The real channels and the real pipeline are never joined in one test. |
| OPS-03 | `test_end_to_end.py::…::test_end_to_end_persistence_failure_does_not_block_delivery`; `test_pipeline.py` (flaky-database test, `:1040-1057`, asserts `stats.last_error` at `:1056`) | APP; INTERNAL | compatibility | **`/health.last_error` is never asserted after a real persistence failure** |
| OPS-04 | `test_end_to_end.py::…::test_end_to_end_worker_crash_causes_pipeline_error_and_unready` (INTERNAL readiness); `test_main.py::TestRunPipelineExitCode::test_exit_code_follows_the_terminal_state` (stand-in pipeline that calls `enter_terminal_state()` itself) | INTERNAL; CLI with a stand-in | compatibility | **No test joins crash → `/ready` 503 → exit 1** |

## 3. Gaps

### 3.1 API stories that no test proves at the HTTP boundary

- **API-04, the priority rule.** No test sends `GET /ready` while the ingestion worker *and* a
  dependency are both down. Break 1 reintroduced the #254 regression inside the handler, and the
  whole suite stayed green.
- **API-05.** Never-connected and stale sources are proven only through `check_readiness`. No
  test checks that `/ready` returns 503 for them.
- **API-07, end to end.** No test reads `/health` freshness from a running pipeline. Break 3b
  removed the acquisition-time sync, and the whole suite stayed green.
- **API-15.** No test scrapes a `polymarket_ingest_*` series over HTTP.
- **API-16.** The bounded budget is never measured through `/ready`.
- **API-03 and API-06 on the real app.** These are proven only on stubbed routes or internally.
- **OPS-03.** The `/health.last_error` half is never asserted.
- **OPS-04.** The crash, the `/ready` answer and the exit code are proven in three disconnected
  pieces.
- **The default trades URL with HTTP observation.** The only APP-level tests run on the v1 client
  over a non-default URL. The default `/v2/trades` journey (`test_v2_default_journey.py`) never
  calls an HTTP route.

### 3.2 Tests tied to no production story

- **The legacy `/ready` path.** `tests/ingestor/test_health.py::TestHealthMonitorHTTPEndpoints::test_ready_endpoint_ready`
  and `::test_ready_endpoint_not_ready` run on a monitor with no component checkers, so they hit
  `_legacy_ready_response` (`health.py:600-604`). Production never takes that branch
  (`pipeline.py:245-249`).
- **Stream-only `/health` verdicts.** `test_health.py::…::test_health_endpoint_healthy` and
  `::test_health_endpoint_unhealthy` set the verdict through `record_event` or
  `set_stream_disconnected` on a monitor without checkers. That is a state the running pipeline
  does not produce on its own.
- **Exact duplicates.** `test_health.py::…::test_live_endpoint` and `::test_metrics_endpoint`
  repeat `test_health_server.py::test_live_endpoint` and `::test_metrics_endpoint` with weaker
  assertions.

### 3.3 Weaknesses of each HTTP test

**`tests/integration/test_end_to_end.py`** (APP; the strongest file):

- **Probes that assert almost nothing:**
  - `…_health_endpoint_lists_components` asserts only `200` and `"components" in body`. It checks
    no component status, freshness, `last_error` or `alert_path`.
  - `…_metrics_endpoint_answers` asserts only `200`.
  - `…_ready_endpoint_answers` asserts only `ready is True`.
- **`/ready` is retried until it passes.** The journey reaches `/ready` only after
  `_get_ready_until_200` has polled it for up to 5 s (`:96-116`). `_await_readiness` (`:79-93`)
  does the same, and its docstring says readiness "truthfully dips" under instrumentation. A
  `/ready` that flaps between 503 and 200 therefore passes.
- **Readiness is mostly checked off the HTTP route.**
  - `…_dry_run_reports_readiness` and the crash test call the internal `check_readiness`.
  - The crash test asserts only `reason is not None` (`:712`).
  - The persistence-failure test never looks at `/health`.
- **Two clocks.** The trades poller runs on `FakeClock(POLL_START)`, a 2026-09 epoch, while
  `HealthMonitor` uses the wall clock. A `/health` probe of this harness therefore reports
  acquisition freshness of about 7.9 million seconds. The weak `/health` assertion hides this.
  Observed with the probe in §4.3.
- **Polling waits.** `run_until` polls every 2 ms for up to 5 s
  (`tests/integration/_journey_harness.py:161-167`). This is bounded, but timing-sensitive under
  load.
- **One fixture, 21 tests.** The 21 dry-run tests share one fixture journey, so a single
  journey failure fails all 21, and their pass count overstates independent evidence.

**`tests/ingestor/test_health_server.py`** (ROUTE):

- **Hard-coded ports.** Fifteen literal ports (`19101`-`19115`) are used. `tests/test_redaction.py`
  uses three more (`19116`-`19118`, at `:564,601,1313,1320`). A parallel run or a busy host collides. The newer tests use
  `port=0` or `unused_tcp_port`.
- **Stubbed component state.** Every `/ready` and `/health` verdict comes from static
  `ComponentStatus` stubs, so the file proves the route's mapping, not real dependency probing.
- **Hung-checker sleeps and a wall-clock bound.** Two tests use `asyncio.sleep(30)` hung checkers
  that are cut off by the 0.09 s per-check budget (`COMPONENT_CHECK_TIMEOUT_SECONDS`,
  `health.py:32`). `test_probe_with_every_component_hung_stays_inside_one_budget`
  asserts `elapsed < 0.5` on real time.
- **Partial assertions.** `test_metrics_endpoint` asserts 2 of 14 metric names.
  `test_health_routes_only_on_effective_port` asserts only `200` per route.

**`tests/ingestor/test_health.py`**: three tests sleep a real `0.2` s (`:392,413,434`). The HTTP
class exercises the legacy path (§3.2).

**`tests/test_pipeline.py::TestProcessingErrorVisibility`**: it assigns
`pipeline.stats.last_error` directly and never runs a failing trade. It does catch a broken
provider wiring (break 2), but not a pipeline that stops recording errors. That case is covered
only internally, at `:1056`.

**`tests/detector/test_alert_path.py`** (`_health`): asserts status codes of the four routes.
These are real and specific. The pipeline is never started.

**`tests/test_redaction.py`** HTTP tests: they make specific negative assertions (the secret is
absent) and one positive assertion (503). `test_health_endpoint_reports_failure_without_the_secret`
uses `monkeypatch.setattr(redis, "hgetall", …)` to inject a fault at the Redis boundary, which
AGENTS.md permits.

**`tests/test_main.py`**: the port-override and exit-code tests replace `cli.run_pipeline` or use
stand-in pipelines. Their assertions are on a settings value or a returned exit code, never on a
bound socket.

**Prometheus state is process-global.** Metrics live in the default `REGISTRY`, so gauge and
counter values carry over between tests. The gauge tests pass because each scrape re-evaluates
the gauge, not because state is isolated. Counter assertions in `test_trade_poller.py` read deltas
from the shared registry.

## 4. Proof by breaking

### 4.1 Method

1. `git checkout -b scratch/break-proof` from `bot/row131-story-coverage-audit` (= `4d8e0c4`).
2. Apply one break and commit it **locally** (`--no-verify`) so the tree is clean.
   `tests/tooling/test_traceability.py` fails on a dirty tree.
3. Run the targeted HTTP tests, then the full suite with the CI `tests` gate's scrubbed
   environment:

   ```bash
   export TMPDIR=/tmp/pit-tmp
   env -u DATABASE_URL -u REDIS_URL -u RUN_SERVICE_TESTS \
     uv run --locked pytest -q -o addopts="" -p no:cacheprovider
   ```

4. Reset to the audit branch before the next break. At the end:
   `git checkout bot/row131-story-coverage-audit && git branch -D scratch/break-proof`.
   The scratch branch was never pushed: `git ls-remote bot | grep -c scratch` printed `0`.

`RUN_SERVICE_TESTS` does not apply to these breaks. The real-service journeys run in the
`services` job, but none of them calls an HTTP route (§0), so they cannot observe a broken route
handler. Local Docker was unavailable ("permission denied … docker.sock"), so they were not run
locally. They do run through `Pipeline` code, so break 2 and break 3b cannot be proven harmless to
them. A grep of both journey files finds no assertion on acquisition time, `/health` or
`last_error`. They assert persisted rows, Redis keys, the boundary and deduplication, none of
which these breaks touch. That conclusion comes from reading the files; the journeys were not
run against the breaks.

**The baseline.** The checkout was a shallow clone (`git rev-parse --is-shallow-repository` →
`true`, 50 commits). Because of that, 31 `test_traceability.py` tests failed on the unmodified
branch with `git show <sha>:… returned non-zero exit status 128`. After
`git fetch --unshallow origin`, that file passed 42/42, and the unmodified full suite gave the baseline receipt at the
end of §4.5.

### 4.2 Break 1 (API-04): `/ready` stops preferring `ingestion_worker_failed`

The break reintroduces the #254 regression only in the HTTP handler.

```diff
--- a/src/polymarket_insider_tracker/ingestor/health.py
+++ b/src/polymarket_insider_tracker/ingestor/health.py
@@ -611,7 +611,10 @@ class HealthMonitor:
         components = await self.evaluate_components()
         comp_summary = self.components_summary(components)
         if not self.all_components_up(components):
-            reason = self.first_failure_reason(components)
+            reason = next(
+                (self._reason_for_component(n) for n, c in components.items() if c.is_down),
+                "unhealthy",
+            )
             return web.json_response(
                 {"ready": False, "reason": reason, "components": comp_summary},
                 status=503,
```

| Run | Result |
|---|---|
| The 9 HTTP-related files (`test_health_server`, `test_health`, `test_health_edges`, `test_readiness`, `test_end_to_end`, `test_pipeline`, `test_alert_path`, `test_terminal_error_durable`, `test_pipeline_edges`) | `199 passed` |
| Full suite (after unshallow) | `5074 passed, 17 skipped` in 237 s. **Nothing failed.** |
| Caller-visible effect: an ad-hoc `GET /ready` script outside the repo, with `database` and `ingestion` both stubbed `down` | broken: `503 {'reason': 'database_unreachable', …}`; fixed: `503 {'reason': 'ingestion_worker_failed', …}` |

**Verdict: the break was not caught.** The tests that name this rule test
`HealthMonitor.first_failure_reason` directly, or the parallel `Pipeline.check_readiness`. Neither
is the code path the orchestrator calls.

### 4.3 Break 3b (API-07): the running pipeline stops passing acquisition time to `/health`

```diff
--- a/src/polymarket_insider_tracker/pipeline.py
+++ b/src/polymarket_insider_tracker/pipeline.py
@@ -280,8 +280,6 @@ class Pipeline:
         # Only a completed fetch proves the source was reached; the request-start
         # timestamp (last_acquisition_at) must never masquerade as acquisition
         # freshness when the request itself failed.
-        if status.last_success_at is not None:
-            self._health_monitor.record_acquisition(status.last_success_at.timestamp())
         if status.last_trade_at is not None:
             self._health_monitor.record_trade_arrival(status.last_trade_at.timestamp())
```

| Run | Result |
|---|---|
| Full suite | `5074 passed, 17 skipped` in 343 s. **Nothing failed.** |
| Caller-visible effect: an ad-hoc script that starts a `wire_pipeline` app, waits for the first successful poll and sends `GET /health` | broken: `last_acquisition_time: None, acquisition_freshness_seconds: None`; fixed: `last_acquisition_time: 1788983720.0` |

**Verdict: the break was not caught.** It removes half of spec 003 US1 AS1 ("identifies the last
acquisition and trade times separately"). Reading `health.py:373-380` also implies that a
quiet market with no trades would mark its stream stale after the 60 s threshold, because
acquisition time is the only other proof of activity. That consequence was not executed. For comparison, break 3 (an early `return` that drops *both* syncs) was caught by
exactly one test: `test_pipeline_edges.py::test_polled_trade_arrival_time_reaches_the_health_monitor`.
It fails on an internal attribute (`health_monitor.last_trade_time`), not on `/health`.

### 4.4 Break 2 (API-09): `/health.last_error` disconnected from the pipeline

```diff
--- a/src/polymarket_insider_tracker/pipeline.py
+++ b/src/polymarket_insider_tracker/pipeline.py
@@ -246,7 +246,7 @@ class Pipeline:
         self._health_monitor.set_component_checker("database", self._check_database)
         self._health_monitor.set_component_checker("redis", self._check_redis)
         self._health_monitor.set_component_checker("ingestion", self._check_ingestion)
-        self._health_monitor.set_last_error_provider(lambda: self._stats.last_error)
+        self._health_monitor.set_last_error_provider(lambda: None)
```

| Run | Result |
|---|---|
| Full suite | `1 failed, 5073 passed, 17 skipped` in 300 s |
| The failing test | `tests/test_pipeline.py::TestProcessingErrorVisibility::test_pipeline_wires_stats_last_error_into_health_body`: `AssertionError: assert None == 'scoring failed for trade t-42'` |

**Verdict: caught, by a single test.** That test seeds `stats.last_error` by assignment.
`test_end_to_end_persistence_failure_does_not_block_delivery` and every other APP journey still
passed, because none of them reads `/health.last_error` after a real failure (OPS-03).

### 4.5 Tautological tests

A test is flagged when it still passed even though its story's behaviour was broken.

| Test | Broken story it still passed |
|---|---|
| `test_health_server.py::test_ready_endpoint_ingestion_crashed` | API-04: only one component is down, so the priority rule is never exercised |
| `test_end_to_end.py::…::test_end_to_end_worker_crash_causes_pipeline_error_and_unready` | API-04 / OPS-04: internal readiness, and only `reason is not None` |
| `test_terminal_error_durable.py::…::test_failure_persisted_after_worker_exit_and_read_by_health` | API-04 at the HTTP boundary: it asserts the reason through `check_readiness`, not `/ready` |
| `test_end_to_end.py::…::test_end_to_end_dry_run_health_endpoint_lists_components` | API-07: only `200` and a `components` key |
| `test_health_server.py::test_health_endpoint_quiet_market_period` | API-07 end to end: it seeds the monitor directly, so it cannot see the pipeline wiring |
| `test_pipeline.py::TestIngestionComponentTruthfulness::test_failed_acquisition_never_reports_acquisition_freshness` | API-07: it asserts acquisition time is absent after failure, so it cannot tell "never recorded" from "correctly withheld" |

**Baseline receipt.** The unmodified full suite on `4d8e0c4`, unshallowed, with `TMPDIR` outside
the checkout and the same command as above: `5074 passed, 17 skipped, 47 warnings in 343.70s`. So
breaks 1 and 3b changed nothing a test observes, and break 2 changed exactly one test.

## 5. Proposal: make the story list the suite

**Shape.** Add `tests/stories/`, with one module per story and the story ID in its name:

- `test_api_04_ready_prefers_ingestion_worker_failed.py`
- `test_ops_01_dry_run_is_inert.py`
- and so on, one per story

Each module holds one scenario per acceptance clause. Each scenario:

- Starts the real `Pipeline` from production assembly (`build_components` with a test `Settings`),
  not the hand-wired `wire_pipeline`. This proves the composition that operators run.
- Puts fakes only at the boundary: `httpx.MockTransport` trades and webhook servers (the existing
  `FakeV2TradesServer` and `FakeWebhookServer`), `fakeredis` (already contract-tested against real
  Redis), file-backed SQLite, `FakeEth`, and the CLOB SDK double.
- Observes only through what the caller sees: `GET` on the bound port, recorded outbound
  webhook/Telegram requests, persisted rows and Redis keys, and the CLI exit code.
- Never calls `check_readiness`, `evaluate_components` or private attributes.

**Shared fixtures.** A single `story_app(settings, *, trades, channels, db)` async fixture would:

- start the app on `port=0`
- drive every component from **one** `FakeClock`, which also removes the two-clock skew in §3.3
- yield a typed client with `ready()`, `health()` and `metrics()` helpers that parse each body
  into a dataclass

Readiness would be awaited with a bounded `until(lambda: …)` used only *before* the
`Act` step, never around an assertion. Add a `test_story_index.py` that fails when a story ID
appears in this file without a `tests/stories/test_<id>_*.py` module, or the reverse. That makes
the story list the suite's table of contents. A real-service variant of each OPS story would run
in the `services` job. The existing `test_redis_contract.py` re-export pattern already does this
for the journeys; it should be replaced by an explicit `stories-services` gate so that selection
does not depend on an import side effect. That gate would also pick up
`test_migration_backfill.py`, which runs in no CI job today (§0).

**CI artifacts.** Keep evidence (JSON bodies, metrics scrapes, request logs) as pytest output and
`--junitxml` written to the runner's temp directory, summarised into `$GITHUB_STEP_SUMMARY`. Do
not add `actions/upload-artifact`: recordings stay off GitHub artifact storage, and a failure is
reproduced by re-running the named story test locally.

**Delete or fold in once the story tests land:**

- `test_health.py::TestHealthMonitorHTTPEndpoints`: the legacy-path and duplicate route tests
  (§3.2). Move the legacy `/ready` branch behind an explicit decision, or delete it.
- Most of `test_health_server.py`'s stubbed-checker route tests, once API-02 to API-08 and
  API-12/13 exist at APP level. Keep the bounded-probe and port-collision cases as boundary tests
  on `port=0`.
- The 21 `test_end_to_end_dry_run_*` single-assertion tests, folded into OPS-01 and API-01/02/07
  scenarios with complete body assertions.
- `test_main.py::TestMain::test_main_with_health_port_override` and `TestRunPipelineExitCode`'s
  stand-in variant, once API-14 and OPS-04 run the real CLI path in-process (`main([...])` with
  boundary fakes) and assert a real bind and a real exit code.
- Keep the function-level tests (`test_readiness.py`, `first_failure_reason`) as fast
  characterization, but stop citing them as story proof.

New story tests need their own specify → plan → tasks approval under the constitution. This
audit proposes them and implements none.
