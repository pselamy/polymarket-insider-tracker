# API and operator story coverage audit

This audit is reconciled to `upstream/main` at `cd47438c85a8d7739da5213f6057184385b723c3`.
It is documentation only. The authoritative clause status and witness configuration are in
`specs/story-matrix.json`; `active` means registered for certification, not a claim that this
revision ran its gates. `blocked` and `gap` are not covered. The table below reproduces each
clause's status and executable witness node IDs from that registry. Every cited witness file was
opened and exists on that main revision. Multiple witnesses may cover different boundaries; consult
the registry's assertion summaries and required configurations before interpreting a clause.

## Current story inventory and witnesses

The scope includes HTTP, acquisition continuity and loss, replay, assessments and dispositions,
delivery, CLI and shutdown, and preservation and registry gates. The actual tests are grouped by
behavior rather than one file per story. `tests/stories/_harness.py` uses production composition;
`docs/testing/story-matrix.md` describes hermetic and real PostgreSQL/Redis configurations and
`tests/stories/_boundaries.py` describes substituted external boundaries. Local fakes do not prove
all real-service failure or timing behavior. The registry uses `active`, `blocked`, and `gap`;
here **registered** means active, not independently certified by this audit.

| Clause | Registry status | Outcome and executable witnesses |
|---|---|---|
| API-01.AC-1 | registered (active) | GET /live answers 200 application/json {"live": true} while the pipeline runs. `tests/stories/test_api_http.py::test_live_answers_while_the_pipeline_runs` (hermetic, services) |
| API-02.AC-1 | registered (active) | After a successful acquisition GET /ready answers 200 with every component up. `tests/stories/test_api_http.py::test_ready_lists_every_component_up_after_a_successful_acquisition` (hermetic, services) |
| API-03.AC-1 | registered (active) | A Redis outage makes /ready 503 with reason redis_unreachable and redis down. `tests/stories/test_api_http.py::test_a_redis_outage_fails_readiness_and_recovery_restores_it` (hermetic, services) |
| API-03.AC-2 | registered (active) | Once the dependency recovers /ready answers 200 again. `tests/stories/test_api_http.py::test_a_redis_outage_fails_readiness_and_recovery_restores_it` (hermetic, services) |
| API-03.AC-3 | registered (active) | With the database and Redis both unreachable, /ready answers 503 database_unreachable with both components down (registration order database, redis, ingestion decides the reason). `tests/stories/test_api_http.py::test_a_database_outage_outranks_a_simultaneous_redis_outage_on_ready` (hermetic, services) |
| API-03.AC-4 | registered (active) | Each dependency outage alone reports its own reason (redis_unreachable, database_unreachable with the database last_error on /health) and full recovery restores /ready 200. `tests/stories/test_api_http.py::test_a_database_outage_outranks_a_simultaneous_redis_outage_on_ready` (hermetic, services) |
| API-04.AC-1 | registered (active) | With a terminal ingestion failure and Redis down, /ready reports ingestion_worker_failed. `tests/stories/test_api_http.py::test_a_failed_ingestion_worker_outranks_a_redis_outage_on_ready` (hermetic, services) |
| API-04.AC-2 | registered (active) | With a terminal ingestion failure and the database unreachable, /ready reports ingestion_worker_failed. `tests/stories/test_pipeline_http.py::test_worker_failure_outranks_unreachable_database_over_http` (hermetic) |
| API-05.AC-1 | registered (active) | A source with no successful acquisition keeps /ready 503 with ingestion down. `tests/stories/test_api_http.py::test_a_source_that_never_answered_is_not_ready` (hermetic, services) |
| API-05.AC-2 | registered (active) | A last success older than the 60 s staleness bound makes /ready 503 with ingestion down. `tests/stories/test_api_http.py::test_a_failing_source_is_degraded_while_fresh_then_down_once_stale` (hermetic, services) |
| API-06.AC-1 | registered (active) | A failing source with a fresh success keeps /ready 200 with ingestion degraded. `tests/stories/test_api_http.py::test_a_failing_source_is_degraded_while_fresh_then_down_once_stale` (hermetic, services) |
| API-06.AC-2 | registered (active) | /health then reports status degraded and the ingestion component's last_error. `tests/stories/test_api_http.py::test_a_failing_source_is_degraded_while_fresh_then_down_once_stale` (hermetic, services) |
| API-07.AC-1 | registered (active) | /health reports last_acquisition_time and last_trade_time and both freshness values separately, on one clock. `tests/stories/test_api_http.py::test_health_separates_acquisition_and_trade_freshness_for_a_quiet_market` (hermetic, services) |
| API-07.AC-2 | registered (active) | A fresh acquisition with a trade older than the staleness threshold stays healthy while the orchestrator probes. `tests/stories/test_api_http.py::test_health_separates_acquisition_and_trade_freshness_for_a_quiet_market` (hermetic, services) |
| API-07.AC-3 | registered (active) | A running pipeline publishes a non-null last_acquisition_time to /health. `tests/stories/test_pipeline_http.py::test_worker_failure_outranks_unreachable_database_over_http` (hermetic) |
| API-08.AC-1 | registered (active) | A down dependency makes /health 503 unhealthy with that component down and its last_error. `tests/stories/test_api_http.py::test_a_redis_outage_fails_readiness_and_recovery_restores_it` (hermetic, services) |
| API-09.AC-1 | registered (active) | /health.last_error is null when nothing failed. `tests/stories/test_api_http.py::test_ready_lists_every_component_up_after_a_successful_acquisition` (hermetic, services) |
| API-09.AC-2 | registered (active) | A real assessment-insert failure appears in /health.last_error. `tests/stories/test_operator_outcomes.py::test_an_assessment_insert_failure_still_delivers_and_surfaces_in_health` (hermetic, services) |
| API-09.AC-3 | registered (active) | A failure to persist the terminal error appears in /health.last_error. `tests/stories/test_pipeline_http.py::test_worker_failure_outranks_unreachable_database_over_http` (hermetic) |
| API-10.AC-1 | registered (active) | /health.alert_path reports unreachable for 0.80 and reachable for 0.40 with the 0.450 ceiling. `tests/stories/test_api_http.py::test_health_reports_whether_the_threshold_can_alert_without_changing_status` (hermetic, services) |
| API-10.AC-2 | registered (active) | The alert path never changes a status code. `tests/stories/test_api_http.py::test_health_reports_whether_the_threshold_can_alert_without_changing_status` (hermetic, services) |
| API-11.AC-1 | registered (active) | No webhook secret, bot token or credential-bearing URL appears in /health or /metrics, even inside a failure. `tests/stories/test_api_http.py::test_health_and_metrics_never_carry_a_credential` (hermetic, services) |
| API-12.AC-1 | registered (active) | GET /metrics answers 200 text/plain with the documented metric families. `tests/stories/test_api_http.py::test_metrics_scrape_serves_prometheus_text_with_health_and_ingest_series` (hermetic, services) |
| API-13.AC-1 | registered (active) | polymarket_health_status is 1 when healthy, even when /health was never called first. `tests/stories/test_api_http.py::test_metrics_scrape_serves_prometheus_text_with_health_and_ingest_series` (hermetic, services) |
| API-13.AC-2 | registered (active) | polymarket_health_status is 0.5 while degraded. `tests/stories/test_api_http.py::test_a_failing_source_is_degraded_while_fresh_then_down_once_stale` (hermetic, services) |
| API-13.AC-3 | registered (active) | polymarket_health_status is 0 while a dependency is down. `tests/stories/test_api_http.py::test_the_health_gauge_reads_zero_while_a_dependency_is_down` (hermetic, services) |
| API-14.AC-1 | registered (active) | Every route answers on the configured port, which is released on stop. `tests/stories/test_api_http.py::test_every_route_answers_on_the_configured_port` (hermetic, services) |
| API-14.AC-2 | registered (active) | An occupied port fails start loudly and leaves nothing bound. `tests/stories/test_api_http.py::test_an_occupied_health_port_fails_start_loudly` (hermetic, services) |
| API-14.AC-3 | registered (active) | The CLI --health-port N serves on N and prints the same effective port. `tests/stories/test_cli_lifecycle.py::test_a_signal_stops_the_running_cli_cleanly_and_releases_its_port` (hermetic, services) |
| API-14.AC-4 | registered (active) | The CLI exits 1 with an actionable message when the port is occupied. `tests/stories/test_cli_lifecycle.py::test_an_occupied_health_port_fails_the_cli_with_an_actionable_error` (hermetic, services) |
| API-15.AC-1 | registered (active) | The polymarket_ingest_* families appear on /metrics. `tests/stories/test_api_http.py::test_metrics_scrape_serves_prometheus_text_with_health_and_ingest_series` (hermetic, services) |
| API-16.AC-1 | registered (active) | A hung Redis probe is answered down ('timed out') within one bounded budget on the real clock. `tests/stories/test_api_http.py::test_a_hung_redis_probe_is_answered_down_within_one_bounded_budget` (hermetic, services) |
| OPS-01.AC-1 | registered (active) | A dry run persists the alerting assessment with delivery_disposition dry_run. `tests/stories/test_operator_outcomes.py::test_a_dry_run_persists_the_alert_assessment_and_delivers_nothing` (hermetic, services) |
| OPS-01.AC-2 | registered (active) | A dry run makes zero Discord/Telegram calls and writes no alert:dedup:* or alert:ambiguous:* keys. `tests/stories/test_operator_outcomes.py::test_a_dry_run_persists_the_alert_assessment_and_delivers_nothing` (hermetic, services) |
| OPS-02.AC-1 | registered (active) | The first qualifying trade reaches every configured channel through the real Discord/Telegram clients. `tests/stories/test_operator_outcomes.py::test_live_alerts_reach_each_channel_once_per_wallet_and_market` (hermetic, services) |
| OPS-02.AC-2 | registered (active) | A repeat for the same wallet and market is suppressed per channel. `tests/stories/test_operator_outcomes.py::test_live_alerts_reach_each_channel_once_per_wallet_and_market` (hermetic, services) |
| OPS-02.AC-3 | registered (active) | A failed channel stays eligible while the delivered channel is suppressed. `tests/stories/test_operator_outcomes.py::test_a_failed_channel_stays_eligible_while_the_delivered_one_is_suppressed` (hermetic, services) |
| OPS-02.AC-4 | registered (active) | An ambiguous delivery (outcome unknown) is held for the ambiguity window and not redelivered. `tests/stories/test_operator_outcomes.py::test_an_ambiguous_delivery_is_held_for_the_window_and_not_redelivered` (hermetic, services) |
| OPS-03.AC-1 | registered (active) | An assessment-insert failure at the real database does not block delivery. `tests/stories/test_operator_outcomes.py::test_an_assessment_insert_failure_still_delivers_and_surfaces_in_health` (hermetic, services) |
| OPS-03.AC-2 | registered (active) | The insert failure is visible in /health.last_error. `tests/stories/test_operator_outcomes.py::test_an_assessment_insert_failure_still_delivers_and_surfaces_in_health` (hermetic, services) |
| OPS-03.AC-3 | registered (active) | Wallet and funding persistence failures are warnings only (never /health.last_error). `tests/stories/test_operator_outcomes.py::test_wallet_and_funding_persistence_failures_are_warnings_only` (hermetic, services) |
| OPS-04.AC-1 | registered (active) | A terminal ingestion failure makes /ready 503 ingestion_worker_failed. `tests/stories/test_api_http.py::test_a_failed_ingestion_worker_outranks_a_redis_outage_on_ready` (hermetic, services) |
| OPS-04.AC-2 | registered (active) | The CLI then exits 1 promptly (SC-002: within 5 s of the failure). `tests/stories/test_cli_lifecycle.py::test_a_terminal_ingestion_failure_exits_one_promptly` (hermetic, services) |
| PIPE-01.AC-1 | registered (active) | After an acquisition cycle the boundary checkpoint is in Redis under the official v2 namespace with the configured coverage. `tests/stories/test_pipeline_continuity.py::test_the_complete_through_boundary_is_durable_in_redis` (hermetic, services) |
| PIPE-01.AC-2 | registered (active) | The checkpoint survives the pipeline stopping and never regresses. `tests/stories/test_pipeline_continuity.py::test_the_complete_through_boundary_is_durable_in_redis` (hermetic, services) |
| PIPE-02.AC-1 | registered (active) | A restarted pipeline resumes from the boundary and never re-assesses a replayed trade. `tests/stories/test_pipeline_continuity.py::test_a_restart_resumes_the_boundary_and_never_reassesses_a_replayed_trade` (hermetic, services); `tests/integration/test_v2_default_journey_services.py::test_v2_default_restart_resumes_the_boundary_and_deduplicates_replay` (services) |
| PIPE-02.AC-2 | registered (active) | A restart within the horizon records no loss event. `tests/stories/test_pipeline_continuity.py::test_a_restart_resumes_the_boundary_and_never_reassesses_a_replayed_trade` (hermetic, services) |
| PIPE-03.AC-1 | registered (active) | A restart beyond the recovery horizon records a durable restart-beyond-horizon loss event. `tests/stories/test_pipeline_continuity.py::test_a_restart_beyond_the_horizon_records_a_durable_loss_event` (hermetic, services) |
| PIPE-03.AC-2 | registered (active) | The loss is counted on /metrics by reason. `tests/stories/test_pipeline_continuity.py::test_a_restart_beyond_the_horizon_records_a_durable_loss_event` (hermetic, services) |
| PIPE-03.AC-3 | registered (active) | An unprovable page enters possible-data-loss with a frozen boundary, visible as degraded. `tests/stories/test_pipeline_continuity.py::test_an_unprovable_page_freezes_the_boundary_and_is_visible_as_degraded` (hermetic, services) |
| ASSESS-01.AC-1 | registered (active) | A volume-less niche trade scores 0.120 (0.200 x 0.35 + 0.200 x 0.25), is stored below_threshold and is never delivered. `tests/stories/test_operator_outcomes.py::test_a_below_threshold_assessment_is_stored_and_never_delivered` (hermetic, services) |
| ASSESS-02.AC-1 | registered (active) | A $3250 trade against $10,000 stamped volume scores 0.450 from size confidence 0.750, threshold recorded 0.400. `tests/stories/test_operator_outcomes.py::test_a_dry_run_persists_the_alert_assessment_and_delivers_nothing` (hermetic, services); `tests/integration/test_end_to_end.py::TestEndToEndPipelineHarness::test_end_to_end_dry_run_score_is_consistent_across_stages` (hermetic); `tests/integration/test_end_to_end.py::TestEndToEndPipelineHarness::test_end_to_end_dry_run_confidence_is_consistent_across_stages` (hermetic); `tests/integration/test_end_to_end.py::TestEndToEndPipelineHarness::test_end_to_end_dry_run_volume_state_is_consistent_across_stages` (hermetic) |
| ASSESS-03.AC-1 | registered (active) | A delivered alert is stored with disposition delivered and per-channel delivered. `tests/stories/test_operator_outcomes.py::test_live_alerts_reach_each_channel_once_per_wallet_and_market` (hermetic, services) |
| ASSESS-03.AC-2 | registered (active) | A suppressed repeat is stored with disposition duplicate. `tests/stories/test_operator_outcomes.py::test_live_alerts_reach_each_channel_once_per_wallet_and_market` (hermetic, services) |
| ASSESS-03.AC-3 | registered (active) | A partly failed delivery is stored partial_failure with the failed channel named. `tests/stories/test_operator_outcomes.py::test_a_failed_channel_stays_eligible_while_the_delivered_one_is_suppressed` (hermetic, services) |
| ASSESS-04.AC-1 | registered (active) | The stored row records fresh_wallet_confidence 0.700 while the score uses the size group only. `tests/stories/test_operator_outcomes.py::test_a_dry_run_persists_the_alert_assessment_and_delivers_nothing` (hermetic, services) |
| CLI-01.AC-1 | registered (active) | SIGTERM and SIGINT stop a ready process with exit code 0. `tests/stories/test_cli_lifecycle.py::test_a_signal_stops_the_running_cli_cleanly_and_releases_its_port` (hermetic, services) |
| CLI-01.AC-2 | registered (active) | The health socket is released when the process exits. `tests/stories/test_cli_lifecycle.py::test_a_signal_stops_the_running_cli_cleanly_and_releases_its_port` (hermetic, services) |
| CLI-01.AC-3 | registered (active) | The real process reaches readiness on its dependencies before the signal. `tests/stories/test_cli_lifecycle.py::test_a_signal_stops_the_running_cli_cleanly_and_releases_its_port` (hermetic, services) |
| CLI-01.AC-4 | registered (active) | SIGTERM or SIGINT delivered while the pipeline is still starting (before the health server binds) is honoured once start completes: never ready, shutdown logged, exit 0, port released. `tests/stories/test_cli_lifecycle.py::test_a_signal_during_startup_stops_the_cli_cleanly_once_start_completes` (hermetic, services) |
| CLI-02.AC-1 | registered (active) | A terminal ingestion failure is exit code 1. `tests/stories/test_cli_lifecycle.py::test_a_terminal_ingestion_failure_exits_one_promptly` (hermetic, services); `tests/test_main.py::TestRunPipelineExitCode::test_exit_code_follows_the_terminal_state` (hermetic) |
| CLI-03.AC-1 | registered (active) | Recoverable per-trade errors are visible in /health yet SIGTERM still exits 0. `tests/stories/test_cli_lifecycle.py::test_recoverable_processing_errors_do_not_fail_a_graceful_shutdown` (hermetic, services) |
| CLI-04.AC-1 | registered (active) | A stop that overruns the shutdown timeout is abandoned and exits 1 within the bound. `tests/stories/test_cli_lifecycle.py::test_a_stop_that_overruns_the_shutdown_timeout_exits_one_within_the_bound` (hermetic, services); `tests/test_main.py::TestRunPipelineShutdownTimeout::test_hanging_pipeline_stop_is_bounded_and_exits_error` (hermetic) |
| CLI-05.AC-1 | registered (active) | An occupied health port is exit 1 naming the port. `tests/stories/test_cli_lifecycle.py::test_an_occupied_health_port_fails_the_cli_with_an_actionable_error` (hermetic, services) |
| CLI-06.AC-1 | registered (active) | An out-of-range --health-port is configuration exit 2 with the reason. `tests/stories/test_cli_lifecycle.py::test_an_out_of_range_health_port_is_a_configuration_error` (hermetic, services) |
| PRES-01.AC-1 | registered (active) | Component probes run simultaneously (deterministic barrier). `tests/ingestor/test_health_server.py::test_component_checks_run_concurrently` (hermetic) |
| PRES-01.AC-2 | registered (active) | Both detectors evaluate a trade concurrently (deterministic barrier). `tests/test_pipeline.py::TestOnTrade::test_on_trade_runs_detectors_in_parallel` (hermetic) |
| PRES-01.AC-3 | registered (active) | A metrics scrape alone evaluates the components for the gauge. `tests/ingestor/test_health_server.py::test_metrics_scrape_alone_evaluates_components_for_the_gauge` (hermetic) |
| GATE-01.AC-1 | registered (active) | Every story and clause ID is well formed and every source story (API-01..16, OPS-01..04) and OPEN item is registered. `tests/stories/test_story_index.py::test_the_matrix_registers_every_source_story_and_open_item` (hermetic, services) |
| GATE-01.AC-2 | registered (active) | Every FR/NFR in docs/requirements/REQUIREMENTS.md is reconciled to stories or an explicit out-of-scope reason, nothing else, and every story->requirement edge is mirrored by a requirement->story edge and vice versa. `tests/stories/test_story_index.py::test_every_requirement_is_reconciled_both_ways` (hermetic, services); `tests/stories/test_story_index.py::test_a_one_way_requirement_edge_fails_reconciliation` (hermetic, services) |
| GATE-01.AC-3 | registered (active) | Every witness names a collected test and every story test binds only registered clauses. `tests/stories/test_story_index.py::test_witnesses_and_markers_agree_with_the_collected_story_tests` (hermetic, services) |
| GATE-01.AC-4 | registered (active) | Certification fails on a skip, an xfail, a failure, an orphan, an unknown clause, an unexecuted service configuration, an empty test (no reachable assert or pytest.raises/raises call in a top-level test or a Test* method), or a blocked clause without an owner. `tests/stories/test_story_index.py::test_certification_fails_closed_on_every_forbidden_result` (hermetic, services); `tests/stories/test_story_index.py::test_certification_rejects_hermetic_results_offered_as_service_evidence` (hermetic, services); `tests/stories/test_story_index.py::test_certification_rejects_an_empty_story_test_and_an_ownerless_blocked_clause` (hermetic, services); `tests/stories/test_story_index.py::test_only_a_reachable_assertion_makes_a_story_test_non_empty` (hermetic, services) |
| GATE-01.AC-5 | registered (active) | The current registry certifies cleanly from synthetic passing results and reports every blocked clause. `tests/stories/test_story_index.py::test_a_fully_passing_run_certifies_and_reports_blocked_clauses` (hermetic, services) |
| GATE-01.AC-6 | registered (active) | Certification compares executed JUnit cases with an independent, unfiltered collect-only inventory of full parameterized node IDs: every collected case of every witness must execute and pass (executed == collected). `tests/stories/test_story_index.py::test_every_collected_parameter_case_must_execute_and_pass` (hermetic, services); `tests/stories/test_story_index.py::test_a_failed_parameter_case_is_not_hidden_by_a_passing_sibling` (hermetic, services) |
| GATE-01.AC-7 | registered (active) | A PYTEST_ADDOPTS that selects, deselects, stops early or reshapes collection (e.g. -k 'not sigint') fails story_gate.py before any run, and PYTEST_ADDOPTS/PYTEST_PLUGINS are never inherited by its pytest children. `tests/tooling/test_story_gate.py::test_a_selecting_pytest_addopts_fails_the_gate_before_any_run` (hermetic, services); `tests/tooling/test_story_gate.py::test_a_non_selecting_pytest_addopts_is_allowed_but_never_inherited` (hermetic, services); `tests/tooling/test_story_gate.py::test_the_collection_inventory_keeps_full_parameterized_node_ids` (hermetic, services) |
| OPEN-01.AC-1 | blocked | README 'Status' (lifecycle state, duplicate/invalid counts, recent loss events) maps to an operator surface. No witness registered |
| OPEN-02.AC-1 | blocked | EA-52 names top-level ingestion/trades; the body serves components.ingestion and streams.trades. No witness registered |
| OPEN-03.AC-1 | blocked | README documents {"ready": true}; production also returns components. No witness registered |
| OPEN-04.AC-1 | blocked | With default configuration a qualifying trade can produce an alert (0.80 threshold vs 0.450 ceiling). No witness registered |
| OPEN-05.AC-1 | blocked | The health server's all-interface unauthenticated bind is decided and documented. No witness registered |
| OPEN-06.AC-1 | blocked | README acquisition page size, depth and rate figures describe the default /v2/trades client. No witness registered |
| OPEN-07.AC-1 | blocked | README and code agree on custom URL client selection. No witness registered |
| OPEN-08.AC-1 | blocked | The notification-data disclosure is decided and documented. No witness registered |
| OPEN-09.AC-1 | blocked | The default Adminer and health-server ports do not collide. No witness registered |

The registry still lists nine blocked clauses, OPEN-01 through OPEN-09, including the EA-52
correction, readiness body, default threshold, bind authentication, v2 acquisition figures, custom
URL selection, notification disclosure, and default port collision. Registry status is not a current assessment of each underlying documentation gap: `/ready` already documents components (`README.md:187`), and the default port collision is resolved (`docs/requirements/EXPOSED-API.md` EA-U6, `tests/test_default_ports.py`). PIT-DEC-017 and PIT-DEC-018 decide the documentation approach; #280 tracks registry reconciliation. Owners and target dates are
recorded in `specs/story-matrix.json`; see also `docs/requirements/REQUIREMENTS.md` and the appended
correction in `docs/requirements/EXPOSED-API.md`. API-08 describes a down dependency; it is not an
exhaustive explanation of unhealthy status, which also includes stream state
(`src/polymarket_insider_tracker/ingestor/health.py`, `tests/ingestor/test_health.py`). API-14
includes printed configuration matching the effective port. OPS-03 distinguishes assessment-insert
errors from wallet and funding persistence warnings. OPS-02 separates successful delivery,
deduplication, failed-channel eligibility, and the ambiguity window in its four clauses above.

Since the earlier audit, `tests/stories/test_pipeline_http.py` uses `FakeV2TradesServer`, and the
possible-data-loss story substitutes an available database checker (`tests/stories/_harness.py` and
`tests/stories/test_pipeline_continuity.py`). That story does not prove a real database probe.

## Current gate and evidence limits

The `stories` and `services-stories` gates are specified in `scripts/_verify_policy.py` and run by
`scripts/story_gate.py`; `docs/testing/story-matrix.md` explains independent collection, JUnit
execution certification, skip/xfail rejection, configuration checks and blocked reporting. The
service configuration fails closed when prerequisites are missing and uses disposable PostgreSQL
and Redis. `tests/stories/test_pipeline_http.py` and `tests/stories/test_api_http.py` provide
HTTP scenarios; the matrix specifies which scenarios require each configuration. Unlike the older
six Redis-contract re-exports, these story witnesses include HTTP. The re-exports in
`tests/integration/test_redis_contract.py` include cleanup and expiry checks as well as journeys;
they are not six full end-to-end HTTP journeys. Registry membership and collected IDs alone do not
prove semantic adequacy: assertion bindings and failure sensitivity still need review.

Dry-run safety specifically requires no delivery-state writes as well as no sends. The closed G-018
record in `specs/audit/gap-register.md`, channel-scoped `tests/alerter/test_deduplication.py`, and
`tests/integration/test_end_to_end.py` provide that narrower evidence; dry run alone does not establish
shared-state isolation. Tests use controlled boundaries, and no real notification is authorized by
this audit.

## Historical proof by breaking

The original audit reported experiments on `4d8e0c4`, not on the current main tree. Its command
was `env -u DATABASE_URL -u REDIS_URL -u RUN_SERVICE_TESTS uv run --locked pytest -q -o addopts="" -p no:cacheprovider`.
The unmodified locally run, service-scrubbed suite was reported as 5074 passed and 17 skipped.
Removing HTTP readiness priority and removing acquisition-time synchronization each reportedly
left that same locally run suite at 5074 passed, 17 skipped. Disconnecting the error provider
reportedly produced 1 failure, 5073 passed and 17 skipped. The service tests were not run against
these mutations. The ad-hoc scripts and raw outputs were not retained, so their caller-visible
results are reported observations, not independently reproducible receipts in this document.
These historical results do not establish current mutation sensitivity; the current registry maps
API-04, API-07 and API-09 to newer witnesses above.

## Conditional suite shape and preservation

The accepted cross-project approach sections 3–4 is a conditional target, not a claim of completed
implementation. Phase 1 is additive with **zero test deletions**. Keep the existing registry and
reconcile it against approved source requirements; require reviewed clause-to-assertion bindings,
representative red-before-green faults and execution in every required configuration. Unresolved
owner decisions remain visibly blocked. The existing gate has useful collection and execution
checks; registry membership, a filename, or a passing test body alone cannot establish that every
clause is actually asserted.

Expand real-service HTTP scenarios where necessary for startup and schema readiness, dependency
failure and recovery, readiness priority, health errors and acquisition timestamps, and metrics.
Fail closed on unavailable PostgreSQL or Redis and report collected and executed counts. Preserve
controlled clocks and barriers *and* bounded real-clock and subprocess cases for SIGTERM/SIGINT,
socket release, shutdown timeout, and terminal versus nonterminal exit codes. Preserve the
simultaneous component checks and scrape-before-health witnesses in
`tests/ingestor/test_health_server.py`, server start/stop and idempotent-start behavior in
`tests/ingestor/test_health.py`, and both exit-code outcomes in `tests/test_main.py`.

Before any later retirement, publish an N:M assertion and behavior ledger covering positive and
negative controls, lifecycle, transport, concurrency and evidence behavior. Name each executable
replacement, configuration, CI gate and fault sensitivity, or explain verified redundancy; require
non-skipped passing execution on main. In particular, inventory every dry-run cross-stage assertion
in `tests/integration/test_end_to_end.py`, including scoring, persisted evidence, volume,
confidence, wallet age and rendered alert content. Neither OPS-01 nor health stories alone replace
that evidence. No deletion is proposed here.

The target failure-diagnostics contract requires a durable expected-run record before services
start, unbuffered streaming capture, an external-to-pytest redacting collector with verified
readback and short retention, and an independent parallel watchdog **not** gated on completion of
the services job. Missing or incomplete artifacts, or a timed-out receipt, must fail closed as
`PARTIAL_DIAGNOSTICS` or `MISSING_DIAGNOSTICS`. Abrupt runner loss can truncate logs or lose local
state. The currently documented JUnit failure upload in `docs/testing/story-matrix.md` is narrower;
this audit does not claim the watchdog or full diagnostics contract has been implemented or verified.

## Review response (Codex adversarial brief)

| Finding | Change |
|---|---|
| 1 | `docs/testing/story-coverage.md` — Current story inventory and witnesses: added all registered pipeline, assessment, CLI and lifecycle clauses. |
| 2 | `docs/testing/story-coverage.md` — Current story inventory and witnesses: split OPS-02 into four registered clauses and witnesses. |
| 3 | `docs/testing/story-coverage.md` — Conditional suite shape and preservation: retained dry-run cross-stage evidence and required a pre-deletion ledger. |
| 4 | `docs/testing/story-coverage.md` — Current gate and evidence limits; Conditional suite shape and preservation: identify current real-service HTTP witnesses and remaining target failure scenarios. |
| 5 | `docs/testing/story-coverage.md` — Historical proof by breaking; Current gate and evidence limits: scoped experiments to the service-scrubbed run, disclosed missing receipts and qualified re-exports. |
| 6 | `docs/testing/story-coverage.md` — Current story inventory and witnesses: corrected OPS-03, API-08 and API-14 and recorded OPEN-06–09 alongside OPEN-01–05. |
| 7 | `docs/testing/story-coverage.md` — Conditional suite shape and preservation: preserve lifecycle, concurrency, scrape and exit witnesses; require an assertion-level ledger. |
| 8 | `docs/testing/story-coverage.md` — Conditional suite shape and preservation: retain real-clock and subprocess witnesses alongside deterministic timing. |
| 9 | `docs/testing/story-coverage.md` — Current gate and evidence limits; Conditional suite shape and preservation: require executed scenario certification and failure-surviving, fail-closed diagnostics. |
