# Recording journeys

This is a plan, not a set of recordings. Each numbered scene maps a story to what
the viewer should see. Witness IDs name existing tests in the
[story matrix](../../specs/story-matrix.json); the future script will drive those
tests or their scenarios. Some witnesses need services, so they cannot all run in
the hermetic configuration. The scene order is a proposed edit order, not a claim
that the tests share state.

Signals are research evidence, not proof of wrongdoing or trading advice.
The harness replaces external boundaries; alert scenes use fake destinations.
See the [story harness](../testing/story-matrix.md) for its scope.

## Journey 1: Install and first run

### Scene 1.1: Know which surface README 'Status' means

Story: `OPEN-01`.

The viewer sees: README identifies ingestion status as the Python snapshot, not top-level health fields.

Witness tests:

- `tests/stories/test_open_docs.py::test_open_01`

### Scene 1.2: Run the quick start without a port collision

Story: `OPEN-09`.

The viewer sees: this scene is planned but blocked. See the reasons below.

Witness tests: none in the matrix yet.

### Scene 1.3: Stop the tracker cleanly with a signal

Story: `CLI-01`.

The viewer sees: SIGTERM and SIGINT stop a ready process with exit code 0. The health socket is released when the process exits. The real process reaches readiness on its dependencies before the signal. SIGTERM or SIGINT delivered while the pipeline is still starting (before the health server binds) is honoured once start completes: never ready, shutdown logged, exit 0, port released.

Witness tests:

- `tests/stories/test_cli_lifecycle.py::test_a_signal_stops_the_running_cli_cleanly_and_releases_its_port`
- `tests/stories/test_cli_lifecycle.py::test_a_signal_during_startup_stops_the_cli_cleanly_once_start_completes`

### Scene 1.4: Trust the story registry only from executed evidence

Story: `GATE-01`.

The viewer sees: Every story and clause ID is well formed and every source story (API-01..16, OPS-01..04) and OPEN item is registered. Every FR/NFR in docs/requirements/REQUIREMENTS.md is reconciled to stories or an explicit out-of-scope reason, nothing else, and every story->requirement edge is mirrored by a requirement->story edge and vice versa. Every witness names a collected test and every story test binds only registered clauses. Certification fails on a skip, an xfail, a failure, an orphan, an unknown clause, an unexecuted service configuration, an empty test (no reachable assert or pytest.raises/raises call in a top-level test or a Test\* method), or a blocked clause without an owner. The current registry certifies cleanly from synthetic passing results and reports every blocked clause. Certification compares executed JUnit cases with an independent, unfiltered collect-only inventory of full parameterized node IDs: every collected case of every witness must execute and pass (executed == collected). A PYTEST_ADDOPTS that selects, deselects, stops early or reshapes collection (e.g. -k 'not sigint') fails story_gate.py before any run, and PYTEST_ADDOPTS/PYTEST_PLUGINS are never inherited by its pytest children.

Witness tests:

- `tests/stories/test_story_index.py::test_the_matrix_registers_every_source_story_and_open_item`
- `tests/stories/test_story_index.py::test_every_requirement_is_reconciled_both_ways`
- `tests/stories/test_story_index.py::test_a_one_way_requirement_edge_fails_reconciliation`
- `tests/stories/test_story_index.py::test_witnesses_and_markers_agree_with_the_collected_story_tests`
- `tests/stories/test_story_index.py::test_certification_fails_closed_on_every_forbidden_result`
- `tests/stories/test_story_index.py::test_certification_rejects_hermetic_results_offered_as_service_evidence`
- `tests/stories/test_story_index.py::test_certification_rejects_an_empty_story_test_and_an_ownerless_blocked_clause`
- `tests/stories/test_story_index.py::test_only_a_reachable_assertion_makes_a_story_test_non_empty`
- `tests/stories/test_story_index.py::test_a_fully_passing_run_certifies_and_reports_blocked_clauses`
- `tests/stories/test_story_index.py::test_every_collected_parameter_case_must_execute_and_pass`
- `tests/stories/test_story_index.py::test_a_failed_parameter_case_is_not_hidden_by_a_passing_sibling`
- `tests/tooling/test_story_gate.py::test_a_selecting_pytest_addopts_fails_the_gate_before_any_run`
- `tests/tooling/test_story_gate.py::test_a_non_selecting_pytest_addopts_is_allowed_but_never_inherited`
- `tests/tooling/test_story_gate.py::test_the_collection_inventory_keeps_full_parameterized_node_ids`

## Journey 2: Configuration and command line

### Scene 2.1: Catch configuration mistakes before running

Story: `CLI-06`.

The viewer sees: An out-of-range --health-port is configuration exit 2 with the reason.

Witness tests:

- `tests/stories/test_cli_lifecycle.py::test_an_out_of_range_health_port_is_a_configuration_error`

### Scene 2.2: Learn why the tracker could not start

Story: `CLI-05`.

The viewer sees: An occupied health port is exit 1 naming the port.

Witness tests:

- `tests/stories/test_cli_lifecycle.py::test_an_occupied_health_port_fails_the_cli_with_an_actionable_error`

### Scene 2.3: Move the health server with --health-port / HEALTH_PORT

Story: `API-14`.

The viewer sees: Every route answers on the configured port, which is released on stop. An occupied port fails start loudly and leaves nothing bound. The CLI --health-port N serves on N and prints the same effective port. The CLI exits 1 with an actionable message when the port is occupied.

Witness tests:

- `tests/stories/test_api_http.py::test_every_route_answers_on_the_configured_port`
- `tests/stories/test_api_http.py::test_an_occupied_health_port_fails_start_loudly`
- `tests/stories/test_cli_lifecycle.py::test_a_signal_stops_the_running_cli_cleanly_and_releases_its_port`
- `tests/stories/test_cli_lifecycle.py::test_an_occupied_health_port_fails_the_cli_with_an_actionable_error`

### Scene 2.4: Get an alert on default configuration

Story: `OPEN-04`.

The viewer sees: this scene is planned but blocked. See the reasons below.

Witness tests: none in the matrix yet.

### Scene 2.5: Know who may read the health server

Story: `OPEN-05`.

The viewer sees: this scene is planned but blocked. See the reasons below.

Witness tests: none in the matrix yet.

### Scene 2.6: Read acquisition figures that match the default v2 client

Story: `OPEN-06`.

The viewer sees: this scene is planned but blocked. See the reasons below.

Witness tests: none in the matrix yet.

### Scene 2.7: Know which client a custom trades URL gets

Story: `OPEN-07`.

The viewer sees: this scene is planned but blocked. See the reasons below.

Witness tests: none in the matrix yet.

### Scene 2.8: Know what data is sent to Discord/Telegram

Story: `OPEN-08`.

The viewer sees: this scene is planned but blocked. See the reasons below.

Witness tests: none in the matrix yet.

### Scene 2.9: Bound shutdown time

Story: `CLI-04`.

The viewer sees: A stop that overruns the shutdown timeout is abandoned and exits 1 within the bound.

Witness tests:

- `tests/stories/test_cli_lifecycle.py::test_a_stop_that_overruns_the_shutdown_timeout_exits_one_within_the_bound`
- `tests/test_main.py::TestRunPipelineShutdownTimeout::test_hanging_pipeline_stop_is_bounded_and_exits_error`

## Journey 3: Health and metrics API

### Scene 3.1: Know the process is alive

Story: `API-01`.

The viewer sees: GET /live answers 200 application/json {"live": true} while the pipeline runs.

Witness tests:

- `tests/stories/test_api_http.py::test_live_answers_while_the_pipeline_runs`

### Scene 3.2: Route work only to a ready monitor

Story: `API-02`.

The viewer sees: After a successful acquisition GET /ready answers 200 with every component up.

Witness tests:

- `tests/stories/test_api_http.py::test_ready_lists_every_component_up_after_a_successful_acquisition`

### Scene 3.3: Read /health fields where EXPOSED-API says they are

Story: `OPEN-02`.

The viewer sees: EA-52 identifies ingestion and trades under components and streams, matching /health.

Witness tests:

- `tests/stories/test_open_docs.py::test_open_02`
- `tests/stories/test_api_http.py::test_health_nests_ingestion_and_trades`

### Scene 3.4: Read the documented /ready success body

Story: `OPEN-03`.

The viewer sees: README documents the components in the /ready success response.

Witness tests:

- `tests/stories/test_open_docs.py::test_open_03`
- `tests/stories/test_api_http.py::test_ready_lists_every_component_up_after_a_successful_acquisition`

### Scene 3.5: Tell a quiet market apart from a dead source

Story: `API-07`.

The viewer sees: /health reports last_acquisition_time and last_trade_time and both freshness values separately, on one clock. A fresh acquisition with a trade older than the staleness threshold stays healthy while the orchestrator probes. A running pipeline publishes a non-null last_acquisition_time to /health.

Witness tests:

- `tests/stories/test_api_http.py::test_health_separates_acquisition_and_trade_freshness_for_a_quiet_market`
- `tests/stories/test_pipeline_http.py::test_worker_failure_outranks_unreachable_database_over_http`

### Scene 3.6: Know whether the configured threshold can ever alert

Story: `API-10`.

The viewer sees: /health.alert_path reports unreachable for 0.80 and reachable for 0.40 with the 0.450 ceiling. The alert path never changes a status code.

Witness tests:

- `tests/stories/test_api_http.py::test_health_reports_whether_the_threshold_can_alert_without_changing_status`

### Scene 3.7: Never leak credentials through health output

Story: `API-11`.

The viewer sees: No webhook secret, bot token or credential-bearing URL appears in /health or /metrics, even inside a failure.

Witness tests:

- `tests/stories/test_api_http.py::test_health_and_metrics_never_carry_a_credential`

### Scene 3.8: Scrape Prometheus metrics

Story: `API-12`.

The viewer sees: GET /metrics answers 200 text/plain with the documented metric families.

Witness tests:

- `tests/stories/test_api_http.py::test_metrics_scrape_serves_prometheus_text_with_health_and_ingest_series`

### Scene 3.9: Get a health gauge that matches /health

Story: `API-13`.

The viewer sees: polymarket_health_status is 1 when healthy, even when /health was never called first. polymarket_health_status is 0.5 while degraded. polymarket_health_status is 0 while a dependency is down.

Witness tests:

- `tests/stories/test_api_http.py::test_metrics_scrape_serves_prometheus_text_with_health_and_ingest_series`
- `tests/stories/test_api_http.py::test_a_failing_source_is_degraded_while_fresh_then_down_once_stale`
- `tests/stories/test_api_http.py::test_the_health_gauge_reads_zero_while_a_dependency_is_down`

### Scene 3.10: Watch ingestion through /metrics

Story: `API-15`.

The viewer sees: The polymarket_ingest\_\* families appear on /metrics.

Witness tests:

- `tests/stories/test_api_http.py::test_metrics_scrape_serves_prometheus_text_with_health_and_ingest_series`

### Scene 3.11: Keep concurrency barriers proven

Story: `PRES-01`.

The viewer sees: Component probes run simultaneously (deterministic barrier). Both detectors evaluate a trade concurrently (deterministic barrier). A metrics scrape alone evaluates the components for the gauge.

Witness tests:

- `tests/ingestor/test_health_server.py::test_component_checks_run_concurrently`
- `tests/test_pipeline.py::TestOnTrade::test_on_trade_runs_detectors_in_parallel`
- `tests/ingestor/test_health_server.py::test_metrics_scrape_alone_evaluates_components_for_the_gauge`

## Journey 4: Ingest to alert

### Scene 4.1: Keep a durable complete-through boundary

Story: `PIPE-01`.

The viewer sees: After an acquisition cycle the boundary checkpoint is in Redis under the official v2 namespace with the configured coverage. The checkpoint survives the pipeline stopping and never regresses.

Witness tests:

- `tests/stories/test_pipeline_continuity.py::test_the_complete_through_boundary_is_durable_in_redis`

### Scene 4.2: Keep a below-threshold assessment for research without alerting

Story: `ASSESS-01`.

The viewer sees: A volume-less niche trade scores 0.120 (0.200 x 0.35 + 0.200 x 0.25), is stored below_threshold and is never delivered.

Witness tests:

- `tests/stories/test_operator_outcomes.py::test_a_below_threshold_assessment_is_stored_and_never_delivered`

### Scene 4.3: Score a stamped-volume trade explainably

Story: `ASSESS-02`.

The viewer sees: A $3250 trade against $10,000 stamped volume scores 0.450 from size confidence 0.750, threshold recorded 0.400.

Witness tests:

- `tests/stories/test_operator_outcomes.py::test_a_dry_run_persists_the_alert_assessment_and_delivers_nothing`
- `tests/integration/test_end_to_end.py::TestEndToEndPipelineHarness::test_end_to_end_dry_run_score_is_consistent_across_stages`
- `tests/integration/test_end_to_end.py::TestEndToEndPipelineHarness::test_end_to_end_dry_run_confidence_is_consistent_across_stages`
- `tests/integration/test_end_to_end.py::TestEndToEndPipelineHarness::test_end_to_end_dry_run_volume_state_is_consistent_across_stages`

### Scene 4.4: Keep the raw fresh-wallet evidence without scoring it (pre-T027)

Story: `ASSESS-04`.

The viewer sees: The stored row records fresh_wallet_confidence 0.700 while the score uses the size group only.

Witness tests:

- `tests/stories/test_operator_outcomes.py::test_a_dry_run_persists_the_alert_assessment_and_delivers_nothing`

### Scene 4.5: Rehearse with --dry-run safely

Story: `OPS-01`.

The viewer sees: A dry run persists the alerting assessment with delivery_disposition dry_run. A dry run makes zero Discord/Telegram calls and writes no alert:dedup:\* or alert:ambiguous:\* keys.

Witness tests:

- `tests/stories/test_operator_outcomes.py::test_a_dry_run_persists_the_alert_assessment_and_delivers_nothing`

### Scene 4.6: Receive one alert per wallet/market/channel

Story: `OPS-02`.

The viewer sees: The first qualifying trade reaches every configured channel through the real Discord/Telegram clients. A repeat for the same wallet and market is suppressed per channel. A failed channel stays eligible while the delivered channel is suppressed. An ambiguous delivery (outcome unknown) is held for the ambiguity window and not redelivered.

Witness tests:

- `tests/stories/test_operator_outcomes.py::test_live_alerts_reach_each_channel_once_per_wallet_and_market`
- `tests/stories/test_operator_outcomes.py::test_a_failed_channel_stays_eligible_while_the_delivered_one_is_suppressed`
- `tests/stories/test_operator_outcomes.py::test_an_ambiguous_delivery_is_held_for_the_window_and_not_redelivered`

### Scene 4.7: Record what delivery did for every alert

Story: `ASSESS-03`.

The viewer sees: A delivered alert is stored with disposition delivered and per-channel delivered. A suppressed repeat is stored with disposition duplicate. A partly failed delivery is stored partial_failure with the failed channel named.

Witness tests:

- `tests/stories/test_operator_outcomes.py::test_live_alerts_reach_each_channel_once_per_wallet_and_market`
- `tests/stories/test_operator_outcomes.py::test_a_failed_channel_stays_eligible_while_the_delivered_one_is_suppressed`

## Journey 5: Failure and recovery

### Scene 5.1: Stop routing when a dependency is down, resume when it recovers

Story: `API-03`.

The viewer sees: A Redis outage makes /ready 503 with reason redis_unreachable and redis down. Once the dependency recovers /ready answers 200 again. With the database and Redis both unreachable, /ready answers 503 database_unreachable with both components down (registration order database, redis, ingestion decides the reason). Each dependency outage alone reports its own reason (redis_unreachable, database_unreachable with the database last_error on /health) and full recovery restores /ready 200.

Witness tests:

- `tests/stories/test_api_http.py::test_a_redis_outage_fails_readiness_and_recovery_restores_it`
- `tests/stories/test_api_http.py::test_a_database_outage_outranks_a_simultaneous_redis_outage_on_ready`

### Scene 5.2: Tell a dead ingestion worker apart from a dependency outage

Story: `API-04`.

The viewer sees: With a terminal ingestion failure and Redis down, /ready reports ingestion_worker_failed. With a terminal ingestion failure and the database unreachable, /ready reports ingestion_worker_failed.

Witness tests:

- `tests/stories/test_api_http.py::test_a_failed_ingestion_worker_outranks_a_redis_outage_on_ready`
- `tests/stories/test_pipeline_http.py::test_worker_failure_outranks_unreachable_database_over_http`

### Scene 5.3: Not trust a source that never connected or went stale

Story: `API-05`.

The viewer sees: A source with no successful acquisition keeps /ready 503 with ingestion down. A last success older than the 60 s staleness bound makes /ready 503 with ingestion down.

Witness tests:

- `tests/stories/test_api_http.py::test_a_source_that_never_answered_is_not_ready`
- `tests/stories/test_api_http.py::test_a_failing_source_is_degraded_while_fresh_then_down_once_stale`

### Scene 5.4: See recoverable trouble without losing readiness

Story: `API-06`.

The viewer sees: A failing source with a fresh success keeps /ready 200 with ingestion degraded. /health then reports status degraded and the ingestion component's last_error.

Witness tests:

- `tests/stories/test_api_http.py::test_a_failing_source_is_degraded_while_fresh_then_down_once_stale`

### Scene 5.5: See which component failed

Story: `API-08`.

The viewer sees: A down dependency makes /health 503 unhealthy with that component down and its last_error.

Witness tests:

- `tests/stories/test_api_http.py::test_a_redis_outage_fails_readiness_and_recovery_restores_it`

### Scene 5.6: See the latest processing error

Story: `API-09`.

The viewer sees: /health.last_error is null when nothing failed. A real assessment-insert failure appears in /health.last_error. A failure to persist the terminal error appears in /health.last_error.

Witness tests:

- `tests/stories/test_api_http.py::test_ready_lists_every_component_up_after_a_successful_acquisition`
- `tests/stories/test_operator_outcomes.py::test_an_assessment_insert_failure_still_delivers_and_surfaces_in_health`
- `tests/stories/test_pipeline_http.py::test_worker_failure_outranks_unreachable_database_over_http`

### Scene 5.7: Get a bounded readiness answer when a dependency hangs

Story: `API-16`.

The viewer sees: A hung Redis probe is answered down ('timed out') within one bounded budget on the real clock.

Witness tests:

- `tests/stories/test_api_http.py::test_a_hung_redis_probe_is_answered_down_within_one_bounded_budget`

### Scene 5.8: Keep alerting when assessment persistence fails

Story: `OPS-03`.

The viewer sees: An assessment-insert failure at the real database does not block delivery. The insert failure is visible in /health.last_error. Wallet and funding persistence failures are warnings only (never /health.last_error).

Witness tests:

- `tests/stories/test_operator_outcomes.py::test_an_assessment_insert_failure_still_delivers_and_surfaces_in_health`
- `tests/stories/test_operator_outcomes.py::test_wallet_and_funding_persistence_failures_are_warnings_only`

### Scene 5.9: Have the process fail visibly when ingestion dies

Story: `OPS-04`.

The viewer sees: A terminal ingestion failure makes /ready 503 ingestion_worker_failed. The CLI then exits 1 promptly (SC-002: within 5 s of the failure).

Witness tests:

- `tests/stories/test_api_http.py::test_a_failed_ingestion_worker_outranks_a_redis_outage_on_ready`
- `tests/stories/test_cli_lifecycle.py::test_a_terminal_ingestion_failure_exits_one_promptly`

### Scene 5.10: Restart without losing or repeating trades

Story: `PIPE-02`.

The viewer sees: A restarted pipeline resumes from the boundary and never re-assesses a replayed trade. A restart within the horizon records no loss event.

Witness tests:

- `tests/stories/test_pipeline_continuity.py::test_a_restart_resumes_the_boundary_and_never_reassesses_a_replayed_trade`
- `tests/integration/test_v2_default_journey_services.py::test_v2_default_restart_resumes_the_boundary_and_deduplicates_replay`

### Scene 5.11: See when continuity could not be proven

Story: `PIPE-03`.

The viewer sees: A restart beyond the recovery horizon records a durable restart-beyond-horizon loss event. The loss is counted on /metrics by reason. An unprovable page enters possible-data-loss with a frozen boundary, visible as degraded.

Witness tests:

- `tests/stories/test_pipeline_continuity.py::test_a_restart_beyond_the_horizon_records_a_durable_loss_event`
- `tests/stories/test_pipeline_continuity.py::test_an_unprovable_page_freezes_the_boundary_and_is_visible_as_degraded`

### Scene 5.12: Get a failing exit code for a terminal failure

Story: `CLI-02`.

The viewer sees: A terminal ingestion failure is exit code 1.

Witness tests:

- `tests/stories/test_cli_lifecycle.py::test_a_terminal_ingestion_failure_exits_one_promptly`
- `tests/test_main.py::TestRunPipelineExitCode::test_exit_code_follows_the_terminal_state`

### Scene 5.13: Not fail a graceful shutdown for recoverable errors

Story: `CLI-03`.

The viewer sees: Recoverable per-trade errors are visible in /health yet SIGTERM still exits 0.

Witness tests:

- `tests/stories/test_cli_lifecycle.py::test_recoverable_processing_errors_do_not_fail_a_graceful_shutdown`

## Not recordable yet

These stories have only blocked clauses in the matrix. Their scenes are placeholders,
not evidence that the behavior is available. The matrix status is the source for
this list; a later update can reassess it.

- `OPEN-04`: The default threshold exceeds the score ceiling, so this outcome is blocked.
- `OPEN-05`: The decision and documentation for the unauthenticated all-interface bind are blocked.
- `OPEN-06`: The matrix blocks agreement between the README acquisition figures and the default v2 client.
- `OPEN-07`: The matrix blocks agreement between the README and code on custom URL client selection.
- `OPEN-08`: The notification-data disclosure is blocked pending a decision and documentation.
- `OPEN-09`: The matrix blocks the quick start without a default Adminer and health port collision.

## Recording plan

Make scripted terminal recordings against the hermetic story harness. Capture one
live recording from the end-to-end smoke run as well. Keep real notification delivery
disabled unless explicitly authorized. This change adds no recording tools.
