# Story Gate Verification Record: Row 135 Phase 2 Wave 2

Testing record (Row 121) for hardening the story gate and closing the remaining `gap` clauses of
`specs/story-matrix.json`. Base: `upstream/main` at `fbcdbf52df06d3f3677bfdccfe2c405f42518711`
(PR #257). Recorded on 2026-12-11 with CPython 3.13.14 and `uv sync --locked --all-extras`.

## Codex findings against PR #257

| Finding | Reproduced on the base commit | After this change |
|---|---|---|
| [P1] `PYTEST_ADDOPTS="-k 'not sigint'"` was inherited by the gate's pytest run, and parameter IDs were stripped | `53 passed, 1 deselected`; `story gate [hermetic]: collected 53, executed 53 ... passed`; exit 0 | The gate exits 1 before running: `PYTEST_ADDOPTS must not select, deselect or reshape the story run (found -k)` |
| [P2] Empty-test detection walked the whole function and saw only module-level tests | `empty_story_tests` returned `[]` for `TestShape::test_empty` (`pass`), a nested-helper `assert`, and an uncalled `obj.raises` | All three are reported as `empty story test (no assertion)` |
| [P2] Requirement reconciliation checked only story -> requirement | Adding `API-01` to `FR-15`'s `stories` (API-01 does not declare FR-15) still passed `test_every_requirement_is_reconciled_both_ways` | The same edit fails with `FR-15 -> API-01: not mirrored by API-01` |

Defense in depth for P1: the rejection is only the first layer. The gate also takes an independent,
unfiltered `pytest --collect-only` inventory with `PYTEST_ADDOPTS` and `PYTEST_PLUGINS` removed, and
requires every collected parameterized node to execute and pass. Proof M1 below disables the
rejection and re-enables inheritance. The run is still refused.

## Clauses closed

| Clause | Was | Witness |
|---|---|---|
| API-03.AC-3 (new) | uncovered | `tests/stories/test_api_http.py::test_a_database_outage_outranks_a_simultaneous_redis_outage_on_ready` |
| API-03.AC-4 (new) | uncovered | same test |
| OPS-03.AC-3 | `gap` (Codex #6) | `tests/stories/test_operator_outcomes.py::test_wallet_and_funding_persistence_failures_are_warnings_only[funding_transfers\|wallet_profiles]` |
| OPS-02.AC-4 | `gap` (Codex #2) | `tests/stories/test_operator_outcomes.py::test_an_ambiguous_delivery_is_held_for_the_window_and_not_redelivered` |
| PIPE-03.AC-3 | `gap` (Codex #1) | `tests/stories/test_pipeline_continuity.py::test_an_unprovable_page_freezes_the_boundary_and_is_visible_as_degraded` |
| CLI-01.AC-4 (new) | uncovered | `tests/stories/test_cli_lifecycle.py::test_a_signal_during_startup_stops_the_cli_cleanly_once_start_completes[sigterm\|sigint]` |
| GATE-01.AC-6 (new) | P1 | two `tests/stories/test_story_index.py` negative controls |
| GATE-01.AC-7 (new) | P1 | three `tests/tooling/test_story_gate.py` tests (external witnesses) |

The registry now has 44 stories and 84 clauses: 75 `active`, 9 `blocked`, 0 `gap`. The nine
`blocked` clauses (OPEN-01..09) need owner decisions or documentation changes, not tests. They stay
visibly `BLOCKED` with owner and target date.

## Mutation proofs (red before green)

Each proof injects one fault into the real code, runs the named witness and records the result,
then restores the file and reruns the witness green. `src/` was confirmed clean after every proof.

| ID | injected_fault | target_clause | expected_failing_assertion | baseline_result | mutated_result |
|---|---|---|---|---|---|
| M1 | `story_gate.main` skips the selection check and the run inherits `PYTEST_ADDOPTS`; run with `PYTEST_ADDOPTS="-k 'not sigint'"` | GATE-01.AC-6, GATE-01.AC-7 | `collected but not executed (deselected or omitted)`; AC-7 witnesses reach `certify_run` | exit 1 before any run (selection rejected) | gate exit 1: `collected 87 but executed 82` (measured before OPS-02.AC-4 and PIPE-03.AC-3 added two more cases); both `[sigint]` CLI cases and 3 deselected AC-7 cases are reported as collected but not executed, and AC-7 witness cases did not pass |
| M2 | `_inventory_problems` returns immediately | GATE-01.AC-6 | `...[sigint]: collected but not executed` in problems | 1 passed | 1 failed (`test_every_collected_parameter_case_must_execute_and_pass`) |
| M3 | `first_failure_reason` scans components in reverse registration order | API-03.AC-3 | exact `/ready` body with `database_unreachable` | 1 passed | 1 failed (`AssertionError` on the `/ready` body). The same mutation against the pre-existing suite (`tests/stories tests/ingestor tests/test_pipeline*.py tests/integration`, new test deselected): **940 passed, 16 skipped**, so the clause was uncovered |
| M4 | wallet/funding persistence failure is recorded via `_record_processing_error` instead of `logger.warning` | OPS-03.AC-3 | `health.json()["last_error"] is None` | 2 passed | 2 failed (both parameter cases) |
| M5 | `is_empty_test` reverted to a whole-function `ast.walk` for `Assert` or any `.raises` attribute | GATE-01.AC-4 | `empty_story_tests(...) == [...]` per shape | 9 passed | 8 failed |
| M6 | `GracefulShutdown.wait` always creates a new event, so a signal received during startup is lost | CLI-01.AC-4 | exit within `STARTUP_STALL_SECONDS + EXIT_BUDGET_SECONDS` | 2 passed | 2 failed (`subprocess.TimeoutExpired`). Against the pre-existing CLI/shutdown/main suites: **94 passed, 1 skipped**, so the clause was uncovered |
| M7 | `record_channel_ambiguous` deletes the hold instead of setting it | OPS-02.AC-4 | `len(boundaries.discord.requests) == 1` | 1 passed | 1 failed (`assert 2 == 1`: the ambiguous Discord alert was posted again) |
| M8 | `_prove_and_advance` treats every proof as proven | PIPE-03.AC-3 | `frozen.boundary_time == before.boundary_time` | 1 passed | 1 failed (boundary advanced `1797023469 -> 1797023500`) |

Mutations that survived, and why the result is correct:

- Bypassing only the `exists(ambiguous_key)` check in `is_channel_suppressed` left OPS-02.AC-4
  green. The delivery claim (`SET NX` on the same key) also suppresses the resend, so this is
  defense in depth, not a missing assertion. M7 removes the hold itself and is caught.
- Forcing `WalkResult.possible_data_loss` to `False` left PIPE-03.AC-3 green. The poller freezes the
  boundary from its own continuity proof (`_prove_and_advance`), not from that property. M8 targets
  the deciding branch and is caught.

`remaining_untested_clauses`: OPEN-01.AC-1 to OPEN-09.AC-1 (`blocked`, owner decision or
documentation; owner Patrick / repo owner, target 2027-01-15). No `gap` clause remains. The
`services` configuration of the new stories runs only in the CI `services` job. It was not run
locally because no PostgreSQL/Redis services are available in this sandbox.

## Finding recorded while closing CLI-01.AC-4

On the first startup-stage SIGTERM run, the hermetic CLI child logged `Pipeline stopped` and then
never exited. A stack dump showed the main thread in `threading._shutdown`, waiting on an aiosqlite
`_connection_worker_thread`. The engine pool reported that no connection had ever been created
(`Current Overflow: -5`, nothing checked out). So the first readiness probe was cancelled
mid-connect by the stop that runs right after start. aiosqlite had started its non-daemon worker
thread and the connection object was dropped.

aiosqlite is a dev-only dependency (the SQLite stand-in). Production supports only PostgreSQL,
where an orphaned connection is a socket and cannot keep the process alive. The hermetic CLI child
therefore runs the stand-in's driver threads as daemon threads (`_daemonic_sqlite_driver`), and the
`services` configuration keeps the real psycopg driver. No product code was changed.

## Local verification

- `uv run python scripts/story_gate.py --config hermetic` (no `PYTEST_ADDOPTS`, inside the
  compatibility profile): `collected 89, executed 89, active clauses 75, blocked/gap clauses 9`,
  `story gate [hermetic]: passed`.
- `PYTEST_ADDOPTS="-k 'not sigint'" uv run python scripts/story_gate.py --config hermetic`: exit 1,
  `FAIL PYTEST_ADDOPTS must not select, deselect or reshape the story run (found -k)`.
- `uv run python scripts/verify.py --profile static`: passed (lock, format, lint, strict-types,
  pyright, vulture, complexipy, cyclomatic).
- `uv run python scripts/verify.py --profile compatibility`: passed (`tests`: 5166 passed,
  17 skipped; `stories`: 89 passed, gate passed).
- `uv run --locked --group dev python -m quality.verify`: passed.
