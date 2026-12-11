# Story Matrix and Story Gate

`specs/story-matrix.json` is the registry that turns the audited user stories (API-01..16, OPS-01..04
from the PIT-DEC-001 requirements work) into executable acceptance clauses. Each clause is `active`,
`blocked`, or `gap`. An active clause names one or more **witnesses**: pytest node IDs with a layer,
the configurations that must run them, a config mode, and a one-line assertion summary.

## What counts as evidence

`scripts/story_gate.py --config {hermetic,services}` runs `tests/stories` plus every external
witness for that configuration, then certifies clauses only from the **executed** JUnit report.
The gate fails when any of these happens:

- a case is skipped, `xfail`ed, failed, or errored;
- a story test binds no clause (orphan), claims an unknown clause, or claims a clause the matrix does
  not bind to it;
- a witness did not execute and pass in the certified configuration, or a story test ran in the
  wrong configuration (hermetic results never certify `services`);
- a story test function contains no `assert` or `pytest.raises`;
- nothing was collected, or the collected count differs from the executed count.

`blocked` and `gap` clauses never count as green. Each one names an owner and a target date and is
printed as a `BLOCKED` line on every run.

## Configurations

| Config | Backends | Where it runs |
|---|---|---|
| `hermetic` | file SQLite and `fakeredis`; `RUN_SERVICE_TESTS` must be unset | `verify.py --profile compatibility` (`stories` gate, scrubbed environment) |
| `services` | disposable migrated PostgreSQL database and loopback Redis logical DB 13, flushed before and after | `verify.py --profile services` (`services-stories` gate), CI `services` job |

When `RUN_SERVICE_TESTS=1` is set, a missing `DATABASE_URL` or `REDIS_URL` fails the run. The suite
never falls back to SQLite or `fakeredis`. The gate exits 2 when its prerequisites are missing.

## Harness

- `tests/stories/_boundaries.py` replaces only the external boundaries:
  - the Polymarket trades query (served by `FakeV2TradesServer` behind a sealed `httpx.MockTransport`);
  - Polygon RPC, the CLOB client, Discord, and Telegram;
  - the poller's clock and cycle pacing.

  Unrouted hosts fail closed. Production assembly (`pipeline_components.build_components`), the
  aiohttp health server, scoring, persistence, and delivery all run unchanged.
- `tests/stories/_cli_child.py` runs the real CLI `main` (argument parsing, `run_pipeline`, exit codes) in
  a subprocess with real signals, sockets, and clock.

## Diagnostics

Certification reads the raw JUnit XML. The CI `services` job keeps only redacted
`stories-<config>.junit.txt` copies, uploaded on failure only with `retention-days: 3`. No media
or other artifacts are published.

## Maintaining the matrix

Adding a story test means adding its `@pytest.mark.story("ID.AC-N")` marker **and** a witness
entry. `tests/stories/test_story_index.py` (GATE-01) fails until the two agree in both directions,
and it reconciles every FR/NFR ID in `docs/requirements/REQUIREMENTS.md` against the matrix.
