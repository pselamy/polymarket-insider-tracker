# Story Matrix and Story Gate

`specs/story-matrix.json` is the registry that turns the audited user stories (API-01..16, OPS-01..04
from the PIT-DEC-001 requirements work) into executable acceptance clauses. Each clause is `active`,
`blocked`, or `gap`. An active clause names one or more **witnesses**: pytest node IDs with a layer,
the configurations that must run them, a config mode, and a one-line assertion summary.

## What counts as evidence

`scripts/story_gate.py --config {hermetic,services}` first takes an independent, unfiltered
`pytest --collect-only` inventory of `tests/stories` plus every external witness for that
configuration, keeping full parameterized node IDs (`test_x[sigterm]`, `test_x[sigint]`). It then
runs the same nodes and certifies clauses only from the **executed** JUnit report, compared case by
case against that inventory. The gate fails when any of these happens:

- `PYTEST_ADDOPTS` contains an option that selects, deselects, stops early or reshapes collection
  (`-k`, `-m`, `--deselect`, `--ignore`, `-x`, `--maxfail`, `--lf`, `--sw`, `-o`, `-c`, `-p`,
  `--runxfail`, ...) or cannot be parsed. The gate exits 1 before running anything. Neither
  `PYTEST_ADDOPTS` nor `PYTEST_PLUGINS` is ever inherited by the gate's pytest children;
- a collected node (any parameter case) did not execute, or an executed node is absent from the
  inventory (`executed == collected`, case by case);
- a case is skipped, `xfail`ed, failed, or errored;
- a story test binds no clause (orphan), claims an unknown clause, or claims a clause the matrix does
  not bind to it;
- any collected parameter case of a witness did not execute and pass in the certified configuration,
  or a story test ran in the wrong configuration (hermetic results never certify `services`);
- a story test has no reachable assertion. The gate checks top-level `test*` functions and
  `test*` methods of `Test*` classes, and walks only the statements the test body itself executes:
  nested `def`/`async def`/`class` bodies, uncalled `lambda` bodies, constant-false branches such as
  `if False:`, and statements after an unconditional `return`/`raise` do not count. Only an `assert`
  statement or an actual `pytest.raises(...)`/`raises(...)` call counts; an uncalled `obj.raises`
  attribute or a foreign `obj.raises(...)` call does not;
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
  - Polygon RPC (with an ERC-20 `Transfer` log index for funding chains), the CLOB client, Discord,
    and Telegram (a host can be made to lose the response after the payload was sent);
  - the poller's clock and cycle pacing;
  - dependency outages: a probe-level Redis switch and a session-level database switch (every
    session the production `DatabaseManager` opens fails while it is set).

  Unrouted hosts fail closed. Production assembly (`pipeline_components.build_components`), the
  aiohttp health server, scoring, persistence, and delivery all run unchanged.
- `tests/stories/_cli_child.py` runs the real CLI `main` (argument parsing, `run_pipeline`, exit codes) in
  a subprocess with real signals, sockets, and clock. In `hermetic` it runs the SQLite stand-in's
  aiosqlite worker threads as daemon threads. A readiness probe cancelled mid-connect by a stop
  right after start orphans one such thread, and a non-daemon thread would keep the interpreter
  alive after `sys.exit`. A PostgreSQL connection is only a socket and cannot do that, so `services`
  keeps the real psycopg driver.

## Diagnostics

Certification reads the raw JUnit XML. The CI `services` job keeps only redacted
`stories-<config>.junit.txt` copies, uploaded on failure only with `retention-days: 3`. No media
or other artifacts are published.

## Maintaining the matrix

Adding a story test means adding its `@pytest.mark.story("ID.AC-N")` marker **and** a witness
entry. `tests/stories/test_story_index.py` (GATE-01) fails until the two agree in both directions.
It also reconciles every FR/NFR ID in `docs/requirements/REQUIREMENTS.md` against the matrix in
both directions: each story->requirement edge must be mirrored by the requirement's `stories` list,
and each requirement->story edge by the story's `requirements`.

## Verification records

- [Row 135 Phase 2 Wave 2: story gate hardening and remaining gap clauses](story-gate-verification.md)
