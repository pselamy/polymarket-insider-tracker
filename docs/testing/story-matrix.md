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
| `services` | disposable migrated PostgreSQL database and loopback Redis logical DB 13, which must be empty at the start and is flushed after each story | `verify.py --profile services` (`services-stories` gate), CI `services` job |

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
It also reconciles every canonical PIT-FR/PIT-NFR row in `docs/requirements/REGISTER.md` against the matrix in
both directions: each story->requirement edge must be mirrored by the requirement's `stories` list,
and each requirement->story edge by the story's `requirements`.

## Verification records

- [Row 135 Phase 2 Wave 2: story gate hardening and remaining gap clauses](story-gate-verification.md)

## Canonical ID reconciliation

The table identifies the [register rows](../requirements/REGISTER.md) used for each former
requirement key. Entries without story edges list the canonical rows in the register’s legacy
crosswalk. Other canonical rows are explicitly recorded as outside story-level mapping; their
status and evidence remain in the register. `OPEN-02` uses `PIT-FR-056`, the health-response
row, because EA-52 describes that response.

| Former key | Canonical register row(s) |
|---|---|
| `FR-01` | `PIT-FR-004` |
| `FR-02` | `PIT-FR-007` |
| `FR-03` | `PIT-FR-072` |
| `FR-04` | `PIT-FR-011`, `PIT-FR-080` |
| `FR-05` | `PIT-FR-005` |
| `FR-06` | `PIT-FR-008`, `PIT-FR-069`, `PIT-FR-153` |
| `FR-07` | `PIT-FR-006`, `PIT-FR-067` |
| `FR-08` | `PIT-FR-014`, `PIT-FR-082` |
| `FR-09` | `PIT-FR-019` |
| `FR-10` | `PIT-FR-136` |
| `FR-11` | `PIT-FR-023` |
| `FR-12` | `PIT-FR-024` |
| `FR-13` | `PIT-FR-026`, `PIT-FR-102`, `PIT-FR-103` |
| `FR-14` | `PIT-FR-029`, `PIT-FR-089` |
| `FR-15` | `PIT-FR-107` |
| `FR-16` | `PIT-FR-030` |
| `FR-17` | `PIT-FR-032` |
| `FR-18` | `PIT-FR-034` |
| `FR-19` | `PIT-FR-036` |
| `FR-20` | `PIT-FR-048` |
| `FR-21` | `PIT-FR-037` |
| `FR-22` | `PIT-FR-038` |
| `FR-23` | `PIT-FR-124` |
| `FR-24` | `PIT-FR-041`, `PIT-FR-127` |
| `FR-25` | `PIT-FR-045` |
| `FR-26` | `PIT-FR-049`, `PIT-FR-051`, `PIT-FR-139` |
| `FR-27` | `PIT-FR-046`, `PIT-FR-132`, `PIT-FR-133` |
| `FR-28` | `PIT-FR-053`, `PIT-FR-054`, `PIT-FR-055`, `PIT-FR-056`, `PIT-FR-141`, `PIT-FR-143` |
| `FR-29` | `PIT-FR-060` |
| `FR-30` | `PIT-FR-062`, `PIT-FR-148` |
| `FR-31` | `PIT-FR-016`, `PIT-FR-085`, `PIT-FR-086` |
| `FR-32` | `PIT-FR-001` |
| `FR-33` | `PIT-FR-028`, `PIT-FR-155`, `PIT-FR-156` |
| `NFR-01` | `PIT-FR-069`, `PIT-NFR-003`, `PIT-NFR-025`, `PIT-NFR-026` |
| `NFR-02` | `PIT-FR-142`, `PIT-NFR-004` |
| `NFR-03` | `PIT-NFR-005` |
| `NFR-04` | `PIT-NFR-006`, `PIT-NFR-027` |
| `NFR-05` | `PIT-NFR-007` |
| `NFR-06` | `PIT-NFR-006`, `PIT-NFR-008`, `PIT-NFR-029` |
| `NFR-07` | `PIT-NFR-009`, `PIT-NFR-045`, `PIT-NFR-046`, `PIT-NFR-047` |
| `NFR-08` | `PIT-NFR-010` |
| `NFR-09` | `PIT-NFR-011` |
| `NFR-10` | `PIT-NFR-012` |
| `NFR-11` | `PIT-FR-056`, `PIT-FR-057`, `PIT-FR-083`, `PIT-FR-084` |
| `NFR-12` | `PIT-NFR-013` |
| `NFR-13` | `PIT-NFR-015` |
| `NFR-14` | `PIT-NFR-014`, `PIT-NFR-031`, `PIT-NFR-032` |
| `NFR-15` | `PIT-NFR-002`, `PIT-NFR-024` |
| `NFR-16` | `PIT-FR-087`, `PIT-NFR-018` |
| `NFR-17` | `PIT-NFR-019` |
| `NFR-18` | `PIT-NFR-021` |
| `NFR-19` | `PIT-NFR-016` |
| `NFR-20` | `PIT-NFR-017` |
| `NFR-21` | `PIT-NFR-001` |
