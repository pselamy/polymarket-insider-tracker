# Contract: Durable Observation Boundary

## Purpose

Defines the durable state that makes overlapping acquisition safe, the proof required before the
boundary advances, the recovery path, the possible-data-loss state, and the crash semantics. It is
implemented by `ingestor/observation_boundary.py` and driven by `ingestor/trade_poller.py`.

## Keys

All keys share the prefix `polymarket:ingest:<source-id>:` where `source-id` is the first 12 hex
characters of `sha256("<trades_url>|<coverage>")`. Changing the URL or the coverage mode therefore
starts a fresh boundary with first-start semantics rather than mixing identity spaces.

| Key | Type | Content |
|---|---|---|
| `checkpoint` | hash | `schema_version=2`, `boundary_time`, `emission_floor`, `boundary_origin`, `written_at`, `coverage`, `last_request_end` |
| `identities` | sorted set | member = observation identity, score = provider timestamp |
| `loss-events` | list | newest-first JSON loss events, trimmed to 50 |

Every boundary advance watches and validates all three key types, then writes `checkpoint`, the new
`identities` members, the `identities` trim, and any `loss-events` push in one `MULTI`/`EXEC`
transaction. A failed validation or write leaves the previous checkpoint intact and the cycle is
reported as a failure.

## Proof Before Advance

Given the durable boundary time `T` and the retained identity window `W`, and a cycle's parsed page
`P` (valid rows at or before the cycle cutoff only, padding included, sorted ascending by
`(timestamp, identity)`):

```text
oldest     = min(timestamp(row) for row in P)
reach      = oldest < T
expected   = { identity ∈ W : score(identity) > oldest }
continuity = expected ⊆ identities(P)
proven     = reach and continuity
```

- `P` empty: not proven, not a loss; `last_success_at` updates, nothing is emitted, `T` unchanged.
- `proven`: emit new observations, retain their identities, set `T' = max(timestamp(row) for eligible
  rows)`, trim identities with score `< T' - horizon`, write `boundary_origin = proven`.
- not `proven`: perform exactly one recovery request (`offset=10000`), merge by identity, and evaluate
  again. If still not proven, open a gap `[T, oldest)` and enter `possible-data-loss`.

Page length is never an input to the proof.

Rows newer than the cycle cutoff are counted as `deferred:future-cycle` and excluded from proof,
emission, identity retention, and `T'`. They are eligible for reacquisition in a later cycle. Thus the
durable `T` is a complete-through claim, not a newest-seen watermark.

## Candidate Selection and Emission

- Candidate rows are valid rows with
  `timestamp >= max(newest_accepted - horizon, emission_floor)`; older rows are `padding`.
- `emission_floor` is set to the newest timestamp on first start and re-anchor and is preserved on
  normal proven advances. It therefore cannot drift when a sparse identity window is trimmed.
- A candidate whose identity is in `W` is a `duplicate`; otherwise its identity is persisted to Redis
  and added to `W` before it is emitted oldest-first through the trade callback, and included in the
  pending pipeline write.
- Multiple rows sharing a transaction hash are distinct observations unless their full identity tuple is
  equal; exact repeats within one page are suppressed once and counted as duplicates.

## Possible-Data-Loss State

- The durable `T` is frozen; the gap interval and `pages_examined` are held in memory.
- A provisional boundary `T_p` (newest accepted timestamp of the last page) is used to prove
  continuity between consecutive pages with the same rule, so every unproven interval becomes its own
  gap record.
- New observations keep flowing with identity de-duplication; `W` keeps growing behind `T_p` and is
  trimmed relative to `T_p`.
- Exit paths:
  - a later page proves against the frozen `T`: the gap closes without a loss event and normal advance
    resumes;
  - `T` becomes older than the horizon: every open gap is written as a loss event with reason
    `horizon-expired`, `T' = T_p`, `boundary_origin = re-anchored`, state returns to `running`.

## First Start and Restart

| Situation | Behavior |
|---|---|
| No checkpoint, or a checkpoint whose `coverage` differs from the configuration | First start: fetch one page, `T = newest accepted`, retain identities within the horizon, emit nothing, `boundary_origin = first-start` |
| Checkpoint with a schema version other than `2` | Terminal configuration error; the poller enters `failed` and touches nothing; version 1 cannot reconstruct the stable emission floor or revised identity space |
| Checkpoint age `now - T <= horizon` | Reload `W` from Redis, then run the normal proof; if reachable, emitted rows are exactly the candidates not in `W`; otherwise enter `possible-data-loss` |
| Checkpoint age `now - T > horizon` | Write a loss event `[T, newest accepted]` with reason `restart-beyond-horizon`, re-anchor without emission |

The reachable depth is 20,000 rows, so the 10-minute horizon does not guarantee 10-minute recovery. A
restart inside the horizon can still fail proof after roughly five to seven minutes at the observed
rates; that produces the possible-data-loss path above, not a silent skip.

## Crash Semantics

- The identity of an observation is written to Redis before its callback is invoked, in the order of
  emission.
- The checkpoint advances after the whole proven page is delivered.
- If the identity write to Redis fails, the callback is not invoked, the cycle degrades, and the next
  cycle retries without delivering that observation twice.
- A crash or stop between an identity write and its callback completing loses at most that one
  in-flight observation on restart, upholding at-most-once delivery (`PIT-DEC-008`) for a single
  running tracker instance per Redis boundary namespace. Subsequent observations in the page were
  not yet recorded and are still delivered on restart because the checkpoint has not advanced.
  *(Updated for #473 per `PIT-DEC-008`: for a single tracker instance per Redis namespace, delivery
  to the downstream trade callback is strictly at-most-once; running multiple tracker processes
  against the same Redis boundary namespace without coordination can deliver the same trade more
  than once. When the callback raises an exception, the poller logs it, increments
  `callback_errors`, and advances the boundary without retrying that trade.)*
- A crash between identity writes and the checkpoint write leaves `T` at its previous value; the next
  proof still holds because the identities were retained, and the already-recorded candidates are
  suppressed as duplicates.

## Loss Event

```json
{"from_time": 1788983716, "to_time": 1788983935, "reason": "horizon-expired",
 "detected_at": 1788983940, "recorded_at": 1788984320, "pages_examined": 2}
```

Reasons: `horizon-expired`, `restart-beyond-horizon`, `continuity-mismatch`. Events are logged at
`ERROR` when written, exposed in status (`loss_events`, newest five), and counted by the metric
`polymarket_ingest_loss_events_total{reason}`.

## Real and Fake Parity

The operations used by this contract (`HSET`/`HGETALL`, `ZADD`, `ZRANGEBYSCORE`, `ZREMRANGEBYSCORE`,
`ZCARD`, `LPUSH`/`LTRIM`/`LRANGE`, and a transactional pipeline that contains all of them) are added as
scenarios to `tests/integration/test_redis_contract.py`, which runs against `fakeredis` in every unit run
and against the real loopback Redis in the `services` profile. The in-memory mirror of `W` must equal
the Redis sorted set after every cycle in tests. `FLUSHDB` is never used; every scenario writes inside a
unique namespace it deletes.
