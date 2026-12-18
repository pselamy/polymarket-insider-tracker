# T018: bounded live Gamma schema qualification

## Plan (written before requests)

Owner authorized anonymous read-only probing on 2026-12-18, at most 20 HTTP GET attempts in total. Make exactly two sequential GETs, no retries or redirects, to `https://gamma-api.polymarket.com/markets`, the only path used by `ingestor/gamma_client.py`. Use its default parameters `limit=100`, `active=true`, `closed=false`, `order=volume24hr`, `ascending=false`, with offsets `0` and `100`. Save each raw body in a temporary directory, record status, UTC request time, parameters and SHA-256. Stop on transport or schema failure; do not contact another host.

For each response check a JSON array of market objects and every field the client reads: `conditionId` (nonempty string needed to retain a market), `volume24hr` (presence and raw JSON type preserved; null/absence is missing; the classifier accepts finite numeric values or numeric strings subject to range). Report presence and types across all rows. This schema sample cannot prove units, provider freshness, completeness, or a provider SLA; preserve R01's qualifications.

## Execution and result

Two attempts total, no retries or redirects, anonymous GETs. Times are UTC. Both used the common parameters in the plan; only `offset` differed. Bodies were saved under `/tmp/t018-gamma-z1KDgg/` and are not committed; hashes below were independently checked with `sha256sum`.

| Attempt | Request start | Body received | Offset | Status | Body SHA-256 |
|---|---|---|---:|---:|---|
| 1 | 2026-12-18 04:05:51.293238 | 2026-12-18 04:05:51.329432 | 0 | 200 | `9a47dcebe736f506768db6329d319fde2c6d556f6c4920fcf9385d8cb014858b` |
| 2 | 2026-12-18 04:05:51.337410 | 2026-12-18 04:05:51.351203 | 100 | 200 | `7d24d13e3b32eaabeb0bf4930a49594d28557bd4eb3993cd1bd62c0130485491` |

| Client expectation / field | Response 1 | Response 2 |
|---|---|---|
| Top-level JSON array; object items | Array, 100 objects | Array, 100 objects |
| `conditionId`: nonempty string, otherwise item skipped | Present: 100 strings, all nonempty; absent: 0 | Present: 100 strings, all nonempty; absent: 0 |
| `volume24hr`: key presence and raw JSON value retained | Present: 100 numbers (99 decoded floats, 1 integer); absent/null: 0 | Present: 100 numbers (96 decoded floats, 4 integers); absent/null: 0 |

These are all response fields read by `_parse_market`; acquisition time and source are assigned locally, not read from Gamma. Running the current parser and volume classifier on all rows, with an aware local acquisition/evaluation instant, classified 100/100 per page as `available`. This is a type and range check, not a live synchronization or freshness test.

**Verdict: PASS for this bounded field/schema qualification; observed drift: no.** The sampled rows fit the current client and classifier. The sample is restricted to the first two pages of volume-sorted active markets and does not establish behavior for all markets or future responses. R01's first-party unit evidence and its limits remain separate: this probe does not establish monetary units, exact aggregation, provider measurement freshness, completeness, or a provider SLA. It does not validate T019a's complete service journeys.
