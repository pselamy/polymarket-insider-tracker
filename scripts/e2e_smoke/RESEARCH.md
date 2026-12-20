# Offline smoke guard: client construction findings

Issue #425, first acceptance criterion only. This document is investigation, not an
enforcing wrapper or permission to run the pipeline against external services.

- `pipeline_components.build_components` assembles the production collaborators;
  `Pipeline.install_components` permits an embedding caller to install a different set.
- `TradePoller` accepts an injected `httpx.AsyncClient`. Its acquisition layer has
  retries and pagination, so a logical poll is not a physical-request counter.
- `MarketMetadataSync` defaults to `GammaClient`, which constructs its own
  `httpx.AsyncClient` inside `crawl_active_markets`; its page retry loop can produce
  multiple requests. Its constructor accepts a Gamma client.
- `PolygonClient` constructs web3 `AsyncHTTPProvider` instances for the primary and
  optional fallback URL unless RPC handles are supplied. Both the client and the
  provider may retry, so counting only calls to `PolygonClient` is insufficient.
- The production metadata sync also uses `ClobClient` for initial and cache-miss
  market retrieval. That client defaults to `clob.polymarket.com` and uses
  synchronous work in a thread. Its requests must never bypass the guard.
- The production dispatcher constructs enabled Discord and Telegram channels from
  settings. A guard must prevent real-channel configuration from reaching the
  dispatcher and route captured alerts exclusively to its own loopback listener.

A safe implementation must enforce policy at each physical HTTP send, including
redirects, provider retries, and synchronous CLOB traffic, and account for requests
concurrently before sending. The available injection surfaces do not by themselves
establish a complete process-wide egress boundary. The enforcement design and an
end-to-end offline proof remain to be implemented and reviewed; no live run has been
performed or authorized.

## Additional transport findings

The locked Web3 provider uses `aiohttp` through `HTTPSessionManager`. Its
`_make_request` can retry `async_make_post_request`, while batch requests also
call that session manager directly. The manager calls `session.post` without
disabling redirects; aiohttp follows redirects by default. A counter around
`PolygonClient` or Web3's public `make_request` therefore cannot establish a
physical-request count or prevent a redirected request. Any replacement must
cover batch requests as well as ordinary requests, prevent or separately check
redirects, and reserve a budget slot for each actual send.

The locked `py_clob_client` creates a module-level synchronous `httpx.Client`.
Guarding only newly constructed asynchronous HTTPX clients would leave that
client outside the boundary. The harness substitutes guarded metadata reads and
refuses other CLOB methods, including calls made in worker threads.

The product's component-installation surface makes substitutions possible, but
does not itself confine process egress. A complete design still needs a
fail-closed boundary for every network-capable collaborator, an offline proof of
retry and redirect handling, and a hard stop that also handles worker threads.
These observations do not establish that a product change is unavoidable.

## Guarded runner

The worker uses injected HTTPX and Polygon clients, a guarded CLOB substitute,
local-only storage settings, and a loopback capture channel. An authorization reference
and an exact 3,500 request budget are required by the entry point:

```console
python -m scripts.e2e_smoke.run --authorization-reference REFERENCE --request-budget 3500 --minutes 30 --output-dir NEW_DIRECTORY
```

This command is for a future separately authorized run; it was not run live. Configure
run-only local PostgreSQL and Redis with numeric loopback addresses. The output directory
must not exist yet. A process deadline requests cancellation, then kills the worker if it
has not exited. The receipt includes completed responses, failures and interrupted
reservations for each destination, including CLOB. Each reservation is committed before
the transport is called, so the reservation total bounds physical requests, including when
a worker is terminated mid-attempt. Response bodies and captured webhook bodies are retained
in the output directory. A deadline termination yields a nonzero worker exit code.

The guarded CLOB substitute implements only metadata reads, with a 300-attempt cap.
It uses the same guarded transport, without redirects or hidden retries. No live run is
authorized by this wrapper, and this offline implementation does not establish that a
future run will produce an alert.

## Run #425 count reconciliation

The retained run-only PostgreSQL dump has 443 assessment rows: 401 have
`detector_failure` disposition, zero signals and zero score, and 42 have one
signal. The failure-only path constructs and persists a skip assessment without
calling the scorer; it is an intentional research record, not a scored result.
The retained SQLite event journal counts 64,928 ingested trades and 42 completed
scorer calls. The 42 scored rows comprise 31 below threshold and 11 above it.
Of those 11, six rows say `duplicate` and five say `delivered` to the capture
channel. Five captured alert bodies exist. The console records wallet detector
RPC authentication failures; it does not establish a per-row cause for every
failure-only row. The persisted dispositions and number of bodies agree, but
counts alone do not prove each body corresponds to a particular row, nor do
these observations establish successful external notification.

The summary now separates completed scorer calls, above-threshold decisions,
committed failure-only rows and completed duplicate dispatches, alongside captured
bodies. These are independently recorded events, not a transactional database
snapshot: interrupted work or a counter write failure can prevent exact equality.
In particular, a durable database write can finish before its counter is written.
