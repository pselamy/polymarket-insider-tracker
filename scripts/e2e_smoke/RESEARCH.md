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
  market retrieval. That client defaults to `clob.polymarket.com`, a destination
  outside the requested allow-list, and uses synchronous work in a thread. Refusing
  that traffic can degrade metadata sync and needs explicit offline coverage. It
  must never silently bypass the guard.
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
client outside the boundary. The harness must explicitly prevent CLOB sends and
prove this in an offline test, including calls made in worker threads.

The product's component-installation surface makes substitutions possible, but
does not itself confine process egress. A complete design still needs a
fail-closed boundary for every network-capable collaborator, an offline proof of
retry and redirect handling, and a hard stop that also handles worker threads.
These observations do not establish that a product change is unavoidable.

## Guarded runner

The worker now uses the injected HTTPX and Polygon clients, a refusing CLOB client,
local-only storage settings, and a loopback capture channel. An authorization reference
and an exact 3,200 request budget are required by the entry point:

```console
python -m scripts.e2e_smoke.run --authorization-reference REFERENCE --request-budget 3200 --minutes 30 --output-dir NEW_DIRECTORY
```

This command is for a future separately authorized run; it was not run live. Configure
run-only local PostgreSQL and Redis with numeric loopback addresses. The output directory
must not exist yet. A process deadline requests cancellation, then kills the worker if it
has not exited. The receipt includes completed responses, failures and interrupted
reservations. Each reservation is committed before the transport is called, so the
reservation total is an upper bound on physical requests, including when a worker is
terminated mid-attempt. The response bodies and captured webhook bodies are retained in
the output directory. A deadline termination yields a nonzero worker exit code.

The zero-budget CLOB substitute necessarily causes the installed metadata service's
initial CLOB sync to fail. The service cancels its first Gamma volume refresh and
does not start its refresh loop. The pipeline continues, but on an empty run-only
store it lacks the normal market and volume metadata needed for size signals. The
receipt states this limitation: this wrapper does not establish that the future
run can produce an alert. Resolving that product dependency requires a separately
reviewed change; substituting fabricated metadata would change the pipeline being
observed. No live run is authorized by this wrapper.
