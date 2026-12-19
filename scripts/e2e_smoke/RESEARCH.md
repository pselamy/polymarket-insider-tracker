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
