# T050 / CV-021 — `funding_route` classifier (2026-12-14)

**Mechanism:** after Transfer hit, `eth_getTransactionByHash(first_funded_tx_hash)`; classify:
- `direct` when `tx.to == proxy`
- `router_or_deposit` otherwise
- omit (Core `funding_route_not_produced`) when hash/tx missing

Stored on funding payload; Core echoes via `_funding_str(..., "funding_route")`.

**Cluster ready-flip:** still requires `first_funding_exact=true` volume (CV-022 / S-008). Do not fake-fill cluster fields.
