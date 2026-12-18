# Contract: Useful Snapshots

**Slice**: 011-featured-useful-features  
**Related**: [research.md](../research.md) Decision 2/6, 010 Core snapshot path

## Purpose

How Useful fields are written onto the existing `trade_features` grain without breaking Core.

## API surface (implementation target)

| Symbol | Role |
| --- | --- |
| `merge_useful_payload(payload, *, status, fields, field_status)` | Sibling of `merge_core_payload`; returns updated payload dict |
| Useful producer entrypoints | Family modules (`useful_clocks`, `useful_market_counts`, …) → fields + field_status |
| Rematerialize path | On `fully_enriched` (and equivalent), rebuild Core then Useful in **one** persist |

Exact function names may match domain modules; identifiers must not use internal-label patterns (`US1`, `wave_u1` as type names, etc.). Wave labels belong in matrix/docs only.

## Write rules

1. **Same row**: Useful updates the same `trade_features` row as Core for that trade/order-as-of/fingerprint.
2. **Same version pin**: Share `feature_version` / fingerprint match-once rules with Core; do not invent a parallel Useful version scheme.
3. **Non-destructive to Core**: Useful merge must not drop `payload["core"]` unless the caller is a full rematerialize that rebuilds both.
4. **Same-pass rematerialize**: After hydrate/funding/identity make `fully_enriched` true, one writer pass updates Core and Useful together (FR-010).
5. **Insert non-blocking**: Snapshot build runs on async enrichment path only (FR-012).
6. **Reuse inputs**: Prefer Core enrichment context (hydrate, funding, identity results already fetched); no duplicate Alchemy/RPC fan-out for Useful-only copies of the same fact.
7. **Honesty**: Unknown → missing/deferred/error in `field_status`; never fabricate ready Useful values.

## Read rules

1. Consumers that need Core-only continue to read `payload["core"]`.
2. Useful analysis reads `payload["useful"]` plus matrix readiness; gated fields are visible but not claimable.
3. Dual-listed: read Core for the analysis-facing value.

## Fingerprint / order-as-of

- Match-once and order-as-of semantics stay as in 007/010.
- Useful fields that depend on post-trade windows (`trades_10m`, etc.) MUST document the as-of clock in producer notes and use the trade’s order-as-of / live_as_of consistently with Core.

## Out of scope for this contract

- Discord/Telegram payload shaping
- Optional field catalog
- Promoting wash stats into Core
- Changing Redis complete-through / possible-data-loss behavior
