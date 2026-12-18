# Research: Funding Token Label

**Feature**: `012-funding-token-label` | **Date**: 2026-12-18

## Decision 1 — Carry token on `InboundTransfer`

**Decision**: Add a `token` (checksummed/lowercased contract address) field to `InboundTransfer`, set when decoding logs inside each `_scan_token(...)` call that already knows which ERC-20 is being queried.

**Rationale**: `_inbound_from_log` today drops contract identity; earliest-external selection then cannot recover which of USDC.e vs native produced `first_funder`. Passing the scan’s `token` argument into row construction is the minimal fix (FR-003).

**Alternatives considered**:
- Infer token from log `address` field only — also viable, but scan-loop injection matches current call structure and avoids relying on every fake log shape in tests.
- Parallel list of tokens aligned by index — fragile under merge/sort of bridged+native results.

## Decision 2 — Closed label map (012 emit set)

**Decision**:

| Contract constant | Label emitted |
|---|---|
| `USDC_BRIDGED` (`0x2791…414`) | `USDC.e` |
| `USDC_NATIVE` (`0x3c49…359`) | `native USDC` |
| *(reserved, not scanned)* | `pUSD` |

Only emit when earliest **external** inbound’s `token` matches a mapped contract. Unknown → omit key / null.

**Rationale**: Matches clarify vocabulary; Data.md names; Useful asserts stay exact-string.

**Alternatives considered**: Address-only payload — rejected in clarify. Dual-write address+label — rejected for 012 scope.

## Decision 3 — Where to attach on the proof

**Decision**: In the external-hit branch that already sets `first_funder` / `first_funding_usdc`, also set `first_funding_token` from `label_for_token(first.token)` when non-null. Keep `writer_schema=transfer_logs_v3`. Miss / protocol-only proofs stay without the key (or null).

**Rationale**: Same code path as other first-* fields; additive v3 (FR-010); Useful `_payload_str(..., "first_funding_token")` already wired.

**Alternatives considered**: Separate post-processor — unnecessary indirection. Schema bump to v4 — rejected in clarify.

## Decision 4 — Dune / non–transfer_logs

**Decision**: Do not invent labels. If a non–transfer_logs proof already has a mappable `first_funding_token`, leave it; otherwise null. No forced transfer_logs rescan for the label alone (FR-004 / FR-004a).

**Rationale**: 012 owns transfer_logs population; Dune paths stay truthful.

## Decision 5 — pUSD deferred follow-on

**Decision**: Do **not** add pUSD to `_scan_tokens` in 012. Keep `pUSD` in the vocabulary/docs map as reserved. Record deferred work on G-055 + plan/tasks: lock canonical Polygon pUSD contract → extend scan tuple → emit `pUSD`.

**Rationale**: Clarify DoD; no silent fake label; visible backlog (FR-009).

**Alternatives considered**: Soft stretch goal in 012 — rejected (ambiguous close).

## Decision 6 — Evidence

**Decision**: (1) Unit/fixture coverage in `test_funding_transfer.py` for bridged vs native first external → correct label; protocol-only/miss → no label; exactness/amounts unchanged. (2) Disposable featuring-audit (or scratch) funding refresh + FE rematerialize receipt showing Useful `ok` + label and **0** `ok`+null.

**Rationale**: FR-007 / SC-001–SC-003; constitution III.
