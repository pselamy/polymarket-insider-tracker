# Implementation Plan: Funding Token Label (transfer_logs)

**Branch**: `012-funding-token-label` | **Date**: 2026-12-18 | **Spec**: [spec.md](./spec.md)

**Input**: Clarified feature specification (`specs/012-funding-token-label/spec.md`), existing `transfer_logs_v3` writer in `funding_transfer.py`, 011 Useful funding-cluster honesty (`funding_token_missing`). Gap **G-055**. Does **not** reopen G-053; does **not** publish G-050 / wash / G-047–G-051 / G-052.

## Summary

Populate `proxy_funding.payload["first_funding_token"]` from transfer_logs when the earliest **external** inbound is on a mapped collateral contract. Carry token identity on each `InboundTransfer`, map `USDC_BRIDGED` → `USDC.e` and `USDC_NATIVE` → `native USDC`, keep `writer_schema=transfer_logs_v3` additive, leave Useful producer path unchanged (already reads the key). Defer pUSD eth_getLogs expansion as an explicit follow-on under G-055. Prove with writer fixtures + a disposable FE rematerialize that Useful leaves `funding_token_missing`.

## Technical Context

**Language/Version**: CPython 3.11–3.13; syntax baseline 3.11 (unchanged).

**Primary Dependencies**: Existing stack — SQLAlchemy async Postgres, transfer_logs funding arm (`funding_transfer.py` / `_funding_rpc`), 011 `useful_funding_cluster` / `_funding_fields`. No new external services. `unittest.mock` prohibited.

**Storage**: Additive key on existing `proxy_funding.payload` JSON under `transfer_logs_v3`. No Alembic / new column.

**Testing**: pytest fixtures for `funding_transfer` proof construction (USDC.e + native paths; miss/protocol-only unchanged); Useful funding-cluster already covers `ok` / `funding_token_missing`; disposable featuring-audit rematerialize receipt for SC-001/SC-002.

**Target Platform**: Linux (Ubuntu 24.04 x86_64 blocking) and Apple Silicon macOS, unchanged.

**Project Type**: Single Python package / research archive enrichment path.

**Performance Goals**: No extra RPC round-trips; label derived from tokens already scanned in `_scan_tokens`. Preserve funding-arm latency posture.

**Constraints**: Research/monitoring only; Complexipy ≤5; C901 ≤10; Black 100; domain naming; never invent `pUSD` without scan; never invent labels on Dune proofs; dry-run / scratch for live proof.

**Scale/Scope**: Narrow touch — `InboundTransfer` + proof assembly + label map + tests + deferred pUSD note. Out of scope: pUSD scan, mass historical backfill, G-050/wash/Core close.

## Constitution Check

*GATE: Passed before Phase 0 research; re-checked after Phase 1 design.*

| Rule | Evidence | Result |
|---|---|---|
| I. Research and monitoring only | No execution; funding proof metadata only. | Pass |
| II. Truthful, source-grounded contracts | Closed label map from scanned contracts; no fake pUSD; Dune null-unless-mappable. | Pass |
| III. End-to-end evidence | Writer fixtures + disposable Useful rematerialize (FR-007). | Pass |
| IV. Safe effects and durable records | Dry-run / scratch; no notification delivery. | Pass |
| V. Compatibility / reproducibility | Additive `transfer_logs_v3` key; no schema bump; Core amounts unchanged (FR-006). | Pass |
| Spec Kit workflow | `SPECIFY_FEATURE_DIRECTORY=specs/012-funding-token-label`. | Pass |

No constitution exception is requested.

### Post–Phase 1 re-check

Design keeps Useful honesty on 011, Core funding amounts on 010, pUSD expansion deferred and visible, and additive v3 payload evolution. Gate remains **Pass**.

## Project Structure

### Documentation (this feature)

```text
specs/012-funding-token-label/
├── spec.md
├── plan.md                 # this file
├── research.md             # Phase 0
├── data-model.md           # Phase 1
├── quickstart.md           # Phase 1
├── tasks.md                # Phase 2 ($speckit-tasks)
├── contracts/
│   └── funding-token-label.md
├── checklists/
│   └── requirements.md     # author-owned
└── evidence/               # disposable rematerialize receipt (implement)
```

### Source Code (repository root)

```text
src/polymarket_insider_tracker/
├── ingestor/archive/
│   ├── funding_transfer.py      # InboundTransfer.token; label on proof; map helpers
│   ├── useful_snapshot_build.py # already reads first_funding_token (no change expected)
│   └── useful_funding_cluster.py # honesty already landed on main
└── profiler/_funding_rpc.py     # USDC_BRIDGED / USDC_NATIVE constants (reuse)

tests/ingestor/
├── test_funding_transfer.py     # extend for token on inbound + proof label
└── test_useful_funding_cluster.py  # already covers ok / funding_token_missing
```

**Structure Decision**: Extend the existing transfer_logs writer path; no new package tree.

## Complexity Tracking

> None — no constitution violations.
