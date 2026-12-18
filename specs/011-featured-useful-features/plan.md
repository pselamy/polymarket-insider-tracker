# Implementation Plan: Featured Useful Features (Phase B.2)

**Branch**: `011-featured-useful-features` | **Date**: 2026-12-17 | **Spec**: [spec.md](./spec.md)

**Input**: Clarified feature specification (`specs/011-featured-useful-features/spec.md`, specify + clarify 2026-12-17), 007 featuring platform + 010 Core snapshot path on `main` (incl. soak21 S-023 capacity), root [`Data.md`](../../Data.md) §§1–6 Useful + Delivery B.2, [`docs/research-archive-roadmap.md`](../../docs/research-archive-roadmap.md). Gap **G-053**. Does **not** close G-047–G-051 or G-052; does **not** publish G-050 KPI.

## Summary

Deliver Data.md **§§1–6 Priority=`Useful`** field ownership: a complete coverage matrix, honest producers, and staged materialization under the same `trade_features` row / `feature_version` / fingerprint / order-as-of rules as Core—but in a **sibling** `payload["useful"]` namespace with its own `field_status`. First implement wave after the matrix: tape/clock + simple market counts. Later waves: lifetime/hydrate Useful → wash-ex / λ (persist early, gate readiness) → cross-wallet / funding-cluster. `fully_enriched` rematerialize rewrites Useful in the **same pass** as Core. Native `trades`/`markets` grains stay owned in-matrix without mandatory Useful-payload mirrors. No Optional promotion, Phase C labels, wash→Core promotion, or execution.

## Technical Context

**Language/Version**: CPython 3.11–3.13; syntax baseline 3.11 (unchanged).

**Primary Dependencies**: Existing stack — SQLAlchemy async Postgres, Alembic, Redis, pydantic-settings, prometheus-client, httpx. Reuse 007 archive enrichment + 010 Core producers / `merge_core_payload` / snapshot builders / fingerprint match-once / signed-flow helpers. Test doubles: httpx.MockTransport / lightweight fakes; `unittest.mock` prohibited.

**Storage**: Extend `trade_features.payload` with sibling `useful` object (`status`, `fields`, `field_status`). Prefer no new tables. Cite native `trades` / `markets` / dim grains in the matrix when Data.md already stores the fact there. Alembic only if matrix proves a new column is required. Redis unchanged for Useful materialization.

**Testing**: pytest / pytest-asyncio; deterministic Useful producer fixtures; matrix exact-cover check vs Data.md Useful rows; fail-closed readiness tests for wash / λ / funding-cluster / hydrate / identity gates; same-pass rematerialize fixture; disposable Postgres spot-check for wash/match-once/live-input Useful aggregates (FR-014).

**Target Platform**: Linux (Ubuntu 24.04 x86_64 blocking) and Apple Silicon macOS, unchanged.

**Project Type**: Single Python package / long-running CLI monitoring + research archive service.

**Performance Goals**: Useful materialization MUST NOT block observation emission or trades insert (async enrichment path). Preserve 5s poll, S-023-era enrichment concurrency posture, and tape SLOs; no new unbounded per-fill external fan-out beyond 007 budgets.

**Constraints**: Research/monitoring only; dry-run may write features when archive+featuring on without Discord/Telegram; Complexipy ≤5; C901 ≤10; strict mypy/Pyright; Vulture; Black 100; no suppressions. Do not redefine Core readiness. Do not promote wash stats to Core. Burn-in DB never used as audit scratch. Domain naming: no internal-label identifiers.

**Scale/Scope**: One feature directory; extend `ingestor/archive/` Useful producers, readiness helpers, matrix contract, `trade_features` merge helper, tests. Own G-053 through converge. Out of scope: closing G-052; Optional catalog; Phase C–D; execution; G-050 KPI publish; mint/merge hunt.

## Constitution Check

*GATE: Passed before Phase 0 research; re-checked after Phase 1 design.*

| Rule | Evidence | Result |
|---|---|---|
| I. Research and monitoring only | FR-013; no execution surfaces. | Pass |
| II. Truthful, source-grounded contracts | Matrix + readiness gates; sibling Useful namespace; Data.md-normative fields; no fake arm ok. | Pass |
| III. End-to-end evidence | Fixtures + narrow disposable spot-check; quickstart scenarios. | Pass |
| IV. Safe effects and durable records | Dry-run delivery rules preserved; insert non-blocking (FR-012). | Pass |
| V. Compatibility / reproducibility | Extends 010 `trade_features` grain without breaking Core payload; migrations only if required. | Pass |
| Spec Kit workflow | Explicit `SPECIFY_FEATURE_DIRECTORY=specs/011-featured-useful-features`. | Pass |

No constitution exception is requested.

### Post–Phase 1 re-check

Design artifacts stay inside B.2 bounds, keep Core ownership on 010/G-052, keep G-050 KPI publish on 007, keep Phase C labels out, and require same-pass Useful rematerialize with Core. Gate remains **Pass**.

## Project Structure

### Documentation (this feature)

```text
specs/011-featured-useful-features/
├── spec.md
├── plan.md                 # this file
├── research.md             # Phase 0
├── data-model.md           # Phase 1
├── quickstart.md           # Phase 1
├── tasks.md                # Phase 2 ($speckit-tasks)
├── contracts/
│   ├── useful-coverage-matrix.md
│   ├── useful-readiness.md
│   └── useful-snapshots.md
├── checklists/
│   ├── requirements.md           # author-owned
│   └── b2-useful-features.md     # reviewer-owned requirements quality
└── evidence/               # disposable spot-check receipts (later)
```

### Source Code (repository root)

```text
src/polymarket_insider_tracker/
├── ingestor/archive/
│   ├── trade_features.py          # add merge_useful_payload; same-pass fully_enriched
│   ├── core_snapshot_build.py     # extend builder to call Useful wave(s)
│   ├── useful_producers.py        # NEW: staged Useful field producers
│   ├── useful_readiness.py        # NEW: analysis-readiness helpers
│   ├── useful_clocks.py           # NEW (wave 1): hour_et / weekday / off_hours / secs_since_market_open
│   └── useful_market_counts.py    # NEW (wave 1): trades_10m/_1h, unique_traders_24h, …
└── storage/
    └── models.py                  # only if matrix requires new columns
tests/ingestor/
├── test_useful_*.py               # matrix cover, producers, readiness, rematerialize
scripts/                           # optional disposable Useful spot-check (later)
alembic/versions/                  # only if schema changes required
```

**Structure Decision:** Single-package extension of `ingestor/archive/` beside Core (research.md Decision 1). No new application top-level tree.

## Useful field validation waves

| Wave | Timing | Scope |
| --- | --- | --- |
| **U0** | Every PR / CI touching Useful | Matrix exact cover; `test_useful_*` fixtures |
| **U1** | After matrix + first producer wave | Tape/clock + simple market-count Useful fixtures + rematerialize same-pass |
| **U2** | After lifetime/hydrate Useful producers | Stratified hydrate fixtures; dual-listed Core citations |
| **U3** | After wash-ex / λ Useful producers | Persist-early + gated-readiness fixtures; disposable spot-check for wash/match-once |
| **U4** | After cross-wallet / funding-cluster Useful | Fail-closed without exact funding / identity |

G-053 Closed requires matrix ready-or-locked-gates **and** U1–U4 complete for every non-gated `ready` producer.

## Complexity Tracking

No constitution violations requiring justification. Cognitive complexity ≤5 and C901 ≤10 remain hard gates for new Useful modules (split producers by family as in Core).
