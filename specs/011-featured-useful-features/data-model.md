# Data Model: Featured Useful Features (011)

**Date**: 2026-12-17  
**Spec**: [spec.md](./spec.md)  
**Research**: [research.md](./research.md)

## Entities

### 1. Useful coverage matrix row (contract artifact)

Logical entity owned by `contracts/useful-coverage-matrix.md` (and a machine-checkable companion if tasks add one).

| Attribute | Type | Notes |
| --- | --- | --- |
| `data_md_ref` | string | Stable Data.md citation (§ + field name) |
| `field_name` | string | Domain identifier (no internal-label names) |
| `priority` | enum | Always `Useful` for this matrix |
| `storage_owner` | enum | `trade_features.useful` \| `trades` \| `markets` \| `other_native` \| `dual_listed_core` |
| `producer` | string | Module/function owning computation, or `native` / `core_owned` |
| `analysis_readiness` | enum | See useful-readiness contract |
| `gate_reason` | string \| null | Required when not `ready` / `dual_listed_core` |
| `wave` | enum | `U1`…`U4` validation wave |
| `notes` | string | Dual-list, denorm deferral, etc. |

**Invariant:** Every Data.md Priority=`Useful` row in §§1–6 appears exactly once. No Optional / Core-only rows.

### 2. `trade_features` row (existing; extended payload)

Unchanged primary key / identity / `feature_version` / fingerprint / order-as-of from 007/010.

**Payload shape (extended):**

```json
{
  "core": {
    "status": "...",
    "fields": { },
    "field_status": { }
  },
  "useful": {
    "status": "ready | partial | gated | error | absent",
    "fields": {
      "hour_et": 14,
      "weekday": 2
    },
    "field_status": {
      "hour_et": "ok",
      "weekday": "ok",
      "lambda_proxy": "deferred"
    }
  }
}
```

| Attribute | Rules |
| --- | --- |
| `useful` | Sibling of `core`; omit only before first Useful materialization attempt (`absent` via readiness helpers if needed) |
| `useful.status` | Rollup of field-level materialization, **not** a substitute for per-field analysis readiness |
| `useful.fields` | JSON-serializable scalars/objects; wash/λ may be present while gated |
| `useful.field_status` | Per-field materialization honesty (`ok`, `missing`, `deferred`, `error`, …) |

**Invariant:** Writing `useful` MUST NOT clear or rewrite `core` except when same-pass rematerialize intentionally refreshes both.

### 3. Useful analysis readiness (derived view)

Not necessarily a DB column. Computed from matrix + `field_status` + gate inputs (wash-ex complete, λ series, funding exactness, hydrate, identity).

| Field | Values |
| --- | --- |
| per-field readiness | `ready`, `gated_wash`, `gated_lambda`, `gated_funding_cluster`, `gated_hydrate`, `gated_identity`, `not_ready`, `dual_listed_core` |

Exposed to tests and any future audit exporter; must not silently coerce gated → ready.

### 4. Native grain facts (no mandatory mirror)

Examples (exact list from matrix inventory):

- Trade-level timestamps / sides already on `trades`
- Market-level open time / category already on `markets`

**Rule:** Matrix cites native owner; Useful payload may omit. Later denormalized copies are explicit matrix note + task, not default.

### 5. Dual-listed Core fields

Fields that Data.md marks Useful-adjacent but Core already owns for analysis (e.g. first-trade / lifetime flags owned in 010):

- Matrix `storage_owner = dual_listed_core`
- Analysis readiness `dual_listed_core`
- Useful payload SHOULD NOT publish a competing value

## Relationships

```text
Data.md Useful row
    └── matrix row (1:1 exact cover)
            ├── native grain column (optional)
            └── trade_features.payload.useful.fields[field] (optional)

trade_features row
    ├── payload.core          (010 / G-052)
    └── payload.useful        (011 / G-053)

fully_enriched rematerialize
    └── single pass: core merge → useful merge → persist
```

## State transitions (Useful payload)

| From | Event | To |
| --- | --- | --- |
| (no useful key) | First Useful materialize | `status=partial\|ready\|gated`, fields populated |
| any | Producer updates field | field + field_status updated; status re-rolled |
| any | `fully_enriched` rematerialize | Core + Useful rewritten same pass |
| gated fields present | Gate inputs complete | analysis readiness → `ready` (field values may be unchanged) |
| any | Producer error | `field_status=error`; readiness `not_ready`; no fake ok |

## Validation rules

1. Matrix exact cover vs Data.md Useful inventory (CI).
2. `merge_useful_payload` preserves unrelated payload keys and `core`.
3. Rematerialize fixture asserts Core and Useful timestamps/versions advance together.
4. Wash/λ: fields may be non-null while readiness remains gated_*.
5. Cross-wallet / funding-cluster: no `ready` without exact funding / required identity.
6. No secrets in Useful fields or logs.
7. Domain naming for all new identifiers.

## Migrations

**Default:** none.  
**If required:** Alembic revision adding only matrix-proven columns on native grains; never use burn-in DB for experiments; never downgrade configured app DB.

## Implement note (2026-12-17)

Useful delivery is **payload-only** on existing `trade_features` (`merge_useful_payload`). Native facts (`observed_at`, `neg_risk`, `event_outcome_count`) stay matrix-cited on `trades`/`markets` without mandatory Useful mirrors. No Alembic revision in this slice.
