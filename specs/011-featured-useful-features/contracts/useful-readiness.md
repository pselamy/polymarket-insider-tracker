# Contract: Useful Analysis Readiness

**Slice**: 011-featured-useful-features  
**Related**: [useful-coverage-matrix.md](./useful-coverage-matrix.md), [data-model.md](../data-model.md)

## Purpose

Define fail-closed analysis-facing readiness for Priority=`Useful` fields. Distinct from Core readiness (010) and from per-field materialization `field_status`.

## Vocabulary

| Value | May claim Useful analysis? | When |
| --- | --- | --- |
| `ready` | yes | Inputs complete; gates clear; value honest |
| `gated_wash` | no | Wash-trading exclusions incomplete |
| `gated_lambda` | no | λ inputs / series incomplete |
| `gated_funding_cluster` | no | Exact funding / cluster inputs missing |
| `gated_hydrate` | no | Lifetime/hydrate completeness missing |
| `gated_identity` | no | Required identity linkage missing |
| `not_ready` | no | Other missing/error/unknown |
| `dual_listed_core` | n/a (Core owns claim) | Field’s analysis owner is Core |

## Materialization vs readiness

| Layer | Lives in | Meaning |
| --- | --- | --- |
| `payload.useful.field_status` | DB JSON | Did we write / defer / error this field? |
| analysis readiness | derived / exporter / tests | May Priority=Useful analysis use it? |

**Wash / λ rule (FR-007):** Producers MAY write numeric/object fields when partial inputs exist (`field_status` may be `gated_wash` / `gated_lambda` while values are non-null). Analysis readiness MUST remain gated until exclusions/inputs are complete. Never promote wash stats into Core in this slice.

**Funding-cluster counterparties:** Tape `counterparty_wallets` MAY persist early as values, but `field_status` MUST follow funding-cluster readiness (`gated_funding_cluster` until exact-funding gate clears)—do not mark `ok` merely because a tape list is non-empty.

## Fail-closed rules

1. Missing gate evidence ⇒ gated_* or `not_ready`, never `ready`.
2. `field_status=error` ⇒ `not_ready` for that field.
3. Funding-cluster / cross-wallet ⇒ no `ready` without exact funding when the field requires it; no inferred substitute marked ready.
4. Identity-required fields ⇒ `gated_identity` until linkage present.
5. Dual-listed Core fields ⇒ `dual_listed_core`; Useful MUST NOT advertise a competing ready value.
6. Useful presence MUST NOT change Core readiness enums or Core `field_status` semantics.

## Rollup `payload.useful.status`

Informational materialization rollup only:

| status | Meaning |
| --- | --- |
| `absent` | No useful key yet |
| `partial` | Some fields written |
| `gated` | All written fields still analysis-gated (optional rollup) |
| `ready` | All matrix-required Useful fields for this row that should be ready are ready |
| `error` | Blocking producer error |

Rollup `ready` does not waive per-field gates in tests: assert per-field readiness for gated families.

## Test obligations

- Fixtures for each gated_* value.
- Property: wash/λ field present + gated readiness.
- Property: funding-cluster never ready without exact funding fixture.
- Property: Core readiness unchanged when Useful merge runs.
