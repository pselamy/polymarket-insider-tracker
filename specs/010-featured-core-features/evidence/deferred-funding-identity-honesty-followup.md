# Follow-up: funding identity Core honesty (deferred)

**Logged:** 2026-12-04 (post soak / b.v8 smell-test)  
**Status:** honesty closed under `b.v9` (`identity_not_produced`); population still open  
**Matrix:** `gated_wallet_funding` (`owner_address`, `wallet_type`, `wallet_created_at`)

## Smell

On featuring-audit `b.v8` (n=1017), Core always had:

- `owner_address` / `wallet_type` / `wallet_created_at` = null
- `field_status=ok` for each

Smell-test initially blamed hydrate `hit` (177 rows). That was wrong.

## Actual wiring (no mapping bug)

Core copies these from **`proxy_funding` columns**, not from wallet hydrate:

- `core_snapshot_build._wallet_funding_result` → `funding.owner_address` / `wallet_type` / `wallet_created_at`
- `produce_wallet_funding_core` emits them as-is and stamps **every** field `FIELD_OK`

Hydrate `hit` payloads are Data API lifetime stats only (`trade_count`, `first_trade_ts`, …) and never carry owner/type/created.

Transfer lookup does **not** discover identity; `_with_prior_identity` only carries forward prior `proxy_funding` values. With Dune/creation deferred (2026-12-04 V4 freeze), those columns stay null → Core stays null.

## What is deferred vs what to fix later

| Item | Now | Later fix |
| --- | --- | --- |
| Populate owner / type / created | Deferred (Dune / creation path; see A-014) | Implement creation writer; persist onto `proxy_funding`; rematerialize |
| Honesty when identity was never produced | **Done in `b.v9`** (`identity_not_produced`) | Producer stamps explained reason instead of `ok`+null while creation/owner columns are absent |
| Misread hydrate hit ⇒ identity | Documentation only | Keep matrix/comments clear: identity ≠ hydrate |

## Acceptance when picked up

1. ~~Reason code listed in `core-field-honesty.md` + `core_bias`.~~ **Done (`b.v9`).**
2. ~~Producer emits that reason (not `ok`) for null identity when funding/creation has not supplied columns.~~ **Done.**
3. After creation writer lands: non-null Core identity on rows with populated `proxy_funding` columns; `ok` only when values are definitionally present or truly sparse-by-contract.
4. Primary-analysis gate docs still require per-field `ok` for identity inputs.

## Related

- Smell-test register IDs **S-004** / **S-015**: [`soak-core-smell-test-followups-20261204.md`](./soak-core-smell-test-followups-20261204.md)
- Freeze deferral: `core-field-validation-audit.md` (2026-12-04 V4 — deferred Dune creation / `funding_route`)
- Ops backlog: `specs/007-featured-enrichment/evidence/deferred-ops-audit-backlog.md` A-014
- Sibling honesty pattern: funding block-time attach had real clocks missing under `ok`; clocks were a producer bug (fixed). Identity nulls are deferred scope + honesty gap.
