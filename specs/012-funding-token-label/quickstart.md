# Quickstart: Funding Token Label

**Feature**: `012-funding-token-label`  
**Activate**: `SPECIFY_FEATURE_DIRECTORY=specs/012-funding-token-label`

## Prerequisites

- Repo synced on branch `012-funding-token-label` (or main after merge).
- `uv` / `.venv` with locked deps (Python 3.11–3.13).
- For live proof only: disposable DB + `.env.featuring-audit` (never burn-in).

## Deterministic validation

```bash
.venv/bin/python -m pytest tests/ingestor/test_funding_transfer.py tests/ingestor/test_useful_funding_cluster.py -q
```

**Expect**:
- External first inbound on bridged USDC → proof `first_funding_token == "USDC.e"`.
- External first inbound on native USDC → `"native USDC"`.
- Miss / protocol-only → key absent or null; exactness/amounts unchanged vs pre-012 fixtures.
- Useful: labeled proof → `ok` + label; funder-ready without token → `funding_token_missing` (never `ok`+null).

## Disposable rematerialize proof (FR-007)

1. Point featuring-audit at scratch DB with latch.
2. Ensure at least one wallet gets a **fresh** transfer_logs funding hit after the writer change (refresh/enrich path—not mass backfill).
3. Rematerialize `fully_enriched` Useful for a trade on that wallet.
4. Assert Useful `field_status.first_funding_token == "ok"` and value ∈ {`USDC.e`,`native USDC`}.
5. Assert cohort has **0** `ok`+null for that field.
6. Append receipt under `specs/012-funding-token-label/evidence/`.

## Deferred check (not a 012 fail)

Confirm G-055 / README still list **pUSD scan expansion** as follow-on; 012 must not emit `pUSD`.
