# T018 disposable rematerialize — 2026-12-18

**DB**: `featuring_audit_scratch` (scratch only)
**feature_version**: `b.v20`

## Primary proof

- observation `10045fc34b6b6a1c1d3a9169b6c5fe475f6cf4d2d0a2635c1bb6d5f4b5cb5215`
- wallet `0x9a3fa403a6666eef75f92f181fcf13f9c051914a`
- funding proof `first_funding_token` = `USDC.e`
- Useful `field_status.first_funding_token` = `ok`
- Useful value = `USDC.e`

## Stale ok+null cleanup

- observation `777be3161403ade54b3a269818c2571c50dadd0efaae508c671ec1d60143d0b9` (pre-honesty FE row)
- after refresh/rematerialize: status=`ok` value=`native USDC`

## Cohort (`fully_enriched` @ feature_version)

- fe_rows=1722
- ok_labeled=2
- ok_null=0 (must be 0)
- funding_token_missing=0

## Pass gates

```json
{
  "primary_ok_label": true,
  "ok_null_zero": true,
  "ok_labeled_ge1": true,
  "no_pusd": true
}
```

Machine receipt: [`t018-rematerialize-20261218.json`](./t018-rematerialize-20261218.json)

