# Data Model: Funding Token Label

**Feature**: `012-funding-token-label` | **Date**: 2026-12-18

## Entities

### InboundTransfer (in-memory, transfer_logs)

| Field | Type | Notes |
|---|---|---|
| `funder` | str | checksum/lower address (existing) |
| `amount_usdc` | Decimal | 6-decimal USDC units (existing) |
| `block_number` | int | existing |
| `tx_hash` | str | existing |
| `token` | str | **new** — ERC-20 contract address for this Transfer (lowercased) |

Validation: `token` required for rows produced by `_scan_token` / `_inbound_from_log` in this slice. Sort/merge of bridged+native results must preserve `token`.

### Funding proof (`proxy_funding.payload`)

Existing transfer_logs proof keys unchanged. **Additive:**

| Key | When present | Values |
|---|---|---|
| `first_funding_token` | Earliest **external** inbound has a mapped `token` | Exactly `USDC.e` \| `native USDC` \| `pUSD` |
| `writer_schema` | always | Remains `transfer_logs_v3` |

Omit `first_funding_token` (or leave null) when: no external inbound; token unmapped; non–transfer_logs proof without mappable token.

Related existing keys (unchanged semantics): `first_funder`, `first_funding_usdc`, `first_funding_exact`, capital-kind / protocol sidecars.

### Useful field (read path — no schema change)

| Path | Behavior |
|---|---|
| `trade_features.payload.useful.fields.first_funding_token` | String label when status `ok` |
| `...field_status.first_funding_token` | `gated_funding_cluster` \| `funding_token_missing` \| `ok` |

## Label map (normative for 012 emit)

| Token address source | Label |
|---|---|
| `USDC_BRIDGED` | `USDC.e` |
| `USDC_NATIVE` | `native USDC` |
| pUSD (not scanned in 012) | `pUSD` reserved — do not emit |

## Lifecycle

1. Scan Transfer logs per known token → `InboundTransfer` rows with `token`.
2. Split external vs protocol; pick earliest external as today.
3. On external hit proof: set `first_funding_token` from map(first.token) when mapped.
4. Persist `proxy_funding`; later FE Useful rematerialize reads key via existing `_funding_fields`.
5. Historical rows without key: stay `funding_token_missing` until funding refresh rewrite (no mass backfill).

## Deferred entity work (not 012)

- Canonical Polygon **pUSD** contract constant + inclusion in scan token tuple + emit `pUSD` (G-055 follow-on).
