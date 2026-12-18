# Contract: `first_funding_token` on transfer_logs proofs

**Owns**: Additive funding-proof key + label vocabulary for G-055 / slice 012  
**Does not own**: Useful gate vocabulary (011); Core `first_funding_usdc`; pUSD scan expansion (deferred)

## Proof key

| Key | Type | writer_schema | Required |
|---|---|---|---|
| `first_funding_token` | string | `transfer_logs_v3` (additive) | No — omit/null when unlabeled |

### Allowed values (when set)

Exact match only:

- `USDC.e`
- `native USDC`
- `pUSD` (reserved; **not emitted** by 012 writers until scan follow-on)

### Population rule (transfer_logs)

1. Build inbounds with per-row `token` contract address.
2. Select earliest **external** inbound (same ordering as `first_funder`).
3. If `token` ∈ `{USDC_BRIDGED → USDC.e, USDC_NATIVE → native USDC}`, set the label.
4. Otherwise omit/null — never invent a vocabulary name.

### Non–transfer_logs proofs

- Do not invent labels.
- Preserve a pre-existing mappable `first_funding_token` if already present.
- No forced transfer_logs rescan solely for this field.

## Useful read contract (unchanged producers)

| Useful status | Meaning |
|---|---|
| `gated_funding_cluster` | Funding-cluster gate not ready |
| `funding_token_missing` | Gate ready; proof lacks non-empty token string |
| `ok` | Gate ready; value is one of the allowed strings |

`ok` + null is forbidden (011 honesty).

## Compatibility

- Must not change `first_funding_exact`, external/protocol split, or `first_funding_usdc`.
- Must not bump `writer_schema` for this key alone.

## Deferred follow-on (visible)

Lock canonical Polygon pUSD contract → add to transfer_logs scan → allow emit `pUSD`. Tracked on G-055 + slice README; plan/tasks MUST keep an explicit todo.
