# Funding block-time attach fix (2026-12-04)

## Symptom (smell-test)

On featuring-audit `b.v8` Core (n=1017):

- `first_funded_at`, `last_deposit_at`, `secs_funding_to_first_bet`, `last_deposit_to_trade_secs` were **0% non-null**
- Among `funding_lookup=hit` rows, payloads still had `first_funded_block` / funder / `last_deposit_usdc`
- Core `field_status` remained `ok` for the null clocks (false-complete honesty)

## Root cause (confirmed live)

1. Transfer arm writes block numbers via `eth_getLogs`, then `_attach_block_times` resolves clocks via `eth_getBlock`.
2. Lightweight funding `AsyncWeb3` had no Polygon POA middleware.
3. `get_block` failed with `ExtraDataLengthError` (Polygon `extraData` > 32 bytes).
4. `_block_timestamp` caught all exceptions and returned `None` → clocks never persisted.

Live pre-fix probe (`POLYGON_RPC_URL=https://polygon-bor.publicnode.com`, block `98390267`): attach left payload unchanged; raw `get_block` raised `ExtraDataLengthError`.

## Fix landed

- `install_polygon_poa_middleware` injects `ExtraDataToPOAMiddleware` in `funding_transfer._scanner_for_rpc`
- Warning logs on funding block/head RPC failures (no longer silent)
- `_timestamp_seconds` coerces int-like timestamps
- Tests: `tests/ingestor/test_funding_transfer.py` (POA install, timestamp parse, attach writes ISO clocks)

Live post-fix probe on the same block wrote:

- `first_funded_at=2026-12-03T09:41:29+00:00`
- `last_deposit_at=2026-12-03T09:41:29+00:00`

## Confirm on next featuring-audit run

**2026-12-04 live attach reconfirm (code path):** `install_polygon_poa_middleware` + `_attach_block_times` against `polygon-bor.publicnode.com`:

- block `98390267` → `first_funded_at`/`last_deposit_at`=`2026-12-03T09:41:29+00:00`
- featuring-audit hit block `98327247` (`0x56c9…`) → `2026-12-02T07:25:55+00:00`

Raw `eth_getBlock` succeeds with POA middleware (no `ExtraDataLengthError`). Scratch DB still shows **365 hits / 0 clocks / 0 `transfer_logs_v2`** — stored rows need Transfer re-lookup to persist clocks.

**Still required on next enrich/rematerialize window:**

1. New `proxy_funding` rows with `writer_schema=transfer_logs_v2` and `funding_lookup_status=hit`
2. For those hits: `payload ? 'first_funded_at'` and `payload ? 'last_deposit_at'` whenever `first_funded_block` is set
3. Rematerialized / newly featured Core under `b.v9`: non-null clocks / `secs_*` when inputs allow; if clocks still missing with block/tx present, Core must stamp `funding_clock_missing` (not `ok`)
4. No repeated `funding block timestamp RPC failed ... ExtraDataLengthError` warnings for ordinary Polygon blocks

Stale `transfer_logs_v1` hits without clocks are expected until re-lookup (v1 is non-reusable when the Transfer runner is present).
