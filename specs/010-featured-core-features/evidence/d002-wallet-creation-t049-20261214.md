# D-002 / T049 — On-chain `wallet_created_at` writer (2026-12-14)

**Approach:** binary-search first block where `eth_getCode(proxy)` is non-empty; map block → timestamp; persist via `append_proxy_funding.wallet_created_at`. Owner/type remain Dune-deferred (`identity_not_produced` until present).

**Code**
- [`wallet_creation.py`](../../../src/polymarket_insider_tracker/ingestor/archive/wallet_creation.py) — `resolve_wallet_created_at`
- [`funding_transfer.py`](../../../src/polymarket_insider_tracker/ingestor/archive/funding_transfer.py) — resolve before genesis bound; carry onto `FundingLookupResult`
- Core: negative `secs_funding_to_first_bet` withheld under inexact funding → `inexact_funding_clock`

**Pass:** unit (`test_wallet_creation.py`, secs guard in `test_wallet_funding_core.py`). Live: `first_funding_exact=true` > 0 and non-null `wallet_created_at` on new dims after RPC budget raise (featuring-audit `RPC_CAP=64`). Cluster ready-flip still gated on exact volume (S-008).

## Soak13 follow-up (2026-12-14)

**Symptom:** creation path logged `InvalidAddress` / `rpc_failed`; FE `wallet_created_at` **0/392**.

**Cause:** `eth_getCode` was called with the raw `proxy_wallet` string. Lowercased DB addresses are fine; **mixed-case non-EIP-55** addresses raise web3 `InvalidAddress`.

**Fix:** `checksum_evm_address` (`evm_ids.py`) before `resolve_wallet_created_at` / `_CodeScanner.has_code`. Invalid inputs short-circuit as `reason=invalid_address` without burning RPC.
