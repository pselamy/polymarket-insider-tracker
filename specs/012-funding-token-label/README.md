# 012 — Funding Token Label

**Owns:** Persist `first_funding_token` on transfer_logs `proxy_funding` proofs so Useful can leave `funding_token_missing`.

**Status:** Spec clarified + **plan drafted** 2026-12-18 (`plan.md`, `research.md`, `data-model.md`, `contracts/`, `quickstart.md`).

**Does not own:** G-053 reopen; G-050 λ KPI; wash exclusions; G-047–G-051 / G-052 close; mass historical backfill; **pUSD eth_getLogs expansion** (deferred follow-on — logged under G-055 / plan).

**Deferred (must stay visible):** Lock canonical Polygon pUSD contract → add to transfer_logs scan → emit `pUSD` label. Plan/tasks MUST keep an explicit todo (FR-009).

Activate every Spec Kit command with:

```bash
SPECIFY_FEATURE_DIRECTORY=specs/012-funding-token-label
```
