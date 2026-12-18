# Feature Specification: Funding Token Label (transfer_logs)

**Feature Branch**: `012-funding-token-label`

**Created**: 2026-12-18

**Status**: Clarified — ready for plan

**Input**: User description: "Populate proxy_funding.first_funding_token from transfer_logs for the first external USDC deposit (USDC.e / native USDC / pUSD) so Useful first_funding_token can become ok instead of funding_token_missing when funder-ready."

## Clarifications

### Session 2026-12-18 (specify defaults)

- Q: New slice vs reopen 007/011? → A: **New narrow slice `012`.** 011/G-053 stays Closed (Useful honesty already emits `funding_token_missing`). 007 remains owner of broader enrichment/G-047–051; this slice only owns token-label population on the existing transfer_logs funding proof.
- Q: Backfill historical `proxy_funding` rows? → A: **Forward + rematerialize path only.** New/refreshed funding writes MUST include the label when knowable. Mass rewrite of all historical rows is out of scope; disposable rematerialize/spot-check MAY prove FE Useful flips to `ok` after a fresh funding hit.
- Q: Expand log scan to pUSD in this slice? → A: **Superseded by clarify** — see Session 2026-12-18 (clarify) pUSD scan decision.

### Session 2026-12-18 (clarify)

- Q: Which exact strings should `first_funding_token` use when the first external deposit is a known collateral token? → A: **Closed set only:** `USDC.e`, `native USDC`, `pUSD` (Data.md display names). No address-only primary value; no dual-write required in this slice.
- Q: When first-fund evidence comes from a path that has no token (for example Dune curated first fund), what should happen to `first_funding_token`? → A: **Null unless that proof already carries a mappable token; never invent.** Non–transfer_logs proofs are not forced through a rescan solely for the label.
- Q: Should this slice expand the transfer_logs scan to include pUSD, or only label tokens already scanned? → A: **Label USDC.e + native USDC only; pUSD scan expansion out of 012 scope.** Vocabulary still reserves `pUSD`. The pUSD scan miss MUST be logged as an explicit deferred follow-on (gap / plan todo)—not silent—so a later step can lock the canonical Polygon pUSD contract and add it to eth_getLogs.
- Q: How should the funding proof advertise that `first_funding_token` may now be present? → A: **Additive under existing `transfer_logs_v3`** (no writer_schema bump for this optional label).

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Funding proof carries first deposit token (Priority: P1)

As a researcher, when transfer_logs finds an exact external first funder, the funding proof also records which collateral token that first external deposit used, so Useful `first_funding_token` is a real label—not permanently `funding_token_missing`.

**Why this priority**: Useful already gates honestly (`funding_token_missing` when funder-ready but token absent). Without the writer populating the label, every funding-ready wallet stays analysis-incomplete for this Data.md Useful row.

**Independent Test**: Given a fixture or disposable wallet with a known first external USDC.e (or native) Transfer, a funding hit payload includes `first_funding_token` with the locked label; Useful rematerialize shows `field_status.first_funding_token=ok` and the same label.

**Acceptance Scenarios**:

1. **Given** a transfer_logs funding hit with ≥1 external inbound, **When** the funding proof is written, **Then** `first_funding_token` is present as a non-empty stable label for the token of the earliest external inbound.
2. **Given** that funding row and a `fully_enriched` Useful rematerialize, **When** the funding-cluster gate is ready, **Then** Useful `first_funding_token` is `ok` with that label (not `funding_token_missing`, not `ok`+null).
3. **Given** funding that is not external-funder ready (miss / protocol-only / gated), **When** Useful is materialized, **Then** `first_funding_token` stays under the existing funding-cluster gate behavior (no new overclaim).

---

### User Story 2 - Labels are stable and auditable (Priority: P1)

As a research operator, token labels are a small closed vocabulary tied to known collateral contracts, so cohort joins and documentation stay comparable across wallets and soaks.

**Why this priority**: Free-form strings or raw addresses alone make Useful hard to analyze; silent wrong labels (e.g. inventing pUSD without scanning it) are worse than `funding_token_missing`.

**Independent Test**: Matrix/fixture table maps each scanned contract → label; unknown contract never invents a Data.md name; decode failure leaves token null with honest non-`ok` status upstream of Useful.

**Acceptance Scenarios**:

1. **Given** the earliest external inbound on the bridged USDC contract, **When** labeled, **Then** `first_funding_token` equals exactly `USDC.e`.
2. **Given** the earliest external inbound on native USDC, **When** labeled, **Then** `first_funding_token` equals exactly `native USDC`.
3. **Given** an inbound on a contract not in the locked label map, **When** proof is written, **Then** the writer does not emit `USDC.e`, `native USDC`, or `pUSD`; token remains absent/null (Useful stays `funding_token_missing` or gated as today).
4. **Given** 012 scope (pUSD not scanned), **When** proofs are written, **Then** `pUSD` is never emitted; emitting `pUSD` is reserved for the deferred scan follow-on (G-055 / T020), not this slice.

---

### User Story 3 - No regression to funding exactness or Core amounts (Priority: P2)

As a platform owner, adding the token label must not weaken `first_funding_exact`, capital-kind split, or Core `first_funding_usdc` honesty.

**Why this priority**: Token is Optional Useful metadata beside Core amount; exactness and USDC notional remain the primary funding honesty contracts (007/010).

**Independent Test**: Existing funding transfer / Core funding fixtures stay green; exactness and amount fields unchanged for the same inbound set.

**Acceptance Scenarios**:

1. **Given** a fixture suite covering hit / miss / protocol-only / truncated walks, **When** token labeling is enabled, **Then** `first_funding_exact`, funder addresses, and `first_funding_usdc` match pre-change expectations for those fixtures.
2. **Given** Core wallet-funding materialization, **When** token is added to the funding payload, **Then** Core readiness and `first_funding_usdc` behavior are unchanged.

---

### Edge Cases

- Multiple tokens in the lookback window: label follows the **earliest external** inbound by block/log order already used for `first_funder`, not the largest deposit.
- Bridged vs native both present: earliest external wins; the other token is not written as `first_funding_token`.
- Truncated / pruned / non-exact walks: still attach token when an external first inbound exists; exactness flags stay independent.
- Historical funding rows without the key: Useful continues `funding_token_missing` until a refresh rewrite; no silent upgrade of stale payloads.
- pUSD: never emit `pUSD` in this slice (scan not expanded). Record the miss as a deferred follow-on (G-055 / T020) for a later step that locks the canonical contract and adds it to the log scan—not an in-slice acceptance path.
- Non–transfer_logs first-fund proof with no mappable token: leave `first_funding_token` null; do not invent or force a logs rescan for the label alone.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: The transfer_logs funding writer MUST attach `first_funding_token` on funding proofs whenever the earliest external inbound’s token is in the locked label map.
- **FR-002**: `first_funding_token` MUST be exactly one of `USDC.e`, `native USDC`, or `pUSD` when set—not a free string, raw address, or alternate spelling.
- **FR-003**: Token identity MUST be carried with each scanned inbound (or equivalent) so earliest-external selection cannot lose which contract produced the fill.
- **FR-004**: When the earliest external token cannot be labeled (unknown contract, decode failure, or a non–transfer_logs proof without a mappable token), the writer/proof MUST omit/null the field rather than invent a vocabulary name. Dune (or other) proofs MUST NOT invent labels; if they already carry a mappable token, FR-002 applies.
- **FR-004a**: This slice MUST NOT require a transfer_logs rescan solely to populate the token label before funding-ready / Useful acceptance.
- **FR-005**: Useful materialization MUST continue to treat missing token under a ready funding gate as `funding_token_missing` (011 honesty); once the label is present, Useful MUST surface `ok` + label without changing other funding-cluster gates.
- **FR-006**: Adding the label MUST NOT change `first_funding_exact`, external vs protocol split, or Core `first_funding_usdc` semantics.
- **FR-007**: Evidence MUST include deterministic writer/fixture coverage for USDC.e and native paths, plus a disposable featuring-audit (or equivalent scratch) rematerialize proof that Useful flips off `funding_token_missing` after a labeled funding hit.
- **FR-008**: This slice MUST NOT reopen G-053 acceptance, publish G-050 λ KPI, complete wash exclusions, or claim G-047–G-051 / G-052 Closed.
- **FR-009**: This slice MUST NOT add pUSD to the transfer_logs eth_getLogs set. Plan/tasks MUST record an explicit deferred follow-on (and keep G-055 notes honest) for locking a canonical Polygon pUSD contract and expanding the scan later; operators MUST be able to find that deferred item without reading code.
- **FR-010**: Proofs that gain `first_funding_token` MUST remain on writer_schema `transfer_logs_v3` (additive payload key only—no schema bump required for this slice).

### Key Entities

- **Funding proof (`proxy_funding` payload)**: Existing transfer_logs proof; gains optional `first_funding_token` beside `first_funder` / `first_funding_usdc`.
- **Inbound transfer**: Ordered external/protocol USDC transfer; must retain token identity through selection of earliest external.
- **Useful `first_funding_token`**: Sibling Useful field; analysis-ready only when funding-cluster ready **and** label present.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: On a disposable cohort with ≥1 funding-ready wallet after a labeled refresh, Useful `first_funding_token` is `ok` with a non-empty vocabulary label for **100%** of those funding-ready rows that have a mappable first external token.
- **SC-002**: **0** Useful rows show `ok` + null for `first_funding_token` after this slice (honesty regression guard).
- **SC-003**: Existing transfer_logs / Core funding fixture suites remain passing with unchanged exactness and amount assertions except for additive token expectations.
- **SC-004**: Operator can name, from docs + fixtures alone, the contract→label map (`USDC.e` / `native USDC` / `pUSD`) and when the field stays null.

## Assumptions

- Research-only; dry-run / disposable DB for live proof; no execution or notification delivery changes.
- 011 Useful producer path already reads `payload["first_funding_token"]` and honesty-codes absence—writer population is the missing piece.
- Current production scan set is USDC.e + native USDC; `pUSD` remains reserved vocabulary only. Scan expansion is a logged follow-on after 012, not soft in-scope work.
- Schema remains payload-evolving under existing `transfer_logs_v3` (additive `first_funding_token` key; no writer_schema bump)—no new Postgres column required unless plan proves otherwise.
- Does not replace Dune curated first-fund paths; when a non–transfer_logs proof lacks a mappable token, `first_funding_token` stays null (Useful `funding_token_missing` if funder-ready) without weakening exactness.
