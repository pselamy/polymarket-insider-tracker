"""Transfer-log funding lookup helpers for the archive funding arm."""

from __future__ import annotations

import logging
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from typing import TYPE_CHECKING

from sqlalchemy import select

from polymarket_insider_tracker.ingestor.archive.enrichment import ArmContext, BudgetLedger
from polymarket_insider_tracker.ingestor.archive.funding_sync import FundingLookupResult
from polymarket_insider_tracker.profiler._funding_rpc import (
    USDC_BRIDGED,
    USDC_NATIVE,
    TransferLogScanner,
    parse_transfer_log,
)
from polymarket_insider_tracker.storage.models import ProxyFundingModel

if TYPE_CHECKING:
    from polymarket_insider_tracker.profiler.rpc_handle import Web3Handle

__all__ = [
    "FUNDING_TOKEN_NATIVE_USDC",
    "FUNDING_TOKEN_USDC_E",
    "InboundTransfer",
    "POLYMARKET_PROTOCOL_CONTRACTS",
    "WRITER_SCHEMA",
    "build_transfer_funding_runner",
    "funding_payload_has_protocol_funder",
    "funding_token_label",
    "install_polygon_poa_middleware",
    "lookup_funding_from_transfers",
    "transfers_to_funding_result",
]

logger = logging.getLogger(__name__)

_TOPIC_ADDR_OFFSET = 12
_POLYGON_BLOCK_SECONDS = 2
WRITER_SCHEMA = "transfer_logs_v3"
# One external deposit from each end of the window. Protocol payouts do not count.
_ENDPOINT_LIMIT = 1
# Process-local eth_getBlock timestamps for funding clocks (same block → one RPC).
_BLOCK_TS_CACHE: dict[int, int] = {}
_BLOCK_TS_CACHE_MAX = 4096
CAPITAL_KIND_EXTERNAL = "external"
CAPITAL_KIND_PROTOCOL_ONLY = "protocol_only"
CAPITAL_KIND_NO_USDC = "no_usdc_in_window"
FUNDING_TOKEN_USDC_E = "USDC.e"
FUNDING_TOKEN_NATIVE_USDC = "native USDC"

# Polymarket settlement/exchange contracts whose outbound USDC transfers are
# bet payouts/redemptions rather than external wallet funding.
POLYMARKET_PROTOCOL_CONTRACTS: frozenset[str] = frozenset(
    {
        "0x4d97dcd97ec945f40cf65f87097ace5ea0476045",  # ConditionalTokens (CTF)
        "0x4bfb41d5b3570defd03c39a9a4d8de6bd8b8982e",  # CTFExchange
        "0xc5d563a36ae78145c45a50134d48a1215220f80a",  # NegRiskCTFExchange
        "0xd91e80cf2e7be2e162c6513ced06f1dd0da35296",  # NegRiskAdapter
        "0xc417fd8e9661c0d2120b64a04bb3278c17e99db1",  # Polymarket settlement proxy
    }
)


def funding_payload_has_protocol_funder(payload: object | None) -> bool:
    """True when payload first/last funder is a Polymarket protocol contract."""
    if not isinstance(payload, dict):
        return False
    for key in ("first_funder", "last_funder"):
        funder = payload.get(key)
        if isinstance(funder, str) and funder.lower() in POLYMARKET_PROTOCOL_CONTRACTS:
            return True
    return False


@dataclass(frozen=True)
class InboundTransfer:
    funder: str
    amount_usdc: Decimal
    block_number: int
    tx_hash: str
    token: str


def funding_token_label(token: str) -> str | None:
    """Map a scanned collateral contract to the locked Data.md display label."""
    key = token.lower()
    if key == USDC_BRIDGED.lower():
        return FUNDING_TOKEN_USDC_E
    if key == USDC_NATIVE.lower():
        return FUNDING_TOKEN_NATIVE_USDC
    return None


def _first_funding_token_fields(first: InboundTransfer) -> dict[str, str]:
    label = funding_token_label(first.token)
    if label is None:
        return {}
    return {"first_funding_token": label}


@dataclass(frozen=True)
class _GenesisBound:
    created_at: datetime | None
    creation_block: int | None
    from_block: int | str
    creation_in_window: bool
    exactness_reason: str


@dataclass(frozen=True)
class _ScanChunk:
    transfers: list[InboundTransfer]
    truncated: bool
    pruned: bool
    covered_from_block: int | None
    covered_full: bool = False


def build_transfer_funding_runner(
    rpc_url: str,
    *,
    fallback_rpc_url: str | None = None,
    max_lookback_blocks: int | None = None,
):
    """Build an archive funding runner over a lightweight AsyncWeb3 Transfer scanner.

    ``eth_getLogs`` prefers a non-Alchemy endpoint when ``fallback_rpc_url`` is set
    (see :func:`select_funding_logs_rpc_url`) to spare Alchemy compute units.
    Creation ``eth_getCode`` and its block timestamp stay on ``rpc_url``.
    """
    from polymarket_insider_tracker.ingestor.archive.funding_sync import FundingLookupRunner
    from polymarket_insider_tracker.profiler._funding_rpc import DEFAULT_MAX_LOOKBACK_BLOCKS

    lookback = DEFAULT_MAX_LOOKBACK_BLOCKS if max_lookback_blocks is None else max_lookback_blocks
    scanner, creation = _funding_scan_hosts(rpc_url, fallback_rpc_url, max_lookback_blocks=lookback)

    async def _run(context: ArmContext) -> FundingLookupResult:
        return await lookup_funding_from_transfers(context, scanner=scanner, creation=creation)

    typed: FundingLookupRunner = _run
    return typed


def _rpc_host_label(url: str) -> str:
    """Short host label for ops logs (no credential path)."""
    from urllib.parse import urlparse

    host = urlparse(url).hostname
    return host or "unknown"


def _funding_scan_hosts(
    rpc_url: str,
    fallback_rpc_url: str | None,
    *,
    max_lookback_blocks: int,
) -> tuple[TransferLogScanner, TransferLogScanner]:
    """Log scans may leave Alchemy. Creation code search stays on the primary URL."""
    from polymarket_insider_tracker.ingestor.archive.funding_logs_endpoint import (
        select_funding_logs_rpc_url,
    )

    logs_url = select_funding_logs_rpc_url(rpc_url, fallback_rpc_url)
    logger.info(
        "funding_logs_rpc selected host=%s alchemy_primary=%s",
        _rpc_host_label(logs_url),
        "alchemy.com" in rpc_url.lower(),
    )
    scanner = _scanner_for_rpc(logs_url, max_lookback_blocks=max_lookback_blocks)
    if logs_url == rpc_url:
        return scanner, scanner
    logger.info("funding_creation_rpc selected host=%s", _rpc_host_label(rpc_url))
    creation = _scanner_for_rpc(rpc_url, max_lookback_blocks=max_lookback_blocks)
    return scanner, creation


def _scanner_for_rpc(rpc_url: str, *, max_lookback_blocks: int) -> TransferLogScanner:
    from web3 import AsyncWeb3

    w3 = AsyncWeb3(AsyncWeb3.AsyncHTTPProvider(rpc_url))
    install_polygon_poa_middleware(w3)
    return TransferLogScanner(
        _LightweightRpcHost(w3, provider_label=_rpc_host_label(rpc_url)),
        max_lookback_blocks=max_lookback_blocks,
    )


def install_polygon_poa_middleware(w3: object) -> None:
    """Enable eth_getBlock on Polygon (POA extraData > 32 bytes)."""
    from web3.middleware import ExtraDataToPOAMiddleware

    onion = getattr(w3, "middleware_onion", None)
    if onion is None:
        return
    onion.inject(ExtraDataToPOAMiddleware, layer=0)


class _LightweightRpcHost:
    """Minimal host satisfying TransferLogScanner without Redis PolygonClient."""

    def __init__(self, w3: Web3Handle, *, provider_label: str = "funding") -> None:
        self._w3 = w3
        self.provider_label = provider_label

    async def acquire_rate_limit(self) -> None:
        return None

    def select_web3(self) -> Web3Handle:
        return self._w3


async def lookup_funding_from_transfers(
    context: ArmContext,
    *,
    scanner: TransferLogScanner,
    creation: TransferLogScanner | None = None,
) -> FundingLookupResult:
    """Scan USDC Transfer logs; exact only when creation-backed empty-prefix walk.

    ``creation`` is the host for ``eth_getCode`` and the creation-block timestamp.
    It defaults to ``scanner``. Callers that move log scans off Alchemy pass the
    primary endpoint here so historical code search does not follow the logs.
    """
    prior = await _prior_funding(context)
    creation_result = await _ensure_wallet_created_at(context, creation or scanner, prior)
    created = creation_result.wallet_created_at
    bound = await _resolve_genesis_bound(
        context.ledger,
        scanner,
        prior,
        created_at=created,
        creation_block=creation_result.creation_block,
    )
    first_pass = await _scan_tokens(
        context, scanner, from_block=bound.from_block, limit=_ENDPOINT_LIMIT
    )
    last_pass = await _last_deposit_pass(context, scanner, first_pass)
    inbound = _merge_inbounds(first_pass.transfers, last_pass.transfers)
    truncated = first_pass.truncated or last_pass.truncated
    pruned = first_pass.pruned or last_pass.pruned
    result = transfers_to_funding_result(
        inbound,
        truncated=truncated,
        pruned=pruned,
        genesis_bound=_iso(bound.created_at),
        creation_block=bound.creation_block,
        covered_from_block=first_pass.covered_from_block,
        creation_in_window=bound.creation_in_window,
        exactness_reason=bound.exactness_reason,
    )
    result = _with_created_at(result, created)
    result = _with_prior_identity(result, prior)
    # Route before block clocks so the single Core-critical RPC is not starved
    # after creation binsearch + Transfer pages (soak13: 1/2 hits missed route).
    await _attach_funding_route(
        result.payload,
        proxy_wallet=str(context.trade.proxy_wallet),
        scanner=scanner,
        ledger=context.ledger,
    )
    await _attach_block_times(result.payload, scanner=scanner, ledger=context.ledger)
    result.payload["creation_reason"] = creation_result.reason
    return result


def _with_created_at(result: FundingLookupResult, created: datetime | None) -> FundingLookupResult:
    if created is None:
        return result
    return FundingLookupResult(
        status=result.status,
        funding_source=result.funding_source,
        first_funding_exact=result.first_funding_exact,
        payload=result.payload,
        owner_address=result.owner_address,
        first_funder=result.first_funder,
        first_funded_at=result.first_funded_at,
        last_funder=result.last_funder,
        last_deposit_at=result.last_deposit_at,
        last_deposit_usdc=result.last_deposit_usdc,
        wallet_created_at=created,
        wallet_type=result.wallet_type,
    )


def transfers_to_funding_result(
    transfers: Sequence[InboundTransfer],
    *,
    truncated: bool,
    pruned: bool = False,
    genesis_bound: str | None = None,
    creation_block: int | None = None,
    covered_from_block: int | None = None,
    creation_in_window: bool = False,
    exactness_reason: str = "lookback_only",
) -> FundingLookupResult:
    """Build funding result; ``first_funder`` stays external-only (S-028).

    Protocol settlement inbounds are retained as sidecar evidence
    (``funding_capital_kind`` / protocol counts) so protocol-only wallets are
    not indistinguishable from a true empty lookback.
    """
    ordered = sorted(transfers, key=lambda row: (row.block_number, row.tx_hash))
    external, protocol = _split_inbound_kinds(ordered)
    kind = _capital_kind(external=external, protocol=protocol)
    exact = _exactness(
        has_inbound=bool(external),
        truncated=truncated,
        pruned=pruned,
        genesis_bound=genesis_bound,
        creation_block=creation_block,
        creation_in_window=creation_in_window,
    )
    reason = _reason_for(
        exact=exact,
        has_inbound=bool(external),
        has_protocol=bool(protocol),
        truncated=truncated,
        pruned=pruned,
        genesis_bound=genesis_bound,
        creation_in_window=creation_in_window,
        fallback=exactness_reason,
    )
    proof = _base_proof(
        external=external,
        protocol=protocol,
        kind=kind,
        truncated=truncated,
        pruned=pruned,
        genesis_bound=genesis_bound,
        creation_block=creation_block,
        covered_from_block=covered_from_block,
        creation_in_window=creation_in_window,
        exactness_reason=reason,
    )
    if not external:
        status = "partial" if truncated or pruned else "miss"
        return FundingLookupResult(
            status=status,
            funding_source="transfer_logs",
            first_funding_exact=False if truncated or pruned else None,
            payload=proof,
        )
    first = external[0]
    last = external[-1]
    proof.update(
        {
            "first_funder": first.funder,
            "first_funded_block": first.block_number,
            "first_funded_tx_hash": first.tx_hash,
            "first_funding_usdc": str(first.amount_usdc),
            "last_funder": last.funder,
            "last_funded_block": last.block_number,
            "last_deposit_usdc": str(last.amount_usdc),
            "observed_at": datetime.now(UTC).isoformat(),
            **_first_funding_token_fields(first),
        }
    )
    return FundingLookupResult(
        status="partial" if truncated or pruned else "hit",
        funding_source="transfer_logs",
        first_funding_exact=exact,
        payload=proof,
        first_funder=first.funder,
        last_funder=last.funder,
        last_deposit_usdc=str(last.amount_usdc),
    )


def _split_inbound_kinds(
    ordered: Sequence[InboundTransfer],
) -> tuple[list[InboundTransfer], list[InboundTransfer]]:
    external: list[InboundTransfer] = []
    protocol: list[InboundTransfer] = []
    for row in ordered:
        if row.funder.lower() in POLYMARKET_PROTOCOL_CONTRACTS:
            protocol.append(row)
        else:
            external.append(row)
    return external, protocol


def _capital_kind(
    *, external: Sequence[InboundTransfer], protocol: Sequence[InboundTransfer]
) -> str:
    if external:
        return CAPITAL_KIND_EXTERNAL
    if protocol:
        return CAPITAL_KIND_PROTOCOL_ONLY
    return CAPITAL_KIND_NO_USDC


def _base_proof(
    *,
    external: Sequence[InboundTransfer],
    protocol: Sequence[InboundTransfer],
    kind: str,
    truncated: bool,
    pruned: bool,
    genesis_bound: str | None,
    creation_block: int | None,
    covered_from_block: int | None,
    creation_in_window: bool,
    exactness_reason: str,
) -> dict[str, object]:
    proof: dict[str, object] = {
        "writer": "transfer_logs",
        "writer_schema": WRITER_SCHEMA,
        "inbound_count": len(external),
        "external_inbound_count": len(external),
        "protocol_inbound_count": len(protocol),
        "has_external_inbound": bool(external),
        "has_protocol_inbound": bool(protocol),
        "funding_capital_kind": kind,
        "truncated": truncated,
        "pruned": pruned,
        "genesis_bound": genesis_bound,
        "creation_block": creation_block,
        "covered_from_block": covered_from_block,
        "creation_in_window": creation_in_window,
        "exactness_reason": exactness_reason,
    }
    if protocol:
        first_p, last_p = protocol[0], protocol[-1]
        proof["first_protocol_funder"] = first_p.funder
        proof["last_protocol_funder"] = last_p.funder
        proof["first_protocol_funded_block"] = first_p.block_number
        proof["last_protocol_funded_block"] = last_p.block_number
    return proof


def _exactness(
    *,
    has_inbound: bool,
    truncated: bool,
    pruned: bool,
    genesis_bound: str | None,
    creation_block: int | None,
    creation_in_window: bool,
) -> bool:
    if not has_inbound or truncated or pruned:
        return False
    if genesis_bound is None or creation_block is None:
        return False
    return creation_in_window


def _reason_for(
    *,
    exact: bool,
    has_inbound: bool,
    has_protocol: bool = False,
    truncated: bool,
    pruned: bool,
    genesis_bound: str | None,
    creation_in_window: bool,
    fallback: str,
) -> str:
    checks: tuple[tuple[bool, str], ...] = (
        (exact, "genesis_empty_prefix"),
        (truncated, "truncated"),
        (pruned, "pruned_history"),
        (not has_inbound and has_protocol, "protocol_only_inbound"),
        (genesis_bound is None, "missing_wallet_created_at"),
        (not creation_in_window, "creation_outside_lookback"),
        (not has_inbound, "no_inbound"),
    )
    for matched, reason in checks:
        if matched:
            return reason
    return fallback


async def _last_deposit_pass(
    context: ArmContext, scanner: TransferLogScanner, first_pass: _ScanChunk
) -> _ScanChunk:
    """Newest external deposit, unless the first walk already covered the window."""
    if first_pass.covered_full:
        return first_pass
    return await _scan_tokens(
        context, scanner, from_block=0, limit=_ENDPOINT_LIMIT, newest_first=True
    )


async def _scan_tokens(
    context: ArmContext,
    scanner: TransferLogScanner,
    *,
    from_block: int | str,
    limit: int,
    newest_first: bool = False,
) -> _ScanChunk:
    inbound: list[InboundTransfer] = []
    truncated = False
    pruned = False
    covered: int | None = None
    covered_full = True
    for token in (USDC_BRIDGED, USDC_NATIVE):
        if not context.ledger.can_spend_rpc():
            return _ScanChunk(inbound, True, pruned, covered)
        chunk = await _scan_token(
            scanner,
            str(context.trade.proxy_wallet),
            token,
            context.ledger,
            from_block,
            limit,
            max_block=context.trade.block_number,
            newest_first=newest_first,
        )
        inbound, truncated, pruned, covered, covered_full = _fold_scan_chunk(
            inbound, truncated, pruned, covered, covered_full, chunk
        )
    return _ScanChunk(inbound, truncated, pruned, covered, covered_full)


def _fold_scan_chunk(
    inbound: list[InboundTransfer],
    truncated: bool,
    pruned: bool,
    covered: int | None,
    covered_full: bool,
    chunk: _ScanChunk,
) -> tuple[list[InboundTransfer], bool, bool, int | None, bool]:
    inbound.extend(chunk.transfers)
    next_covered = _min_block(covered, chunk.covered_from_block)
    return (
        inbound,
        truncated or chunk.truncated,
        pruned or chunk.pruned,
        next_covered,
        covered_full and chunk.covered_full,
    )


def _min_block(left: int | None, right: int | None) -> int | None:
    if left is None:
        return right
    if right is None:
        return left
    return min(left, right)


async def _scan_token(
    scanner: TransferLogScanner,
    wallet: str,
    token: str,
    ledger: BudgetLedger,
    from_block: int | str,
    limit: int,
    *,
    max_block: int | None = None,
    newest_first: bool = False,
) -> _ScanChunk:
    ledger.spend_rpc(1)
    try:
        return await _scan_token_bounds(
            scanner,
            wallet,
            token,
            from_block,
            limit,
            max_block=max_block,
            newest_first=newest_first,
        )
    except Exception:
        return _ScanChunk([], truncated=True, pruned=False, covered_from_block=None)


async def _scan_token_bounds(
    scanner: TransferLogScanner,
    wallet: str,
    token: str,
    from_block: int | str,
    limit: int,
    *,
    max_block: int | None,
    newest_first: bool,
) -> _ScanChunk:
    start, end = await scanner.resolve_scan_bounds(from_block, "latest")
    if max_block is not None:
        end = min(end, max_block)
    if start > end:
        return _ScanChunk([], False, False, start, True)
    return await _walk_transfer_chunks(
        scanner, wallet, token, start, end, limit, newest_first=newest_first
    )


@dataclass
class _WalkState:
    transfers: list[InboundTransfer]
    external_count: int = 0
    truncated: bool = False
    pruned: bool = False
    covered_full: bool = True
    quota_left_logs: bool = False

    def to_chunk(self, start: int) -> _ScanChunk:
        complete = self.covered_full and not self.truncated and not self.pruned
        return _ScanChunk(self.transfers, self.truncated, self.pruned, start, complete)


async def _walk_transfer_chunks(
    scanner: TransferLogScanner,
    wallet: str,
    token: str,
    start: int,
    end: int,
    limit: int,
    *,
    newest_first: bool,
) -> _ScanChunk:
    ranges = _chunk_ranges(start, end, scanner.chunk_size_blocks, newest_first=newest_first)
    state = _WalkState([])
    for index, bounds in enumerate(ranges):
        if await _read_one_chunk(
            state,
            scanner,
            wallet,
            token,
            bounds,
            head_end=end,
            limit=limit,
            newest_first=newest_first,
        ):
            _close_early_stop(state, index, len(ranges))
            break
    return state.to_chunk(start)


def _chunk_ranges(
    start: int, end: int, chunk_size: int, *, newest_first: bool
) -> list[tuple[int, int]]:
    size = max(1, chunk_size)
    ranges: list[tuple[int, int]] = []
    cursor = start
    while cursor <= end:
        chunk_end = min(cursor + size - 1, end)
        ranges.append((cursor, chunk_end))
        cursor = chunk_end + 1
    if newest_first:
        ranges.reverse()
    return ranges


def _close_early_stop(state: _WalkState, index: int, count: int) -> None:
    if _stop_left_a_gap(state) or index < count - 1:
        state.covered_full = False


def _stop_left_a_gap(state: _WalkState) -> bool:
    return state.quota_left_logs or state.truncated or state.pruned


async def _read_one_chunk(
    state: _WalkState,
    scanner: TransferLogScanner,
    wallet: str,
    token: str,
    bounds: tuple[int, int],
    *,
    head_end: int,
    limit: int,
    newest_first: bool,
) -> bool:
    chunk_start, chunk_end = bounds
    outcome = await scanner.fetch_chunk_logs(
        wallet, token, chunk_start, chunk_end, at_head=chunk_end == head_end
    )
    if outcome.pruned:
        state.pruned = True
        return True
    if outcome.incomplete:
        state.truncated = True
    added, unseen = _consume_chunk(
        _transfers_in(outcome.logs, token),
        newest_first=newest_first,
        remaining=limit - state.external_count,
    )
    state.transfers.extend(added)
    state.external_count += _external_kept(added)
    if unseen:
        state.quota_left_logs = True
        return True
    return state.external_count >= limit


def _transfers_in(logs: list[dict[str, object]], token: str) -> list[InboundTransfer]:
    rows: list[InboundTransfer] = []
    for log in logs:
        row = _inbound_from_log(log, token)
        if row is not None:
            rows.append(row)
    return rows


def _consume_chunk(
    rows: list[InboundTransfer], *, newest_first: bool, remaining: int
) -> tuple[list[InboundTransfer], bool]:
    ordered = sorted(rows, key=lambda row: (row.block_number, row.tx_hash), reverse=newest_first)
    return _keep_until_external(ordered, remaining)


def _keep_until_external(
    ordered: list[InboundTransfer], remaining: int
) -> tuple[list[InboundTransfer], bool]:
    kept: list[InboundTransfer] = []
    for row in ordered:
        if not _is_external_inbound(row, max_block=None):
            kept.append(row)
            continue
        if remaining <= 0:
            return kept, True
        kept.append(row)
        remaining -= 1
    return kept, False


def _external_kept(rows: list[InboundTransfer]) -> int:
    return sum(1 for row in rows if _is_external_inbound(row, max_block=None))


def _is_external_inbound(row: InboundTransfer, *, max_block: int | None) -> bool:
    if row.funder.lower() in POLYMARKET_PROTOCOL_CONTRACTS:
        return False
    return max_block is None or row.block_number <= max_block


async def _ensure_wallet_created_at(
    context: ArmContext,
    scanner: TransferLogScanner,
    prior: ProxyFundingModel | None,
):
    """Resolve on-chain creation time when prior dim lacks wallet_created_at (D-002)."""
    from polymarket_insider_tracker.ingestor.archive.wallet_creation import (
        CreationResolveResult,
        resolve_wallet_created_at,
    )

    if prior is not None and prior.wallet_created_at is not None:
        return CreationResolveResult(prior.wallet_created_at, None, "prior_dim")
    resolved = await resolve_wallet_created_at(
        _CodeScanner(scanner),
        proxy_wallet=str(context.trade.proxy_wallet),
        ledger=context.ledger,
    )
    if resolved.wallet_created_at is None:
        logger.info(
            "wallet_created_at unresolved wallet=%s reason=%s",
            str(context.trade.proxy_wallet)[:12],
            resolved.reason,
        )
    return resolved


async def _resolve_genesis_bound(
    ledger: BudgetLedger,
    scanner: TransferLogScanner,
    prior: ProxyFundingModel | None,
    *,
    created_at: datetime | None = None,
    creation_block: int | None = None,
) -> _GenesisBound:
    created = created_at if created_at is not None else _prior_created(prior)
    if created is None:
        return _GenesisBound(None, None, 0, False, "missing_wallet_created_at")
    head = await _head_block(scanner, ledger)
    if head is None:
        return _GenesisBound(created, None, 0, False, "head_unresolved")
    block = creation_block or _estimate_creation_block(created, head.number, head.timestamp)
    return _bound_in_lookback(created, block, head.number, scanner.max_lookback_blocks)


def _prior_created(prior: ProxyFundingModel | None) -> datetime | None:
    return None if prior is None else prior.wallet_created_at


def _bound_in_lookback(
    created: datetime, block: int, head_number: int, lookback: int
) -> _GenesisBound:
    window_start = max(0, head_number - lookback)
    if block < window_start:
        return _GenesisBound(created, block, 0, False, "creation_outside_lookback")
    return _GenesisBound(created, block, block, True, "genesis_candidate")


class _CodeScanner:
    """Adapt TransferLogScanner host to wallet_creation.CodePresenceScanner."""

    def __init__(self, scanner: TransferLogScanner) -> None:
        self._scanner = scanner

    async def head_block(self) -> tuple[int, int] | None:
        try:
            w3 = self._scanner.polygon_client.select_web3()
            number = int(await w3.eth.block_number)
            block = await w3.eth.get_block(number)
        except Exception as exc:
            logger.warning("creation head RPC failed err=%s", type(exc).__name__)
            return None
        ts = _timestamp_seconds(block)
        if ts is None:
            return None
        return number, ts

    async def has_code(self, address: str, block_number: int) -> bool | None:
        from polymarket_insider_tracker.ingestor.archive.evm_ids import checksum_evm_address

        checksum = checksum_evm_address(address)
        if checksum is None:
            logger.warning("creation get_code invalid_address raw=%s", str(address)[:18])
            return None
        try:
            w3 = self._scanner.polygon_client.select_web3()
            code = await w3.eth.get_code(checksum, block_identifier=block_number)
        except Exception as exc:
            logger.warning("creation get_code failed err=%s", type(exc).__name__)
            return None
        if code is None:
            return False
        raw = bytes(code) if not isinstance(code, (bytes, bytearray)) else code
        return len(raw) > 0

    async def block_timestamp(self, block_number: int) -> int | None:
        try:
            w3 = self._scanner.polygon_client.select_web3()
            block = await w3.eth.get_block(block_number)
        except Exception as exc:
            logger.warning("creation block ts failed err=%s", type(exc).__name__)
            return None
        return _timestamp_seconds(block)


@dataclass(frozen=True)
class _Head:
    number: int
    timestamp: int


async def _head_block(scanner: TransferLogScanner, ledger: BudgetLedger) -> _Head | None:
    if not ledger.can_spend_rpc():
        return None
    ledger.spend_rpc(1)
    try:
        w3 = scanner.polygon_client.select_web3()
        number = int(await w3.eth.block_number)
        block = await w3.eth.get_block(number)
    except Exception as exc:
        logger.warning("funding head block RPC failed err=%s", type(exc).__name__)
        return None
    ts = _timestamp_seconds(block)
    if ts is None:
        return None
    return _Head(number, ts)


def _estimate_creation_block(created_at: datetime, head_number: int, head_ts: int) -> int:
    created = created_at if created_at.tzinfo else created_at.replace(tzinfo=UTC)
    delta = max(0, head_ts - int(created.timestamp()))
    blocks_ago = delta // _POLYGON_BLOCK_SECONDS
    return max(0, head_number - blocks_ago)


async def _prior_funding(context: ArmContext) -> ProxyFundingModel | None:
    result = await context.session.execute(
        select(ProxyFundingModel)
        .where(ProxyFundingModel.proxy_wallet == context.trade.proxy_wallet)
        .order_by(ProxyFundingModel.known_at.desc())
        .limit(1)
    )
    return result.scalar_one_or_none()


def _with_prior_identity(
    result: FundingLookupResult, prior: ProxyFundingModel | None
) -> FundingLookupResult:
    if prior is None:
        return result
    return FundingLookupResult(
        status=result.status,
        funding_source=result.funding_source,
        first_funding_exact=result.first_funding_exact,
        payload=result.payload,
        owner_address=result.owner_address or prior.owner_address,
        first_funder=result.first_funder,
        first_funded_at=result.first_funded_at,
        last_funder=result.last_funder,
        last_deposit_at=result.last_deposit_at,
        last_deposit_usdc=result.last_deposit_usdc,
        wallet_created_at=result.wallet_created_at or prior.wallet_created_at,
        wallet_type=result.wallet_type or prior.wallet_type,
    )


async def _attach_funding_route(
    payload: dict[str, object],
    *,
    proxy_wallet: str,
    scanner: TransferLogScanner,
    ledger: BudgetLedger,
) -> None:
    """Classify first-funding tx into payload funding_route when RPC allows (T050)."""
    from polymarket_insider_tracker.ingestor.archive.evm_ids import (
        checksum_evm_address,
        normalize_tx_hash,
    )
    from polymarket_insider_tracker.ingestor.archive.funding_route import (
        classify_funding_route,
    )

    tx_hash = normalize_tx_hash(payload.get("first_funded_tx_hash"))
    proxy = checksum_evm_address(proxy_wallet) or proxy_wallet
    if tx_hash is None:
        return
    if not ledger.can_spend_rpc():
        logger.info("funding_route skipped_budget tx=%s", tx_hash[:12])
        return
    ledger.spend_rpc(1)
    try:
        w3 = scanner.polygon_client.select_web3()
        raw = await w3.eth.get_transaction(tx_hash)
    except Exception as exc:
        logger.warning("funding_route tx fetch failed err=%s", type(exc).__name__)
        return
    tx = _tx_mapping(raw)
    route = classify_funding_route(proxy_wallet=proxy, first_funded_tx_hash=tx_hash, tx=tx)
    if route is not None:
        payload["funding_route"] = route


def _tx_mapping(raw: object) -> dict[str, object] | None:
    if raw is None:
        return None
    if isinstance(raw, dict):
        to_addr = raw.get("to")
    else:
        to_addr = getattr(raw, "to", None)
    if to_addr is None:
        return None
    from polymarket_insider_tracker.ingestor.archive.evm_ids import checksum_evm_address

    checksum = checksum_evm_address(to_addr)
    return {"to": checksum if checksum is not None else str(to_addr)}


def _merge_inbounds(
    first: Sequence[InboundTransfer], last: Sequence[InboundTransfer]
) -> list[InboundTransfer]:
    by_tx = {row.tx_hash: row for row in first}
    for row in last:
        by_tx[row.tx_hash] = row
    return list(by_tx.values())


async def _attach_block_times(
    payload: dict[str, object], *, scanner: TransferLogScanner, ledger: BudgetLedger
) -> None:
    first_block = payload.get("first_funded_block")
    last_block = payload.get("last_funded_block")
    if not isinstance(first_block, int):
        return
    first_ts = await _block_timestamp(scanner, first_block, ledger)
    if first_ts is not None:
        payload["first_funded_at"] = datetime.fromtimestamp(first_ts, tz=UTC).isoformat()
    if isinstance(last_block, int):
        last_ts = await _block_timestamp(scanner, last_block, ledger)
        if last_ts is not None:
            payload["last_deposit_at"] = datetime.fromtimestamp(last_ts, tz=UTC).isoformat()


async def _block_timestamp(
    scanner: TransferLogScanner, block_number: int, ledger: BudgetLedger
) -> int | None:
    cached = _BLOCK_TS_CACHE.get(block_number)
    if cached is not None:
        return cached
    if not ledger.can_spend_rpc():
        return None
    ledger.spend_rpc(1)
    try:
        w3 = scanner.polygon_client.select_web3()
        block = await w3.eth.get_block(block_number)
    except Exception as exc:
        logger.warning(
            "funding block timestamp RPC failed block=%s err=%s",
            block_number,
            type(exc).__name__,
        )
        return None
    ts = _timestamp_seconds(block)
    if ts is not None:
        _store_block_timestamp(block_number, ts)
    return ts


def _store_block_timestamp(block_number: int, timestamp: int) -> None:
    if len(_BLOCK_TS_CACHE) >= _BLOCK_TS_CACHE_MAX:
        _BLOCK_TS_CACHE.clear()
    _BLOCK_TS_CACHE[block_number] = timestamp


def _timestamp_seconds(block: object) -> int | None:
    raw = block.get("timestamp") if isinstance(block, dict) else getattr(block, "timestamp", None)
    if raw is None or isinstance(raw, bool):
        return None
    try:
        return int(raw)
    except (TypeError, ValueError):
        return None


def _inbound_from_log(log: object, token: str) -> InboundTransfer | None:
    if not isinstance(log, dict):
        return None
    try:
        fields = parse_transfer_log(log)
    except ValueError:
        return None
    funder = "0x" + fields.from_topic.hex()[_TOPIC_ADDR_OFFSET * 2 :]
    amount = Decimal(fields.amount) / Decimal(1_000_000)
    return InboundTransfer(
        funder=funder.lower(),
        amount_usdc=amount,
        block_number=fields.block_number,
        tx_hash="0x" + fields.tx_hash.hex(),
        token=token.lower(),
    )


def _iso(value: datetime | None) -> str | None:
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC).isoformat()
    return value.isoformat()
