"""Transfer-log funding lookup helpers for the archive funding arm."""

from __future__ import annotations

import logging
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal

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

__all__ = [
    "InboundTransfer",
    "POLYMARKET_PROTOCOL_CONTRACTS",
    "WRITER_SCHEMA",
    "build_transfer_funding_runner",
    "funding_payload_has_protocol_funder",
    "install_polygon_poa_middleware",
    "lookup_funding_from_transfers",
    "transfers_to_funding_result",
]

logger = logging.getLogger(__name__)

_TOPIC_ADDR_OFFSET = 12
_POLYGON_BLOCK_SECONDS = 2
WRITER_SCHEMA = "transfer_logs_v2"
_FIRST_LIMIT = 1
_LAST_LIMIT = 20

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


def build_transfer_funding_runner(rpc_url: str):
    """Build an archive funding runner over a lightweight AsyncWeb3 Transfer scanner."""
    from polymarket_insider_tracker.ingestor.archive.funding_sync import FundingLookupRunner

    scanner = _scanner_for_rpc(rpc_url)

    async def _run(context: ArmContext) -> FundingLookupResult:
        return await lookup_funding_from_transfers(context, scanner=scanner)

    typed: FundingLookupRunner = _run
    return typed


def _scanner_for_rpc(rpc_url: str) -> TransferLogScanner:
    from web3 import AsyncWeb3

    w3 = AsyncWeb3(AsyncWeb3.AsyncHTTPProvider(rpc_url))
    install_polygon_poa_middleware(w3)
    return TransferLogScanner(_LightweightRpcHost(w3))


def install_polygon_poa_middleware(w3: object) -> None:
    """Enable eth_getBlock on Polygon (POA extraData > 32 bytes)."""
    from web3.middleware import ExtraDataToPOAMiddleware

    onion = getattr(w3, "middleware_onion", None)
    if onion is None:
        return
    onion.inject(ExtraDataToPOAMiddleware, layer=0)


class _LightweightRpcHost:
    """Minimal host satisfying TransferLogScanner without Redis PolygonClient."""

    def __init__(self, w3: object) -> None:
        self._w3 = w3

    async def acquire_rate_limit(self) -> None:
        return None

    def select_web3(self) -> object:
        return self._w3


async def lookup_funding_from_transfers(
    context: ArmContext, *, scanner: TransferLogScanner
) -> FundingLookupResult:
    """Scan USDC Transfer logs; exact only when creation-backed empty-prefix walk."""
    prior = await _prior_funding(context)
    bound = await _resolve_genesis_bound(context.ledger, scanner, prior)
    first_pass = await _scan_tokens(
        context, scanner, from_block=bound.from_block, limit=_FIRST_LIMIT
    )
    last_pass = await _scan_tokens(context, scanner, from_block=0, limit=_LAST_LIMIT)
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
    result = _with_prior_identity(result, prior)
    await _attach_block_times(result.payload, scanner=scanner, ledger=context.ledger)
    return result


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
    ordered = sorted(transfers, key=lambda row: (row.block_number, row.tx_hash))
    ordered = [row for row in ordered if row.funder.lower() not in POLYMARKET_PROTOCOL_CONTRACTS]
    exact = _exactness(
        has_inbound=bool(ordered),
        truncated=truncated,
        pruned=pruned,
        genesis_bound=genesis_bound,
        creation_block=creation_block,
        creation_in_window=creation_in_window,
    )
    reason = _reason_for(
        exact=exact,
        has_inbound=bool(ordered),
        truncated=truncated,
        pruned=pruned,
        genesis_bound=genesis_bound,
        creation_in_window=creation_in_window,
        fallback=exactness_reason,
    )
    proof = {
        "writer": "transfer_logs",
        "writer_schema": WRITER_SCHEMA,
        "inbound_count": len(ordered),
        "truncated": truncated,
        "pruned": pruned,
        "genesis_bound": genesis_bound,
        "creation_block": creation_block,
        "covered_from_block": covered_from_block,
        "creation_in_window": creation_in_window,
        "exactness_reason": reason,
    }
    if not ordered:
        status = "partial" if truncated or pruned else "miss"
        return FundingLookupResult(
            status=status,
            funding_source="transfer_logs",
            first_funding_exact=False if truncated or pruned else None,
            payload=proof,
        )
    first = ordered[0]
    last = ordered[-1]
    proof.update(
        {
            "first_funder": first.funder,
            "first_funded_block": first.block_number,
            "first_funded_tx_hash": first.tx_hash,
            "last_funder": last.funder,
            "last_funded_block": last.block_number,
            "last_deposit_usdc": str(last.amount_usdc),
            "observed_at": datetime.now(UTC).isoformat(),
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
        (genesis_bound is None, "missing_wallet_created_at"),
        (not creation_in_window, "creation_outside_lookback"),
        (not has_inbound, "no_inbound"),
    )
    for matched, reason in checks:
        if matched:
            return reason
    return fallback


async def _scan_tokens(
    context: ArmContext,
    scanner: TransferLogScanner,
    *,
    from_block: int | str,
    limit: int,
) -> _ScanChunk:
    inbound: list[InboundTransfer] = []
    truncated = False
    pruned = False
    covered: int | None = None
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
        )
        inbound, truncated, pruned, covered = _fold_scan_chunk(
            inbound, truncated, pruned, covered, chunk
        )
    return _ScanChunk(inbound, truncated, pruned, covered)


def _fold_scan_chunk(
    inbound: list[InboundTransfer],
    truncated: bool,
    pruned: bool,
    covered: int | None,
    chunk: _ScanChunk,
) -> tuple[list[InboundTransfer], bool, bool, int | None]:
    inbound.extend(chunk.transfers)
    next_covered = _min_block(covered, chunk.covered_from_block)
    return (
        inbound,
        truncated or chunk.truncated,
        pruned or chunk.pruned,
        next_covered,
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
) -> _ScanChunk:
    ledger.spend_rpc(1)
    try:
        outcome = await scanner.scan_transfer_logs(
            wallet, token, limit=limit, from_block=from_block
        )
    except Exception:
        return _ScanChunk([], truncated=True, pruned=False, covered_from_block=None)
    transfers = [
        row
        for entry in outcome.logs
        if (row := _inbound_from_log(entry)) is not None
        and _is_external_inbound(row, max_block=max_block)
    ]
    return _ScanChunk(
        transfers,
        truncated=False,
        pruned=outcome.pruned,
        covered_from_block=outcome.start_block,
    )


def _is_external_inbound(row: InboundTransfer, *, max_block: int | None) -> bool:
    if row.funder.lower() in POLYMARKET_PROTOCOL_CONTRACTS:
        return False
    return max_block is None or row.block_number <= max_block


async def _resolve_genesis_bound(
    ledger: BudgetLedger, scanner: TransferLogScanner, prior: ProxyFundingModel | None
) -> _GenesisBound:
    created = None if prior is None else prior.wallet_created_at
    if created is None:
        return _GenesisBound(None, None, 0, False, "missing_wallet_created_at")
    head = await _head_block(scanner, ledger)
    if head is None:
        return _GenesisBound(created, None, 0, False, "head_unresolved")
    lookback = scanner.max_lookback_blocks
    creation_block = _estimate_creation_block(created, head.number, head.timestamp)
    window_start = max(0, head.number - lookback)
    if creation_block < window_start:
        return _GenesisBound(created, creation_block, 0, False, "creation_outside_lookback")
    return _GenesisBound(created, creation_block, creation_block, True, "genesis_candidate")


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
        wallet_created_at=prior.wallet_created_at,
        wallet_type=prior.wallet_type,
    )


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
    return _timestamp_seconds(block)


def _timestamp_seconds(block: object) -> int | None:
    raw = block.get("timestamp") if isinstance(block, dict) else getattr(block, "timestamp", None)
    if raw is None or isinstance(raw, bool):
        return None
    try:
        return int(raw)
    except (TypeError, ValueError):
        return None


def _inbound_from_log(log: object) -> InboundTransfer | None:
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
    )


def _iso(value: datetime | None) -> str | None:
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC).isoformat()
    return value.isoformat()
