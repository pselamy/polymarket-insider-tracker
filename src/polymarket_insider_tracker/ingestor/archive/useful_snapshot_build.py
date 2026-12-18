"""Build Useful producer inputs from a trade row for snapshot materialization."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from polymarket_insider_tracker.ingestor.archive.funding_cluster_query import (
    payload_first_funder,
)
from polymarket_insider_tracker.ingestor.archive.funding_transfer import (
    funding_payload_has_protocol_funder,
)
from polymarket_insider_tracker.ingestor.archive.useful_cotrade_metrics import (
    co_trading_score_v1,
)
from polymarket_insider_tracker.ingestor.archive.useful_market_counts import MarketCountFill
from polymarket_insider_tracker.ingestor.archive.useful_outcome_share import (
    load_outcome_side_share_priors,
)
from polymarket_insider_tracker.ingestor.archive.useful_producers import (
    UsefulBuildInputs,
    build_useful_producer_result,
)
from polymarket_insider_tracker.ingestor.archive.useful_signed_flow_metrics import (
    lambda_percentile_v1,
    size_over_implied_depth_v1,
)
from polymarket_insider_tracker.ingestor.archive.useful_tape_metrics import (
    admitted_volume,
    buy_imbalance,
    convention_kyle_lambda,
    signed_flow_usdc,
    window_fills,
)
from polymarket_insider_tracker.ingestor.archive.useful_tape_peers import TapePeerFill
from polymarket_insider_tracker.ingestor.archive.wallet_hydrate import is_stub_hydrate_payload
from polymarket_insider_tracker.storage.models import (
    ArchiveWalletModel,
    ProxyFundingModel,
    TradeModel,
)
from polymarket_insider_tracker.storage.repos import MarketsRepository

__all__ = ["build_useful_producer_result_for_trade"]

_PRIOR_LIMIT = 500
_SIBLING_TRADE_LIMIT = 100
_SIBLING_CONDITION_CAP = 25


async def build_useful_producer_result_for_trade(session: AsyncSession, trade: TradeModel) -> Any:
    """Async Useful snapshot builder (same pass as Core materialize)."""
    market_open, market_end, event_id = await _market_context_ts(session, trade)
    market_priors = await _load_market_priors(session, trade)
    wallet_priors = await _load_wallet_priors(session, trade)
    archive_wallet = await _load_archive_wallet_fills(session, trade)
    sibling_fills = await _sibling_wallet_fills(session, trade, event_id)
    funding = await _latest_funding(session, trade.proxy_wallet)
    exact, protocol_only, owner, token = _funding_fields(funding)
    lifetime = await _lifetime_fields(session, trade)
    _align_trade_hydrate_status(trade, lifetime["hydrate_status"])
    wash, signed = _wash_and_signed(trade, market_priors)
    fills_in_tx = await _fills_in_tx_count(session, trade)
    side_prior, wallet_prior = await _outcome_share_priors(session, trade)
    inputs = UsefulBuildInputs(
        trade_ts=trade.trade_ts,
        side=str(trade.side or ""),
        proxy_wallet=str(trade.proxy_wallet or ""),
        notional_usdc=trade.notional_usdc,
        price=trade.price,
        market_open_ts=market_open,
        market_end_ts=market_end,
        receipt_status=trade.receipt_status,
        fills_in_tx=fills_in_tx,
        wallet_hydrate_status=lifetime["hydrate_status"],
        exact_external_funder=exact,
        protocol_only_inbound=protocol_only,
        owner_address=owner,
        signed_flow_kpi_published=False,
        wash_exclusions_complete=False,
        market_count_priors=market_priors,
        tape_peer_priors=_to_tape_peers(market_priors),
        wallet_priors=_to_tape_peers(wallet_priors),
        archive_wallet_fills=archive_wallet,
        lifetime_last_trade_ts=lifetime["last_ts"],
        lifetime_volume_usdc=lifetime["volume"],
        prior_trade_count=lifetime["prior_count"],
        lifetime_wins=lifetime["wins"],
        lifetime_resolved_bets=lifetime["resolved"],
        lifetime_expected_wins=lifetime["expected"],
        lifetime_realized_pnl=lifetime["pnl"],
        lifetime_cost_basis=lifetime["cost"],
        counterparty_wallets=_counterparty_list(trade),
        first_funding_token=token,
        volume_24h_ex_wash=wash["volume"],
        market_wash_share_24h=wash["share"],
        size_vs_volume_24h_ex_wash=wash["size_vs"],
        kyle_lambda_1h=signed["lambda_1h"],
        kyle_lambda_24h=signed["lambda_24h"],
        buy_imbalance_1h=signed["imbalance"],
        lambda_percentile=signed["lambda_pct"],
        size_over_implied_depth=signed["depth"],
        co_trading_score=co_trading_score_v1(
            trade_ts=trade.trade_ts,
            proxy_wallet=str(trade.proxy_wallet or ""),
            market_priors=market_priors,
        ),
        subject_event_id=event_id,
        sibling_wallet_fills=sibling_fills,
        outcome_side_prior=side_prior,
        outcome_wallet_side_prior=wallet_prior,
    )
    return build_useful_producer_result(inputs)


def _align_trade_hydrate_status(trade: TradeModel, hydrate_status: str | None) -> None:
    """Keep trades.wallet_hydrate_status aligned with the wallet dim Useful used."""
    if hydrate_status:
        trade.wallet_hydrate_status = hydrate_status


async def _outcome_share_priors(
    session: AsyncSession, trade: TradeModel
) -> tuple[Decimal | None, Decimal | None]:
    token_id = str(trade.token_id or "")
    side = str(trade.side or "")
    wallet = str(trade.proxy_wallet or "")
    if not token_id or not side or not wallet or trade.trade_ts is None:
        return None, None
    return await load_outcome_side_share_priors(
        session,
        token_id=token_id,
        side=side,
        proxy_wallet=wallet,
        trade_ts=trade.trade_ts,
    )


async def _market_context_ts(
    session: AsyncSession, trade: TradeModel
) -> tuple[datetime | None, datetime | None, str | None]:
    row = await MarketsRepository(session).latest_at_or_before(trade.condition_id, trade.trade_ts)
    if row is None or not isinstance(row.raw_market_json, dict):
        return None, None, None
    raw = row.raw_market_json
    open_ts = _first_ts(raw, ("createdAt", "created_at", "startDate", "start_date"))
    end_ts = _first_ts(raw, ("endDate", "end_date", "closedTime", "closed_time"))
    return open_ts, end_ts, _event_id_from_raw(raw)


def _event_id_from_raw(raw: object | None) -> str | None:
    if not isinstance(raw, dict):
        return None
    events = raw.get("events")
    if not isinstance(events, list) or not events:
        return None
    first = events[0]
    if not isinstance(first, dict):
        return None
    event_id = first.get("id")
    return str(event_id) if event_id is not None else None


def _first_ts(raw: dict[str, Any], keys: tuple[str, ...]) -> datetime | None:
    for key in keys:
        parsed = _parse_ts(raw.get(key))
        if parsed is not None:
            return parsed
    return None


def _parse_ts(value: object) -> datetime | None:
    if isinstance(value, datetime):
        return value
    if not isinstance(value, str) or not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None


async def _load_market_priors(session: AsyncSession, trade: TradeModel) -> list[MarketCountFill]:
    start = trade.trade_ts - timedelta(days=7)
    result = await session.execute(
        select(
            TradeModel.trade_ts,
            TradeModel.proxy_wallet,
            TradeModel.notional_usdc,
            TradeModel.fill_fingerprint,
            TradeModel.side,
            TradeModel.price,
        )
        .where(TradeModel.condition_id == trade.condition_id)
        .where(TradeModel.trade_ts >= start)
        .where(TradeModel.trade_ts < trade.trade_ts)
        .order_by(TradeModel.trade_ts.desc())
        .limit(_PRIOR_LIMIT)
    )
    return [_row_to_market_fill(row) for row in result.all()]


async def _load_wallet_priors(session: AsyncSession, trade: TradeModel) -> list[MarketCountFill]:
    result = await session.execute(
        select(
            TradeModel.trade_ts,
            TradeModel.proxy_wallet,
            TradeModel.notional_usdc,
            TradeModel.fill_fingerprint,
            TradeModel.side,
            TradeModel.price,
        )
        .where(TradeModel.condition_id == trade.condition_id)
        .where(TradeModel.proxy_wallet == trade.proxy_wallet)
        .where(TradeModel.trade_ts < trade.trade_ts)
        .order_by(TradeModel.trade_ts.desc())
        .limit(_PRIOR_LIMIT)
    )
    return [_row_to_market_fill(row) for row in result.all()]


async def _load_archive_wallet_fills(
    session: AsyncSession, trade: TradeModel
) -> list[MarketCountFill]:
    """Cross-market archive priors for wallet median / cadence / round-trip."""
    if not trade.proxy_wallet:
        return []
    result = await session.execute(
        select(
            TradeModel.trade_ts,
            TradeModel.proxy_wallet,
            TradeModel.notional_usdc,
            TradeModel.fill_fingerprint,
            TradeModel.side,
            TradeModel.price,
        )
        .where(TradeModel.proxy_wallet == trade.proxy_wallet)
        .where(TradeModel.trade_ts < trade.trade_ts)
        .order_by(TradeModel.trade_ts.desc())
        .limit(_PRIOR_LIMIT)
    )
    return [_row_to_market_fill(row) for row in result.all()]


async def _sibling_wallet_fills(
    session: AsyncSession, trade: TradeModel, event_id: str | None
) -> list[MarketCountFill]:
    if not event_id or not trade.proxy_wallet:
        return []
    result = await session.execute(
        select(
            TradeModel.trade_ts,
            TradeModel.proxy_wallet,
            TradeModel.notional_usdc,
            TradeModel.fill_fingerprint,
            TradeModel.side,
            TradeModel.price,
            TradeModel.condition_id,
        )
        .where(TradeModel.proxy_wallet == trade.proxy_wallet)
        .where(TradeModel.condition_id != trade.condition_id)
        .where(TradeModel.trade_ts < trade.trade_ts)
        .where(TradeModel.trade_ts >= trade.trade_ts - timedelta(days=7))
        .order_by(TradeModel.trade_ts.desc())
        .limit(_SIBLING_TRADE_LIMIT)
    )
    return await _filter_sibling_rows(session, trade, event_id, result.all())


async def _filter_sibling_rows(
    session: AsyncSession,
    trade: TradeModel,
    event_id: str,
    rows: Sequence[tuple[object, ...]],
) -> list[MarketCountFill]:
    repo = MarketsRepository(session)
    event_by_cid: dict[str, str | None] = {}
    out: list[MarketCountFill] = []
    for row in rows:
        fill = await _sibling_fill_if_same_event(repo, trade, event_id, event_by_cid, row)
        if fill is not None:
            out.append(fill)
    return out


async def _sibling_fill_if_same_event(
    repo: MarketsRepository,
    trade: TradeModel,
    event_id: str,
    event_by_cid: dict[str, str | None],
    row: tuple[object, ...],
) -> MarketCountFill | None:
    *fill_parts, condition_id = row
    cid = str(condition_id or "")
    if not cid:
        return None
    mapped = await _event_id_for_condition(repo, trade, event_by_cid, cid)
    if mapped != event_id:
        return None
    return _row_to_market_fill(tuple(fill_parts))


async def _event_id_for_condition(
    repo: MarketsRepository,
    trade: TradeModel,
    event_by_cid: dict[str, str | None],
    cid: str,
) -> str | None:
    if cid in event_by_cid:
        return event_by_cid[cid]
    if len(event_by_cid) >= _SIBLING_CONDITION_CAP:
        return None
    market = await repo.latest_at_or_before(cid, trade.trade_ts)
    raw = None if market is None else market.raw_market_json
    event_by_cid[cid] = _event_id_from_raw(raw)
    return event_by_cid[cid]


def _row_to_market_fill(row: tuple[object, ...]) -> MarketCountFill:
    trade_ts, wallet, notional, fp, side, price = row
    return MarketCountFill(
        trade_ts=trade_ts,  # type: ignore[arg-type]
        proxy_wallet=str(wallet or ""),
        notional_usdc=Decimal(str(notional)) if notional is not None else None,
        fill_fingerprint=str(fp) if fp is not None else None,
        strength="strong" if fp is not None else "weak",
        side=str(side or ""),
        price=Decimal(str(price)) if price is not None else None,
    )


def _to_tape_peers(fills: list[MarketCountFill]) -> list[TapePeerFill]:
    return [
        TapePeerFill(
            trade_ts=f.trade_ts,
            side=str(f.side or ""),
            notional_usdc=f.notional_usdc,
            price=f.price,
            proxy_wallet=f.proxy_wallet,
        )
        for f in fills
    ]


async def _fills_in_tx_count(session: AsyncSession, trade: TradeModel) -> int | None:
    if not trade.transaction_hash:
        return None
    result = await session.execute(
        select(func.count())
        .select_from(TradeModel)
        .where(TradeModel.transaction_hash == trade.transaction_hash)
        .where(TradeModel.proxy_wallet == trade.proxy_wallet)
    )
    count = result.scalar_one()
    return int(count) if count is not None else None


async def _latest_funding(session: AsyncSession, proxy_wallet: str) -> ProxyFundingModel | None:
    stmt = (
        select(ProxyFundingModel)
        .where(ProxyFundingModel.proxy_wallet == proxy_wallet)
        .order_by(ProxyFundingModel.known_at.desc())
        .limit(1)
    )
    return (await session.execute(stmt)).scalars().first()


def _funding_fields(
    funding: ProxyFundingModel | None,
) -> tuple[bool, bool, str | None, str | None]:
    if funding is None:
        return False, False, None, None
    protocol_only = funding_payload_has_protocol_funder(funding.payload)
    funder = payload_first_funder(funding.payload)
    exact = funder is not None and not protocol_only
    token = _payload_str(funding.payload, "first_funding_token")
    return exact, protocol_only, funding.owner_address, token


def _payload_str(payload: object | None, key: str) -> str | None:
    if not isinstance(payload, dict):
        return None
    value = payload.get(key)
    return value if isinstance(value, str) and value else None


async def _lifetime_fields(session: AsyncSession, trade: TradeModel) -> dict[str, Any]:
    wallet = await _latest_wallet(session, trade.proxy_wallet)
    status = trade.wallet_hydrate_status
    if wallet is not None and wallet.wallet_hydrate_status:
        status = wallet.wallet_hydrate_status
    hydrate = _hydrate_map(None if wallet is None else wallet.payload)
    last_ts = _hydrate_ts(hydrate, "last_trade_ts")
    volume = _hydrate_decimal(hydrate, "lifetime_volume_usdc")
    prior_count = _hydrate_int(hydrate, "trade_count")
    if prior_count is None and wallet is not None and wallet.lifetime_is_first_trade is True:
        prior_count = 0
    return {
        "hydrate_status": status,
        "last_ts": last_ts,
        "volume": volume,
        "prior_count": prior_count,
        "wins": _hydrate_int(hydrate, "wins"),
        "resolved": _hydrate_int(hydrate, "resolved_bets"),
        "expected": _hydrate_float(hydrate, "expected_wins"),
        "pnl": _hydrate_float(hydrate, "realized_pnl_sum"),
        "cost": _hydrate_float(hydrate, "cost_basis_sum"),
    }


async def _latest_wallet(session: AsyncSession, proxy_wallet: str) -> ArchiveWalletModel | None:
    result = await session.execute(
        select(ArchiveWalletModel)
        .where(ArchiveWalletModel.proxy_wallet == proxy_wallet)
        .order_by(ArchiveWalletModel.known_at.desc())
        .limit(1)
    )
    return result.scalar_one_or_none()


def _hydrate_map(payload: object | None) -> dict[str, Any] | None:
    if is_stub_hydrate_payload(payload) or not isinstance(payload, dict):
        return None
    return payload


def _hydrate_ts(hydrate: dict[str, Any] | None, key: str) -> datetime | None:
    if hydrate is None:
        return None
    value = hydrate.get(key)
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return datetime.fromtimestamp(value, tz=UTC)
    if isinstance(value, float):
        return datetime.fromtimestamp(int(value), tz=UTC)
    return _parse_ts(value)


def _hydrate_decimal(hydrate: dict[str, Any] | None, key: str) -> Decimal | None:
    if hydrate is None:
        return None
    value = hydrate.get(key)
    if value is None:
        return None
    try:
        return Decimal(str(value))
    except (ArithmeticError, ValueError):
        return None


def _hydrate_int(hydrate: dict[str, Any] | None, key: str) -> int | None:
    if hydrate is None:
        return None
    value = hydrate.get(key)
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return value
    try:
        return int(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return None


def _hydrate_float(hydrate: dict[str, Any] | None, key: str) -> float | None:
    if hydrate is None:
        return None
    value = hydrate.get(key)
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    try:
        return float(str(value))
    except (TypeError, ValueError):
        return None


def _counterparty_list(trade: TradeModel) -> list[str] | None:
    return _normalize_counterparties(trade.counterparty_wallets)


def _normalize_counterparties(raw: object) -> list[str] | None:
    if isinstance(raw, list):
        return _nonempty_str_list(raw)
    if isinstance(raw, str) and raw:
        return [raw]
    return None


def _nonempty_str_list(items: list[object]) -> list[str] | None:
    out = [str(item) for item in items if item]
    return out or None


def _wash_and_signed(
    trade: TradeModel, priors: list[MarketCountFill]
) -> tuple[dict[str, Any], dict[str, Any]]:
    day = window_fills(priors, trade.trade_ts, timedelta(hours=24))
    hour = window_fills(priors, trade.trade_ts, timedelta(hours=1))
    vol = admitted_volume(day)
    size_vs = None
    if trade.notional_usdc is not None and vol > 0:
        size_vs = trade.notional_usdc / vol
    wash = {
        "volume": vol if vol > 0 else None,
        "share": 0.0 if vol > 0 else None,
        "size_vs": size_vs,
    }
    prior_price = _latest_price(hour) or _latest_price(day)
    flow_1h = signed_flow_usdc(hour)
    flow_24h = signed_flow_usdc(day)
    lambda_1h = convention_kyle_lambda(
        trade_price=trade.price, prior_price=prior_price, signed_flow_usdc=flow_1h
    )
    signed = {
        "imbalance": buy_imbalance(hour),
        "lambda_1h": lambda_1h,
        "lambda_24h": convention_kyle_lambda(
            trade_price=trade.price, prior_price=prior_price, signed_flow_usdc=flow_24h
        ),
        "lambda_pct": lambda_percentile_v1(
            trade_ts=trade.trade_ts,
            trade_price=trade.price,
            market_priors=priors,
            subject_lambda=lambda_1h,
        ),
        "depth": size_over_implied_depth_v1(
            notional_usdc=trade.notional_usdc, kyle_lambda=lambda_1h
        ),
    }
    return wash, signed


def _latest_price(fills: list[MarketCountFill]) -> Decimal | None:
    priced = [f for f in fills if f.price is not None]
    if not priced:
        return None
    return max(priced, key=lambda f: f.trade_ts).price
