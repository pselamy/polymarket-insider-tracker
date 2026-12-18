"""Shared Core field materialization for enrichment and rematerialize."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime, timedelta
from decimal import Decimal

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from polymarket_insider_tracker.ingestor.archive.archive_wallet_core import (
    ArchiveWalletPriorFill,
    produce_archive_wallet_core,
)
from polymarket_insider_tracker.ingestor.archive.core_bias import combine_producer_results
from polymarket_insider_tracker.ingestor.archive.core_order import sorted_by_tape_order
from polymarket_insider_tracker.ingestor.archive.core_producers import ProducerResult
from polymarket_insider_tracker.ingestor.archive.core_v2_audit import end_date_from_raw_market
from polymarket_insider_tracker.ingestor.archive.funding_cluster_core import ClusterMarketFill
from polymarket_insider_tracker.ingestor.archive.funding_cluster_query import (
    exact_funder_cohort_async,
    payload_first_funder,
)
from polymarket_insider_tracker.ingestor.archive.funding_sync import funding_payload_current
from polymarket_insider_tracker.ingestor.archive.funding_transfer import (
    funding_payload_has_protocol_funder,
)
from polymarket_insider_tracker.ingestor.archive.market_context_core import (
    PRIOR_PRINTS_LIMIT,
    PRIOR_PRINTS_LOOKBACK,
    MarketContextCoreInputs,
    TapePricePrint,
    blocked_price_before_lags,
    produce_market_context_core,
    stabilize_prior_prints,
)
from polymarket_insider_tracker.ingestor.archive.same_side_burst_core import (
    SameSideBurstInputs,
    SameSideFill,
    produce_same_side_burst_core,
)
from polymarket_insider_tracker.ingestor.archive.single_trade_core import (
    SingleTradeCoreInputs,
    match_once_notionals,
    produce_single_trade_core,
)
from polymarket_insider_tracker.ingestor.archive.wallet_funding_core import (
    WalletFundingCoreInputs,
    produce_wallet_funding_core,
)
from polymarket_insider_tracker.ingestor.archive.wallet_in_market_core import (
    WalletInMarketFill,
    WalletInMarketInputs,
    produce_wallet_in_market_core,
)
from polymarket_insider_tracker.storage.models import (
    ArchiveWalletModel,
    MarketVersionModel,
    ProxyFundingModel,
    TradeModel,
)
from polymarket_insider_tracker.storage.repos import MarketsRepository

__all__ = ["build_core_producer_result"]

_FILL_COLS = (
    TradeModel.trade_ts,
    TradeModel.observation_id,
    TradeModel.proxy_wallet,
    TradeModel.side,
    TradeModel.token_id,
    TradeModel.price,
    TradeModel.size_shares,
    TradeModel.block_number,
    TradeModel.log_index,
    TradeModel.notional_usdc,
    TradeModel.fill_fingerprint,
)


async def build_core_producer_result(session: AsyncSession, trade: TradeModel) -> ProducerResult:
    """Assemble all Core producer waves for one featured trade."""
    market = await MarketsRepository(session).latest_at_or_before(
        trade.condition_id, trade.trade_ts
    )
    notionals_24h = await _market_fp_notionals(session, trade, hours=24)
    notionals_1h = await _market_fp_notionals(session, trade, hours=1)
    volume = sum(notionals_24h, start=Decimal(0)) if notionals_24h else None
    end_date = end_date_from_raw_market(None if market is None else market.raw_market_json)
    core = produce_single_trade_core(
        SingleTradeCoreInputs(
            price=trade.price,
            size_shares=trade.size_shares,
            notional_usdc=trade.notional_usdc,
            exposure_increases=str(trade.side or "").upper() == "BUY",
            trade_ts=trade.trade_ts,
            end_date=end_date,
            market_volume_fp_once=volume,
            wash_cleaned_denominator=False,
        )
    )
    market_context = await _market_context_result(
        session, trade, market=market, notionals_1h=notionals_1h, notionals_24h=notionals_24h
    )
    wallet_fills = await _load_wallet_condition_fills(session, trade)
    side_fills = await _load_side_token_fills(session, trade)
    wallet_in_market = produce_wallet_in_market_core(
        WalletInMarketInputs(
            subject_wallet=str(trade.proxy_wallet),
            subject_token_id=str(trade.token_id),
            subject_side=str(trade.side or ""),
            subject_observation_id=str(trade.observation_id),
            wallet_fills=wallet_fills,
            side_first_entries=_first_entries_by_wallet(side_fills),
        )
    )
    same_side = produce_same_side_burst_core(
        SameSideBurstInputs(
            subject_wallet=str(trade.proxy_wallet),
            subject_observation_id=str(trade.observation_id),
            subject_trade_ts=trade.trade_ts,
            matching_side_fills=_to_same_side_fills(side_fills),
        )
    )
    wallet_funding = await _wallet_funding_result(session, trade)
    archive_wallet = await _archive_wallet_result(session, trade, market=market)
    return combine_producer_results(
        core, market_context, wallet_in_market, same_side, wallet_funding, archive_wallet
    )


async def _wallet_funding_result(session: AsyncSession, trade: TradeModel) -> ProducerResult:
    """Bind wallet/funding Core to this trade's arm statuses (no cross-arm leaks)."""
    wallet = await _latest_wallet(session, str(trade.proxy_wallet))
    funding = await _latest_funding(session, str(trade.proxy_wallet))
    hyd_status = _trade_arm_status(
        trade.wallet_hydrate_status, None if wallet is None else wallet.wallet_hydrate_status
    )
    fund_status = _trade_arm_status(
        trade.funding_lookup_status, None if funding is None else funding.funding_lookup_status
    )
    # Trade arm is authoritative for miss/pending (no later-hit leak). Payload attach
    # still requires the latest dim to match the success class (S-027 trade/dim skew).
    funding_bound, fund_status = _bound_funding_dim(funding, fund_status)
    wallet_bound, hyd_status = _bound_hydrate_dim(wallet, hyd_status)
    cohort = await _exact_cohort_for_funding(session, trade=trade, funding=funding_bound)
    market_fills = await _cluster_market_fills(
        session, trade=trade, cohort=cohort, funding=funding_bound
    )
    funder_wallet = await _funder_wallet_as_of(session, trade=trade, funding=funding_bound)
    return produce_wallet_funding_core(
        WalletFundingCoreInputs(
            wallet_hydrate_status=hyd_status,
            funding_lookup_status=fund_status,
            archive_start_at=trade.archive_start_at,
            trade_ts=trade.trade_ts,
            trade_notional_usdc=trade.notional_usdc,
            hydrate_payload=None if wallet_bound is None else wallet_bound.payload,
            funding_payload=None if funding_bound is None else funding_bound.payload,
            funding_source=None if funding_bound is None else funding_bound.funding_source,
            first_funding_exact=(
                None if funding_bound is None else funding_bound.first_funding_exact
            ),
            owner_address=None if funding_bound is None else funding_bound.owner_address,
            wallet_type=None if funding_bound is None else funding_bound.wallet_type,
            wallet_created_at=None if funding_bound is None else funding_bound.wallet_created_at,
            lifetime_is_first_trade=(
                None if wallet_bound is None else wallet_bound.lifetime_is_first_trade
            ),
            subject_wallet=str(trade.proxy_wallet),
            subject_token_id=str(trade.token_id) if trade.token_id is not None else None,
            subject_fingerprint=(str(trade.fill_fingerprint) if trade.fill_fingerprint else None),
            exact_funder_cohort=cohort,
            cluster_market_fills=market_fills,
            funder_hydrate_status=(
                None if funder_wallet is None else funder_wallet.wallet_hydrate_status
            ),
            funder_hydrate_payload=None if funder_wallet is None else funder_wallet.payload,
        )
    )


def _trade_arm_status(trade_status: str | None, dimension_status: str | None) -> str | None:
    """Prefer the trade row arm; fall back to dimension only when trade status is unset."""
    return trade_status or dimension_status


def _funding_arm_binds_payload(status: str | None) -> bool:
    """Hit/partial/miss may attach proxy_funding when trade and dim agree."""
    return status in {"hit", "partial", "miss"}


def _hydrate_arm_binds_payload(status: str | None) -> bool:
    """Only hydrate hit may attach wallet lifetime payload into Core."""
    return status == "hit"


def _bound_hydrate_dim(
    wallet: ArchiveWalletModel | None, hyd_status: str | None
) -> tuple[ArchiveWalletModel | None, str | None]:
    """Attach wallet payload only when trade allows hit and latest dim is a full hit."""
    if not _hydrate_arm_binds_payload(hyd_status) or wallet is None:
        return None, hyd_status
    if wallet.wallet_hydrate_status != "hit":
        return None, wallet.wallet_hydrate_status
    if wallet.lifetime_is_first_trade is None:
        # Trade stamped hit while dim is hit+null first-trade (S-027) — do not emit ok_null.
        return None, "partial"
    return wallet, hyd_status


def _bound_funding_dim(
    funding: ProxyFundingModel | None, fund_status: str | None
) -> tuple[ProxyFundingModel | None, str | None]:
    """Attach funding dim when trade and latest dim agree on a bindable status.

    Hit/partial: require matching success class; drop protocol ``first_funder`` payloads
    (S-028). Miss: require agreed miss + current Transfer schema so creation/capital/
    genesis sidecars reach Core (soak14 Fail B) without leaking a later hit onto a miss
    trade (S-030).
    """
    if not _funding_arm_binds_payload(fund_status) or funding is None:
        return None, fund_status
    if fund_status == "miss":
        return _bound_funding_miss_dim(funding, fund_status)
    return _bound_funding_success_dim(funding, fund_status)


def _bound_funding_success_dim(
    funding: ProxyFundingModel, fund_status: str
) -> tuple[ProxyFundingModel | None, str | None]:
    if funding.funding_lookup_status not in {"hit", "partial"}:
        # S-030: stale trade hit must demote to the latest dim status (no payload).
        return None, funding.funding_lookup_status
    if funding_payload_has_protocol_funder(funding.payload):
        # Keep arm status; omit payload so Core stamps funding_hit_no_evidence (S-028).
        return None, fund_status
    return funding, fund_status


def _bound_funding_miss_dim(
    funding: ProxyFundingModel, fund_status: str
) -> tuple[ProxyFundingModel | None, str | None]:
    if funding.funding_lookup_status != "miss":
        # Trade miss must not attach a later hit/partial dim.
        return None, fund_status
    if not funding_payload_current(funding.payload):
        return None, fund_status
    if funding_payload_has_protocol_funder(funding.payload):
        return None, fund_status
    return funding, fund_status


async def _funder_wallet_as_of(
    session: AsyncSession, *, trade: TradeModel, funding: ProxyFundingModel | None
) -> ArchiveWalletModel | None:
    if funding is None or funding.first_funding_exact is not True or trade.trade_ts is None:
        return None
    funder = payload_first_funder(funding.payload)
    if funder is None:
        return None
    return await _wallet_known_at_or_before(session, funder, trade.trade_ts)


async def _wallet_known_at_or_before(
    session: AsyncSession, proxy_wallet: str, known_at: datetime
) -> ArchiveWalletModel | None:
    result = await session.execute(
        select(ArchiveWalletModel)
        .where(ArchiveWalletModel.proxy_wallet == proxy_wallet)
        .where(ArchiveWalletModel.known_at <= known_at)
        .order_by(ArchiveWalletModel.known_at.desc())
        .limit(1)
    )
    return result.scalar_one_or_none()


async def _cluster_market_fills(
    session: AsyncSession,
    *,
    trade: TradeModel,
    cohort: tuple[str, ...],
    funding: ProxyFundingModel | None,
) -> tuple[ClusterMarketFill, ...]:
    if funding is None or funding.first_funding_exact is not True:
        return ()
    members = {str(trade.proxy_wallet), *cohort}
    rows = await _load_cluster_fill_rows(session, trade=trade, members=members)
    return tuple(_cluster_fill_from_row(row) for row in rows if _cluster_fill_row_ok(row))


async def _load_cluster_fill_rows(
    session: AsyncSession, *, trade: TradeModel, members: set[str]
) -> list[tuple[object, object, object, object]]:
    result = await session.execute(
        select(
            TradeModel.proxy_wallet,
            TradeModel.token_id,
            TradeModel.notional_usdc,
            TradeModel.fill_fingerprint,
        )
        .where(TradeModel.condition_id == trade.condition_id)
        .where(TradeModel.trade_ts <= trade.trade_ts)
        .where(TradeModel.proxy_wallet.in_(members))
        .where(TradeModel.fill_fingerprint.is_not(None))
    )
    return list(result.all())


def _cluster_fill_row_ok(row: tuple[object, object, object, object]) -> bool:
    wallet, token_id, notional, fingerprint = row
    return (
        wallet is not None
        and token_id is not None
        and notional is not None
        and fingerprint is not None
    )


def _cluster_fill_from_row(row: tuple[object, object, object, object]) -> ClusterMarketFill:
    wallet, token_id, notional, fingerprint = row
    return ClusterMarketFill(
        proxy_wallet=str(wallet),
        token_id=str(token_id),
        notional_usdc=Decimal(str(notional)),
        fill_fingerprint=str(fingerprint),
    )


async def _exact_cohort_for_funding(
    session: AsyncSession, *, trade: TradeModel, funding: ProxyFundingModel | None
) -> tuple[str, ...]:
    if funding is None or funding.first_funding_exact is not True:
        return ()
    funder = payload_first_funder(funding.payload)
    if funder is None or trade.trade_ts is None:
        return ()
    wallets = await exact_funder_cohort_async(session, funder=funder, trade_ts=trade.trade_ts)
    return tuple(wallets)


async def _archive_wallet_result(
    session: AsyncSession, trade: TradeModel, *, market: MarketVersionModel | None
) -> ProducerResult:
    priors = await _archive_prior_fills(session, trade)
    return produce_archive_wallet_core(
        subject_event_id=_event_id_from_raw(None if market is None else market.raw_market_json),
        subject_series_slug=None if market is None else market.series_slug,
        prior_fills=priors,
    )


async def _archive_prior_fills(
    session: AsyncSession, trade: TradeModel
) -> list[ArchiveWalletPriorFill]:
    """Uncapped FP-once archive priors (newest-first de-dupe); no row limit."""
    result = await session.execute(
        select(
            TradeModel.condition_id,
            TradeModel.fill_fingerprint,
            TradeModel.notional_usdc,
        )
        .where(TradeModel.proxy_wallet == trade.proxy_wallet)
        .where(TradeModel.trade_ts < trade.trade_ts)
        .where(TradeModel.fill_fingerprint.is_not(None))
        .order_by(
            TradeModel.trade_ts.desc(),
            TradeModel.block_number.desc().nulls_first(),
            TradeModel.log_index.desc().nulls_first(),
            TradeModel.observation_id.desc(),
        )
    )
    selected = _match_once_condition_notionals(result.all())
    return await _priors_with_market_keys(session, trade, selected)


def _match_once_condition_notionals(
    rows: Sequence[tuple[object, object, object]],
) -> list[tuple[str, Decimal]]:
    seen: set[str] = set()
    selected: list[tuple[str, Decimal]] = []
    for row in rows:
        item = _condition_notional_once(row, seen)
        if item is not None:
            selected.append(item)
    return selected


def _condition_notional_once(
    row: tuple[object, object, object], seen: set[str]
) -> tuple[str, Decimal] | None:
    cid, fp, notional = row
    if cid is None or fp is None or notional is None:
        return None
    key = str(fp)
    if key in seen:
        return None
    seen.add(key)
    return str(cid), Decimal(str(notional))


async def _priors_with_market_keys(
    session: AsyncSession,
    trade: TradeModel,
    selected: list[tuple[str, Decimal]],
) -> list[ArchiveWalletPriorFill]:
    repo = MarketsRepository(session)
    keys = await _market_keys_by_condition(repo, trade, {cid for cid, _ in selected})
    return [
        ArchiveWalletPriorFill(
            event_id=keys[cid][0],
            series_slug=keys[cid][1],
            notional_usdc=notional,
        )
        for cid, notional in selected
    ]


async def _market_keys_by_condition(
    repo: MarketsRepository,
    trade: TradeModel,
    condition_ids: set[str],
) -> dict[str, tuple[str | None, str | None]]:
    out: dict[str, tuple[str | None, str | None]] = {}
    for condition_id in condition_ids:
        market = await repo.latest_at_or_before(condition_id, trade.trade_ts)
        out[condition_id] = (
            _event_id_from_raw(None if market is None else market.raw_market_json),
            None if market is None else market.series_slug,
        )
    return out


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


async def _latest_wallet(session: AsyncSession, proxy_wallet: str) -> ArchiveWalletModel | None:
    result = await session.execute(
        select(ArchiveWalletModel)
        .where(ArchiveWalletModel.proxy_wallet == proxy_wallet)
        .order_by(ArchiveWalletModel.known_at.desc())
        .limit(1)
    )
    return result.scalar_one_or_none()


async def _latest_funding(session: AsyncSession, proxy_wallet: str) -> ProxyFundingModel | None:
    result = await session.execute(
        select(ProxyFundingModel)
        .where(ProxyFundingModel.proxy_wallet == proxy_wallet)
        .order_by(ProxyFundingModel.known_at.desc())
        .limit(1)
    )
    return result.scalar_one_or_none()


async def _market_context_result(
    session: AsyncSession,
    trade: TradeModel,
    *,
    market: MarketVersionModel | None,
    notionals_1h: list[Decimal],
    notionals_24h: list[Decimal],
) -> ProducerResult:
    prints, truncated = await _prior_price_prints(session, trade)
    return produce_market_context_core(
        MarketContextCoreInputs(
            trade_ts=trade.trade_ts,
            trade_price=trade.price,
            trade_token_id=str(trade.token_id),
            regime=None if market is None else market.info_knowability_regime,
            question=None if market is None else market.question,
            end_date_present=end_date_from_raw_market(
                None if market is None else market.raw_market_json
            )
            is not None,
            raw_market_json=None if market is None else market.raw_market_json,
            token_outcomes=None if market is None else market.token_outcomes,
            volume_notionals_1h_fp_once=notionals_1h,
            volume_notionals_24h_fp_once=notionals_24h,
            prior_prints_fp_once=prints,
            prior_prints_truncated=truncated,
        )
    )


def _first_entries_by_wallet(fills: Sequence[WalletInMarketFill]) -> list[WalletInMarketFill]:
    ordered = sorted_by_tape_order(list(fills))
    seen: set[str] = set()
    out: list[WalletInMarketFill] = []
    for fill in ordered:
        if fill.proxy_wallet in seen:
            continue
        seen.add(fill.proxy_wallet)
        out.append(fill)
    return out


def _to_same_side_fills(fills: Sequence[WalletInMarketFill]) -> list[SameSideFill]:
    out: list[SameSideFill] = []
    for fill in fills:
        fingerprint = fill.fill_fingerprint
        if not fingerprint:
            continue
        out.append(
            SameSideFill(
                trade_ts=fill.trade_ts,
                observation_id=fill.observation_id,
                proxy_wallet=fill.proxy_wallet,
                notional_usdc=fill.notional_usdc,
                fill_fingerprint=fingerprint,
                block_number=fill.block_number,
                log_index=fill.log_index,
            )
        )
    return out


async def _prior_price_prints(
    session: AsyncSession, trade: TradeModel
) -> tuple[list[TapePricePrint], bool]:
    """Load newest-first priors; dual-query lag cutoffs when the cap hides them."""
    window_start = trade.trade_ts - PRIOR_PRINTS_LOOKBACK
    rows = await _fetch_prior_print_page(
        session, trade, window_start=window_start, at_or_before=None
    )
    truncated = len(rows) >= PRIOR_PRINTS_LIMIT
    prints = stabilize_prior_prints(rows)
    if not truncated:
        return prints, False
    rows, prints = await _supplement_prior_prints_at_lags(
        session, trade, window_start=window_start, rows=rows, prints=prints
    )
    still_blocked = bool(
        blocked_price_before_lags(truncated=True, prints=prints, trade_ts=trade.trade_ts)
    )
    return prints, still_blocked


async def _supplement_prior_prints_at_lags(
    session: AsyncSession,
    trade: TradeModel,
    *,
    window_start: datetime,
    rows: list[TapePricePrint],
    prints: list[TapePricePrint],
) -> tuple[list[TapePricePrint], list[TapePricePrint]]:
    """Fetch newest page at each blocked lag cutoff so hot markets can still resolve."""
    merged = list(rows)
    for lag in blocked_price_before_lags(truncated=True, prints=prints, trade_ts=trade.trade_ts):
        cutoff = trade.trade_ts - lag
        extra = await _fetch_prior_print_page(
            session, trade, window_start=window_start, at_or_before=cutoff
        )
        if not extra:
            continue
        merged.extend(extra)
        prints = stabilize_prior_prints(merged)
    return merged, prints


async def _fetch_prior_print_page(
    session: AsyncSession,
    trade: TradeModel,
    *,
    window_start: datetime,
    at_or_before: datetime | None,
) -> list[TapePricePrint]:
    upper = trade.trade_ts if at_or_before is None else at_or_before
    # Inclusive upper for lag anchors (definitional last print at/before cutoff).
    upper_clause = (
        TradeModel.trade_ts < trade.trade_ts
        if at_or_before is None
        else TradeModel.trade_ts <= upper
    )
    result = await session.execute(
        select(
            TradeModel.trade_ts,
            TradeModel.token_id,
            TradeModel.price,
            TradeModel.fill_fingerprint,
            TradeModel.observation_id,
        )
        .where(TradeModel.condition_id == trade.condition_id)
        .where(TradeModel.trade_ts >= window_start)
        .where(upper_clause)
        .where(TradeModel.trade_ts < trade.trade_ts)
        .where(TradeModel.fill_fingerprint.is_not(None))
        .order_by(
            TradeModel.trade_ts.desc(),
            TradeModel.fill_fingerprint.asc(),
            TradeModel.observation_id.asc(),
        )
        .limit(PRIOR_PRINTS_LIMIT)
    )
    return _tape_prints_from_rows(result.all())


def _tape_prints_from_rows(rows: Sequence[object]) -> list[TapePricePrint]:
    out: list[TapePricePrint] = []
    for trade_ts, token_id, price, fingerprint, observation_id in rows:
        if fingerprint is None or price is None or token_id is None:
            continue
        out.append(
            TapePricePrint(
                trade_ts=trade_ts,
                token_id=str(token_id),
                price=Decimal(price),
                fill_fingerprint=str(fingerprint),
                observation_id=str(observation_id),
            )
        )
    return out


async def _market_fp_notionals(
    session: AsyncSession, trade: TradeModel, *, hours: int
) -> list[Decimal]:
    window_start = trade.trade_ts - timedelta(hours=hours)
    result = await session.execute(
        select(TradeModel.fill_fingerprint, TradeModel.notional_usdc)
        .where(TradeModel.condition_id == trade.condition_id)
        .where(TradeModel.trade_ts >= window_start)
        .where(TradeModel.trade_ts < trade.trade_ts)
        .where(TradeModel.fill_fingerprint.is_not(None))
    )
    rows = [(str(fp), Decimal(n)) for fp, n in result.all() if fp is not None and n is not None]
    return match_once_notionals(rows)


async def _load_wallet_condition_fills(
    session: AsyncSession, trade: TradeModel
) -> list[WalletInMarketFill]:
    result = await session.execute(
        select(*_FILL_COLS)
        .where(TradeModel.condition_id == trade.condition_id)
        .where(TradeModel.proxy_wallet == trade.proxy_wallet)
        .where(TradeModel.trade_ts <= trade.trade_ts)
    )
    return [_to_wallet_fill(row) for row in result.all()]


async def _load_side_token_fills(
    session: AsyncSession, trade: TradeModel
) -> list[WalletInMarketFill]:
    result = await session.execute(
        select(*_FILL_COLS)
        .where(TradeModel.condition_id == trade.condition_id)
        .where(TradeModel.token_id == trade.token_id)
        .where(TradeModel.side == trade.side)
        .where(TradeModel.trade_ts <= trade.trade_ts)
    )
    return [_to_wallet_fill(row) for row in result.all()]


def _to_wallet_fill(row: tuple[object, ...]) -> WalletInMarketFill:
    (
        trade_ts,
        observation_id,
        proxy_wallet,
        side,
        token_id,
        price,
        size_shares,
        block_number,
        log_index,
        notional,
        fingerprint,
    ) = row
    return WalletInMarketFill(
        trade_ts=trade_ts,  # type: ignore[arg-type]
        observation_id=str(observation_id),
        proxy_wallet=str(proxy_wallet),
        side=str(side or ""),
        token_id=str(token_id),
        price=Decimal(str(price)),
        size_shares=Decimal(str(size_shares)),
        block_number=int(block_number) if block_number is not None else None,
        log_index=int(log_index) if log_index is not None else None,
        notional_usdc=Decimal(str(notional)) if notional is not None else Decimal(0),
        fill_fingerprint=str(fingerprint) if fingerprint is not None else "",
    )
