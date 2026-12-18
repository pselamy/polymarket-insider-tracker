"""Wave-1 in-market / tape peer Useful producers."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from decimal import Decimal

from polymarket_insider_tracker.ingestor.archive.core_bias import FIELD_OK
from polymarket_insider_tracker.ingestor.archive.core_producers import ProducerResult
from polymarket_insider_tracker.ingestor.archive.useful_outcome_share import share_from_priors

__all__ = ["produce_tape_peer_useful", "TapePeerFill"]


class TapePeerFill:
    __slots__ = ("trade_ts", "side", "notional_usdc", "price", "proxy_wallet")

    def __init__(
        self,
        *,
        trade_ts: datetime,
        side: str,
        notional_usdc: Decimal | None,
        price: Decimal | None,
        proxy_wallet: str,
    ) -> None:
        self.trade_ts = trade_ts
        self.side = side
        self.notional_usdc = notional_usdc
        self.price = price
        self.proxy_wallet = proxy_wallet


def produce_tape_peer_useful(
    *,
    trade_ts: datetime,
    side: str,
    notional_usdc: Decimal | None,
    price: Decimal | None,
    proxy_wallet: str,
    fills_in_tx: int | None,
    receipt_ok: bool,
    prior_wallet_fills: Sequence[TapePeerFill],
    prior_market_fills: Sequence[TapePeerFill],
    outcome_side_prior: Decimal | None = None,
    outcome_wallet_side_prior: Decimal | None = None,
    secs_since_first_entry: tuple[int | None, str] | None = None,
    hedged: tuple[bool | None, str] | None = None,
) -> ProducerResult:
    """In-market peers + fills_in_tx honesty."""
    fills_val, fills_status = _fills_in_tx(fills_in_tx, receipt_ok)
    first_entry = secs_since_first_entry or _secs_since_first_entry(
        trade_ts, proxy_wallet, prior_wallet_fills
    )
    share, share_status = _resolve_share(
        notional_usdc,
        side=side,
        proxy_wallet=proxy_wallet,
        prior_market_fills=prior_market_fills,
        outcome_side_prior=outcome_side_prior,
        outcome_wallet_side_prior=outcome_wallet_side_prior,
    )
    hedged_val, hedged_status = hedged or _hedged(side, prior_wallet_fills)
    rising, rising_status = _adding_into_rise(side, price, prior_market_fills)
    split, split_status = _split_order(prior_wallet_fills)
    values = {
        "fills_in_tx": fills_val,
        "secs_since_first_entry": first_entry[0],
        "share_of_side_volume": share,
        "hedged": hedged_val,
        "adding_into_rise": rising,
        "split_order_pattern": split,
    }
    field_status = {
        "fills_in_tx": fills_status,
        "secs_since_first_entry": first_entry[1],
        "share_of_side_volume": share_status,
        "hedged": hedged_status,
        "adding_into_rise": rising_status,
        "split_order_pattern": split_status,
    }
    return ProducerResult(status="partial", values=values, field_status=field_status)


def _fills_in_tx(fills_in_tx: int | None, receipt_ok: bool) -> tuple[int | None, str]:
    if not receipt_ok:
        return None, "receipt_incomplete"
    if fills_in_tx is None:
        return None, "fills_in_tx_missing"
    return fills_in_tx, FIELD_OK


def _secs_since_first_entry(
    trade_ts: datetime,
    wallet: str,
    priors: Sequence[TapePeerFill],
) -> tuple[int | None, str]:
    earlier = [f.trade_ts for f in priors if f.proxy_wallet == wallet and f.trade_ts < trade_ts]
    if not earlier:
        return None, "no_prior_entry"
    first = min(earlier)
    return int((trade_ts - first).total_seconds()), FIELD_OK


def _resolve_share(
    notional: Decimal | None,
    *,
    side: str,
    proxy_wallet: str,
    prior_market_fills: Sequence[TapePeerFill],
    outcome_side_prior: Decimal | None,
    outcome_wallet_side_prior: Decimal | None,
) -> tuple[float | None, str]:
    """Prefer uncapped outcome aggregates; fall back to in-memory priors for unit tests."""
    if outcome_side_prior is not None and outcome_wallet_side_prior is not None:
        return share_from_priors(
            notional,
            outcome_side_prior=outcome_side_prior,
            wallet_side_prior=outcome_wallet_side_prior,
        )
    side_prior, wallet_prior = _side_wallet_notionals(side, proxy_wallet, prior_market_fills)
    return share_from_priors(
        notional, outcome_side_prior=side_prior, wallet_side_prior=wallet_prior
    )


def _side_wallet_notionals(
    side: str, wallet: str, priors: Sequence[TapePeerFill]
) -> tuple[Decimal, Decimal]:
    return _sum_side(side, priors), _sum_wallet_side(side, wallet, priors)


def _sum_side(side: str, priors: Sequence[TapePeerFill]) -> Decimal:
    total = Decimal(0)
    for fill in priors:
        total = _add_if_side(total, side, fill)
    return total


def _sum_wallet_side(side: str, wallet: str, priors: Sequence[TapePeerFill]) -> Decimal:
    total = Decimal(0)
    for fill in priors:
        if fill.proxy_wallet != wallet:
            continue
        total = _add_if_side(total, side, fill)
    return total


def _add_if_side(total: Decimal, side: str, fill: TapePeerFill) -> Decimal:
    if fill.side != side or fill.notional_usdc is None:
        return total
    return total + fill.notional_usdc


def _hedged(side: str, priors: Sequence[TapePeerFill]) -> tuple[bool | None, str]:
    opposite = "SELL" if side.upper() == "BUY" else "BUY"
    if any(f.side.upper() == opposite for f in priors):
        return True, FIELD_OK
    if not priors:
        return None, "hedge_evidence_missing"
    return False, FIELD_OK


def _adding_into_rise(
    side: str,
    price: Decimal | None,
    priors: Sequence[TapePeerFill],
) -> tuple[bool | None, str]:
    if price is None:
        return None, "price_missing"
    priced = [f for f in priors if f.price is not None]
    if len(priced) < 1:
        return None, "prior_prints_absent"
    last = max(priced, key=lambda f: f.trade_ts)
    assert last.price is not None
    rising = price > last.price
    buying = side.upper() == "BUY"
    return buying and rising, FIELD_OK


def _split_order(priors: Sequence[TapePeerFill]) -> tuple[bool | None, str]:
    if len(priors) < 2:
        return None, "split_evidence_thin"
    return True, FIELD_OK
