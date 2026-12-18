"""Staged Useful producer registry and combine helpers (011)."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Any

from polymarket_insider_tracker.constants import RECEIPT_VALUE_OK
from polymarket_insider_tracker.ingestor.archive.core_bias import FIELD_OK
from polymarket_insider_tracker.ingestor.archive.core_producers import ProducerResult, ProducerSpec
from polymarket_insider_tracker.ingestor.archive.useful_clocks import produce_clock_useful
from polymarket_insider_tracker.ingestor.archive.useful_funding_cluster import (
    produce_funding_cluster_useful,
)
from polymarket_insider_tracker.ingestor.archive.useful_lifetime import produce_lifetime_useful
from polymarket_insider_tracker.ingestor.archive.useful_market_counts import (
    MarketCountFill,
    produce_market_count_useful,
)
from polymarket_insider_tracker.ingestor.archive.useful_signed_flow import (
    produce_signed_flow_useful,
)
from polymarket_insider_tracker.ingestor.archive.useful_sync_entry import (
    produce_sync_entry_useful,
)
from polymarket_insider_tracker.ingestor.archive.useful_tape_peers import (
    TapePeerFill,
    produce_tape_peer_useful,
)
from polymarket_insider_tracker.ingestor.archive.useful_wash import produce_wash_useful

__all__ = [
    "UsefulBuildInputs",
    "build_useful_producer_result",
    "get_useful_producer",
    "register_useful_producer",
    "registered_useful_producers",
    "useful_honesty_from_arm_status",
]

_REGISTRY: dict[str, ProducerSpec] = {}


@dataclass(frozen=True)
class UsefulBuildInputs:
    trade_ts: datetime
    side: str
    proxy_wallet: str
    notional_usdc: Decimal | None
    price: Decimal | None
    market_open_ts: datetime | None
    receipt_status: str | None
    fills_in_tx: int | None
    wallet_hydrate_status: str | None
    exact_external_funder: bool
    protocol_only_inbound: bool
    owner_address: str | None
    signed_flow_kpi_published: bool
    wash_exclusions_complete: bool
    market_count_priors: Sequence[MarketCountFill]
    tape_peer_priors: Sequence[TapePeerFill]
    wallet_priors: Sequence[TapePeerFill]
    market_end_ts: datetime | None = None
    lifetime_last_trade_ts: datetime | None = None
    lifetime_volume_usdc: Decimal | None = None
    prior_trade_count: int | None = None
    lifetime_wins: int | None = None
    lifetime_resolved_bets: int | None = None
    lifetime_expected_wins: float | None = None
    lifetime_realized_pnl: float | None = None
    lifetime_cost_basis: float | None = None
    archive_wallet_fills: Sequence[MarketCountFill] = ()
    counterparty_wallets: list[str] | None = None
    first_funding_token: str | None = None
    volume_24h_ex_wash: Decimal | None = None
    market_wash_share_24h: float | None = None
    size_vs_volume_24h_ex_wash: Decimal | None = None
    kyle_lambda_1h: float | None = None
    kyle_lambda_24h: float | None = None
    buy_imbalance_1h: float | None = None
    lambda_percentile: float | None = None
    size_over_implied_depth: float | None = None
    co_trading_score: float | None = None
    subject_event_id: str | None = None
    cross_market_same_event: bool | None = None
    sibling_wallet_fills: Sequence[MarketCountFill] = ()
    outcome_side_prior: Decimal | None = None
    outcome_wallet_side_prior: Decimal | None = None
    secs_since_first_entry: tuple[int | None, str] | None = None
    hedged: tuple[bool | None, str] | None = None
    wallet_median_notional: Decimal | None = None


def register_useful_producer(spec: ProducerSpec) -> None:
    if spec.producer_id in _REGISTRY:
        raise ValueError(f"duplicate useful producer_id={spec.producer_id!r}")
    _REGISTRY[spec.producer_id] = spec


def get_useful_producer(producer_id: str) -> ProducerSpec | None:
    return _REGISTRY.get(producer_id)


def registered_useful_producers() -> Mapping[str, ProducerSpec]:
    return dict(_REGISTRY)


def useful_honesty_from_arm_status(arm_status: str | None) -> str:
    if arm_status in RECEIPT_VALUE_OK:
        return "ok"
    if arm_status == "skipped_budget":
        return "skipped_budget"
    if arm_status in {None, "", "not_attempted"}:
        return "not_attempted"
    return str(arm_status)


def build_useful_producer_result(inputs: UsefulBuildInputs) -> ProducerResult:
    """Run all staged Useful family producers and combine."""
    receipt_ok = inputs.receipt_status in RECEIPT_VALUE_OK
    parts = [
        produce_clock_useful(
            trade_ts=inputs.trade_ts,
            market_open_ts=inputs.market_open_ts,
            market_end_ts=inputs.market_end_ts,
        ),
        produce_market_count_useful(
            trade_ts=inputs.trade_ts,
            notional_usdc=inputs.notional_usdc,
            priors=inputs.market_count_priors,
        ),
        produce_tape_peer_useful(
            trade_ts=inputs.trade_ts,
            side=inputs.side,
            notional_usdc=inputs.notional_usdc,
            price=inputs.price,
            proxy_wallet=inputs.proxy_wallet,
            fills_in_tx=inputs.fills_in_tx,
            receipt_ok=receipt_ok,
            prior_wallet_fills=inputs.wallet_priors,
            prior_market_fills=inputs.tape_peer_priors,
            outcome_side_prior=inputs.outcome_side_prior,
            outcome_wallet_side_prior=inputs.outcome_wallet_side_prior,
            secs_since_first_entry=inputs.secs_since_first_entry,
            hedged=inputs.hedged,
        ),
        produce_lifetime_useful(
            wallet_hydrate_status=inputs.wallet_hydrate_status,
            trade_ts=inputs.trade_ts,
            lifetime_last_trade_ts=inputs.lifetime_last_trade_ts,
            lifetime_volume_usdc=inputs.lifetime_volume_usdc,
            trade_notional=inputs.notional_usdc,
            prior_trade_count=inputs.prior_trade_count,
            lifetime_wins=inputs.lifetime_wins,
            lifetime_resolved_bets=inputs.lifetime_resolved_bets,
            lifetime_expected_wins=inputs.lifetime_expected_wins,
            lifetime_realized_pnl=inputs.lifetime_realized_pnl,
            lifetime_cost_basis=inputs.lifetime_cost_basis,
            archive_wallet_fills=inputs.archive_wallet_fills,
            wallet_median_notional=inputs.wallet_median_notional,
        ),
        produce_wash_useful(
            wash_exclusions_complete=inputs.wash_exclusions_complete,
            size_vs_volume_24h_ex_wash=inputs.size_vs_volume_24h_ex_wash,
            volume_24h_ex_wash=inputs.volume_24h_ex_wash,
            market_wash_share_24h=inputs.market_wash_share_24h,
        ),
        produce_signed_flow_useful(
            signed_flow_kpi_published=inputs.signed_flow_kpi_published,
            kyle_lambda_1h=inputs.kyle_lambda_1h,
            kyle_lambda_24h=inputs.kyle_lambda_24h,
            lambda_percentile=inputs.lambda_percentile,
            size_over_implied_depth=inputs.size_over_implied_depth,
            buy_imbalance_1h=inputs.buy_imbalance_1h,
        ),
        produce_funding_cluster_useful(
            exact_external_funder=inputs.exact_external_funder,
            protocol_only_inbound=inputs.protocol_only_inbound,
            owner_address=inputs.owner_address,
            counterparty_wallets=inputs.counterparty_wallets,
            first_funding_token=inputs.first_funding_token,
            co_trading_score=inputs.co_trading_score,
        ),
        produce_sync_entry_useful(
            trade_ts=inputs.trade_ts,
            side=inputs.side,
            notional_usdc=inputs.notional_usdc,
            market_priors=inputs.market_count_priors,
            subject_event_id=inputs.subject_event_id,
            cross_market_same_event=inputs.cross_market_same_event,
            sibling_wallet_fills=inputs.sibling_wallet_fills,
        ),
    ]
    return _combine_useful_results(parts)


def _combine_useful_results(parts: Sequence[ProducerResult]) -> ProducerResult:
    values: dict[str, Any] = {}
    field_status: dict[str, str] = {}
    rollup = FIELD_OK
    for part in parts:
        values.update(part.values)
        field_status.update(part.field_status)
        rollup = _prefer_status(rollup, part.status)
    if any(str(code).startswith("gated_") for code in field_status.values()):
        rollup = "gated"
    elif any(code != FIELD_OK for code in field_status.values()):
        rollup = "partial"
    return ProducerResult(status=rollup, values=values, field_status=field_status)


def _prefer_status(current: str, incoming: str) -> str:
    if incoming.startswith("rejected_"):
        return incoming
    if current.startswith("rejected_"):
        return current
    if incoming in {"gated", "partial"} and current == FIELD_OK:
        return incoming
    return current


def _register_defaults() -> None:
    register_useful_producer(
        ProducerSpec(
            producer_id="useful_clocks",
            field_ids=frozenset(
                {
                    "hour_et",
                    "weekday",
                    "off_hours",
                    "secs_since_market_open",
                    "insider_knowledge_phase",
                }
            ),
            stage="tape_clock",
            run=None,
        )
    )
    register_useful_producer(
        ProducerSpec(
            producer_id="useful_market_counts",
            field_ids=frozenset({"trades_10m", "trades_1h", "unique_traders_24h"}),
            stage="tape_clock",
            run=None,
        )
    )
    register_useful_producer(
        ProducerSpec(
            producer_id="useful_sync_entry",
            field_ids=frozenset(
                {
                    "similar_size_count_5m",
                    "similar_size_count_24h",
                    "similar_size_count_72h",
                    "exact_size_count_5m",
                    "exact_size_count_24h",
                    "exact_size_count_72h",
                    "cross_market_same_event",
                }
            ),
            stage="sync_entry",
            run=None,
        )
    )


_register_defaults()
