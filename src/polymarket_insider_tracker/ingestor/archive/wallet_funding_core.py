"""Wallet/funding Core producers (gated until honesty close)."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from typing import Any

from polymarket_insider_tracker.ingestor.archive.core_bias import (
    EXPLAINED_EXACT_FUNDING_REQUIRED,
    EXPLAINED_FUNDING_CLOCK_MISSING,
    EXPLAINED_FUNDING_HIT_NO_EVIDENCE,
    EXPLAINED_FUNDING_LOOKUP_FAILED,
    EXPLAINED_FUNDING_LOOKUP_MISS,
    EXPLAINED_FUNDING_LOOKUP_PARTIAL,
    EXPLAINED_FUNDING_LOOKUP_PENDING,
    EXPLAINED_FUNDING_LOOKUP_SKIPPED_BUDGET,
    EXPLAINED_FUNDING_PROTOCOL_ONLY,
    EXPLAINED_FUNDING_ROUTE_NOT_PRODUCED,
    EXPLAINED_IDENTITY_NOT_PRODUCED,
    EXPLAINED_INEXACT_FUNDING_CLOCK,
    EXPLAINED_WALLET_HYDRATE_FAILED,
    EXPLAINED_WALLET_HYDRATE_MISS,
    EXPLAINED_WALLET_HYDRATE_PARTIAL,
    EXPLAINED_WALLET_HYDRATE_PENDING,
    EXPLAINED_WALLET_HYDRATE_SKIPPED_BUDGET,
    FIELD_OK,
    core_status_from_fields,
)
from polymarket_insider_tracker.ingestor.archive.core_producers import ProducerResult
from polymarket_insider_tracker.ingestor.archive.funding_cluster_core import (
    ClusterMarketFill,
    exact_funded_by_prior_winner,
    exact_funder_cluster_values,
    exact_market_cluster_values,
)
from polymarket_insider_tracker.ingestor.archive.funding_sync import is_stub_funding_payload
from polymarket_insider_tracker.ingestor.archive.wallet_hydrate import is_stub_hydrate_payload

__all__ = [
    "WalletFundingCoreInputs",
    "produce_wallet_funding_core",
]

_STATUS_ECHO = (
    "wallet_hydrate_status",
    "funding_lookup_status",
    "archive_start_at",
    "wallet_history_complete",
)
_IDENTITY_FIELDS = ("owner_address", "wallet_type", "wallet_created_at")
_LIFETIME_FIELDS = (
    "lifetime_is_first_trade",
    "lifetime_trades",
    "lifetime_markets",
    "lifetime_first_trade_ts",
    "wallet_age_at_trade",
    "lifetime_resolved_bets",
    "lifetime_wins",
    "lifetime_expected_wins",
)
_FUNDING_DETAIL_FIELDS = (
    "funding_source",
    "first_funding_exact",
    "first_funder",
    "first_funded_tx_hash",
    "first_funding_usdc",
    "last_funder",
    "last_deposit_usdc",
    "funding_to_notional_ratio",
)
_CAPITAL_KIND_FIELDS = (
    "funding_capital_kind",
    "has_external_inbound",
    "has_protocol_inbound",
    "external_inbound_count",
    "protocol_inbound_count",
    "first_protocol_funder",
    "last_protocol_funder",
)
_GENESIS_META_FIELDS = (
    "funding_exactness_reason",
    "creation_in_window",
)
_EXTERNAL_FUNDER_FIELDS = frozenset(
    {
        "first_funder",
        "first_funded_tx_hash",
        "first_funding_usdc",
        "last_funder",
        "last_deposit_usdc",
        "funding_to_notional_ratio",
    }
)
_CLUSTER_FIELDS = (
    "wallets_same_first_funder",
    "funder_fanout",
    "funding_cluster_id",
    "funding_cluster_size",
    "cluster_wallets_in_this_market",
    "cluster_same_side_share",
    "counterparty_in_same_cluster",
    "funded_by_prior_winner",
)


@dataclass(frozen=True)
class WalletFundingCoreInputs:
    wallet_hydrate_status: str | None
    funding_lookup_status: str | None
    archive_start_at: datetime | None
    trade_ts: datetime | None = None
    trade_notional_usdc: Decimal | None = None
    hydrate_payload: object | None = None
    funding_payload: object | None = None
    funding_source: str | None = None
    first_funding_exact: bool | None = None
    owner_address: str | None = None
    wallet_type: str | None = None
    wallet_created_at: datetime | None = None
    lifetime_is_first_trade: bool | None = None
    subject_wallet: str | None = None
    subject_token_id: str | None = None
    subject_fingerprint: str | None = None
    exact_funder_cohort: Sequence[str] = field(default_factory=tuple)
    cluster_market_fills: Sequence[ClusterMarketFill] = field(default_factory=tuple)
    funder_hydrate_status: str | None = None
    funder_hydrate_payload: object | None = None


def produce_wallet_funding_core(inputs: WalletFundingCoreInputs) -> ProducerResult:
    """Materialize gated wallet/funding Core fields from arm dimensions."""
    values = _core_values(inputs)
    funding = _funding_map(inputs)
    field_status = _field_status(inputs, values, funding)
    if _stub_success(inputs):
        return ProducerResult(status="draft", values=values, field_status=field_status)
    status = core_status_from_fields(field_status)
    return ProducerResult(status=status, values=values, field_status=field_status)


def _core_values(inputs: WalletFundingCoreInputs) -> dict[str, Any]:
    hydrate = _hydrate_map(inputs)
    funding = _funding_map(inputs)
    first_trade_ts = _lifetime_first_trade_ts(inputs, hydrate)
    first_funded_at = _funding_str(funding, "first_funded_at")
    last_deposit_at = _funding_str(funding, "last_deposit_at")
    last_deposit_usdc = _funding_str(funding, "last_deposit_usdc")
    first_funder = _funding_str(funding, "first_funder")
    cluster = exact_funder_cluster_values(
        first_funding_exact=inputs.first_funding_exact,
        first_funder=first_funder,
        subject_wallet=inputs.subject_wallet,
        cohort_wallets=inputs.exact_funder_cohort,
    )
    market = exact_market_cluster_values(
        funding_cluster_id=cluster["funding_cluster_id"],
        subject_wallet=inputs.subject_wallet,
        subject_token_id=inputs.subject_token_id,
        subject_fingerprint=inputs.subject_fingerprint,
        fills=inputs.cluster_market_fills,
    )
    funder_skill = _funder_skill_map(inputs)
    prior_winner = exact_funded_by_prior_winner(
        first_funding_exact=inputs.first_funding_exact,
        funder_hydrate_status=inputs.funder_hydrate_status,
        funder_wins=_skill_int(funder_skill, "wins"),
        funder_expected_wins=_skill_float(funder_skill, "expected_wins"),
        funder_resolved_bets=_skill_int(funder_skill, "resolved_bets"),
    )
    return {
        "wallet_hydrate_status": inputs.wallet_hydrate_status,
        "funding_lookup_status": inputs.funding_lookup_status,
        "archive_start_at": _iso(inputs.archive_start_at),
        "wallet_history_complete": _history_complete(inputs.wallet_hydrate_status),
        "funding_source": inputs.funding_source,
        "first_funding_exact": inputs.first_funding_exact,
        "owner_address": inputs.owner_address,
        "wallet_type": inputs.wallet_type,
        "wallet_created_at": _iso(inputs.wallet_created_at),
        "lifetime_is_first_trade": inputs.lifetime_is_first_trade,
        "lifetime_trades": _hit_int(inputs, hydrate, "trade_count"),
        "lifetime_markets": _hit_int(inputs, hydrate, "market_count"),
        "lifetime_first_trade_ts": first_trade_ts,
        "wallet_age_at_trade": _wallet_age_secs(inputs.trade_ts, first_trade_ts),
        "lifetime_resolved_bets": _hit_int(inputs, hydrate, "resolved_bets"),
        "lifetime_wins": _hit_int(inputs, hydrate, "wins"),
        "lifetime_expected_wins": _hit_float(inputs, hydrate, "expected_wins"),
        "first_funder": first_funder,
        "first_funded_at": first_funded_at,
        "first_funded_tx_hash": _funding_str(funding, "first_funded_tx_hash"),
        "first_funding_usdc": _funding_str(funding, "first_funding_usdc"),
        "last_funder": _funding_str(funding, "last_funder"),
        "last_deposit_at": last_deposit_at,
        "last_deposit_usdc": last_deposit_usdc,
        "funding_route": _funding_str(funding, "funding_route"),
        "funding_capital_kind": _funding_str(funding, "funding_capital_kind"),
        "has_external_inbound": _funding_bool(funding, "has_external_inbound"),
        "has_protocol_inbound": _funding_bool(funding, "has_protocol_inbound"),
        "external_inbound_count": _funding_int(funding, "external_inbound_count"),
        "protocol_inbound_count": _funding_int(funding, "protocol_inbound_count"),
        "first_protocol_funder": _funding_str(funding, "first_protocol_funder"),
        "last_protocol_funder": _funding_str(funding, "last_protocol_funder"),
        "funding_exactness_reason": _funding_exactness_reason(funding),
        "creation_in_window": _funding_bool(funding, "creation_in_window"),
        "secs_funding_to_first_bet": _secs_funding_to_first_bet(
            inputs, first_funded_at, first_trade_ts
        ),
        "last_deposit_to_trade_secs": _secs_to_trade(inputs.trade_ts, last_deposit_at),
        "funding_to_notional_ratio": _funding_ratio(inputs.trade_notional_usdc, last_deposit_usdc),
        "wallets_same_first_funder": cluster["wallets_same_first_funder"],
        "funder_fanout": cluster["funder_fanout"],
        "funding_cluster_id": cluster["funding_cluster_id"],
        "funding_cluster_size": cluster["funding_cluster_size"],
        "cluster_wallets_in_this_market": market["cluster_wallets_in_this_market"],
        "cluster_same_side_share": market["cluster_same_side_share"],
        "counterparty_in_same_cluster": market["counterparty_in_same_cluster"],
        "funded_by_prior_winner": prior_winner,
    }


def _field_status(
    inputs: WalletFundingCoreInputs,
    values: Mapping[str, Any],
    funding: dict[str, Any] | None,
) -> dict[str, str]:
    status = dict.fromkeys(_STATUS_ECHO, FIELD_OK)
    _stamp_identity(status, values)
    status["funding_route"] = _route_status(values["funding_route"])
    _stamp_lifetime(status, inputs, values)
    _stamp_funding_details(status, inputs, values)
    _stamp_capital_kind(status, inputs, values)
    _stamp_genesis_meta(status, inputs, values)
    status["first_funded_at"] = _clock_status(
        inputs, values["first_funded_at"], funding, "first_funded_block", "first_funded_tx_hash"
    )
    status["last_deposit_at"] = _clock_status(
        inputs, values["last_deposit_at"], funding, "last_funded_block", "first_funded_tx_hash"
    )
    status["secs_funding_to_first_bet"] = _secs_funding_status(
        inputs,
        values["secs_funding_to_first_bet"],
        clock_reason=status["first_funded_at"],
        hydrate_reason=status["lifetime_first_trade_ts"],
        funded_at=values["first_funded_at"],
        first_trade_ts=values["lifetime_first_trade_ts"],
    )
    status["last_deposit_to_trade_secs"] = _derived_secs_status(
        values["last_deposit_to_trade_secs"],
        clock_reason=status["last_deposit_at"],
        hydrate_reason=FIELD_OK,
    )
    _stamp_cluster(status, inputs, values)
    return status


def _stamp_identity(status: dict[str, str], values: Mapping[str, Any]) -> None:
    for key in _IDENTITY_FIELDS:
        status[key] = FIELD_OK if values[key] is not None else EXPLAINED_IDENTITY_NOT_PRODUCED


def _route_status(route: object) -> str:
    return FIELD_OK if route is not None else EXPLAINED_FUNDING_ROUTE_NOT_PRODUCED


def _stamp_lifetime(
    status: dict[str, str], inputs: WalletFundingCoreInputs, values: Mapping[str, Any]
) -> None:
    for key in _LIFETIME_FIELDS:
        if values[key] is not None:
            status[key] = FIELD_OK
        elif inputs.wallet_hydrate_status == "hit":
            # Hit with a null lifetime field is not analysis-safe as ok (S-027).
            status[key] = EXPLAINED_WALLET_HYDRATE_PARTIAL
        else:
            status[key] = _hydrate_incomplete_reason(inputs.wallet_hydrate_status)


def _stamp_funding_details(
    status: dict[str, str], inputs: WalletFundingCoreInputs, values: Mapping[str, Any]
) -> None:
    for key in _FUNDING_DETAIL_FIELDS:
        status[key] = _funding_detail_status(key, inputs, values, status)


def _funding_detail_status(
    key: str,
    inputs: WalletFundingCoreInputs,
    values: Mapping[str, Any],
    status: Mapping[str, str],
) -> str:
    if values[key] is not None:
        return FIELD_OK
    protocol_reason = _protocol_only_external_reason(key, values)
    if protocol_reason is not None:
        return protocol_reason
    if inputs.funding_lookup_status != "hit":
        return _funding_incomplete_reason(inputs.funding_lookup_status)
    return _hit_null_funding_detail(key, values, status)


def _protocol_only_external_reason(key: str, values: Mapping[str, Any]) -> str | None:
    if key not in _EXTERNAL_FUNDER_FIELDS:
        return None
    if values.get("funding_capital_kind") != "protocol_only":
        return None
    return EXPLAINED_FUNDING_PROTOCOL_ONLY


def _hit_null_funding_detail(
    key: str, values: Mapping[str, Any], status: Mapping[str, str]
) -> str:
    if key == "funding_to_notional_ratio":
        # Null ratio with a deposit present is incomputable/sparse, not missing evidence.
        if values["last_deposit_usdc"] is not None:
            return FIELD_OK
        return status.get("last_deposit_usdc", EXPLAINED_FUNDING_HIT_NO_EVIDENCE)
    # Hit with null funder/tx/deposit/exact is not analysis-safe as ok (soak6 S-018).
    return EXPLAINED_FUNDING_HIT_NO_EVIDENCE


def _stamp_capital_kind(
    status: dict[str, str], inputs: WalletFundingCoreInputs, values: Mapping[str, Any]
) -> None:
    for key in _CAPITAL_KIND_FIELDS:
        status[key] = _capital_kind_status(key, inputs, values)


def _stamp_genesis_meta(
    status: dict[str, str], inputs: WalletFundingCoreInputs, values: Mapping[str, Any]
) -> None:
    for key in _GENESIS_META_FIELDS:
        status[key] = _genesis_meta_status(key, inputs, values)


def _capital_kind_status(
    key: str, inputs: WalletFundingCoreInputs, values: Mapping[str, Any]
) -> str:
    if values[key] is not None:
        return FIELD_OK
    if inputs.funding_lookup_status in {"hit", "miss", "partial"}:
        # Completed Transfer scan: protocol funder nulls are sparse when kind is external/empty.
        if key in {"first_protocol_funder", "last_protocol_funder"}:
            return FIELD_OK
        # Pre-v3 payloads lack capital-kind keys until Transfer rescan.
        return _funding_incomplete_reason(inputs.funding_lookup_status)
    return _funding_incomplete_reason(inputs.funding_lookup_status)


def _genesis_meta_status(
    key: str, inputs: WalletFundingCoreInputs, values: Mapping[str, Any]
) -> str:
    if values[key] is not None:
        return FIELD_OK
    if inputs.funding_lookup_status in {"hit", "miss", "partial"}:
        # Pre-v3 / incomplete payloads may omit genesis meta until Transfer rescan.
        return _funding_incomplete_reason(inputs.funding_lookup_status)
    return _funding_incomplete_reason(inputs.funding_lookup_status)


def _clock_status(
    inputs: WalletFundingCoreInputs,
    clock: object,
    funding: dict[str, Any] | None,
    block_key: str,
    tx_key: str,
) -> str:
    if clock is not None:
        return FIELD_OK
    if _funding_str(funding, "funding_capital_kind") == "protocol_only":
        return EXPLAINED_FUNDING_PROTOCOL_ONLY
    if inputs.funding_lookup_status != "hit":
        return _funding_incomplete_reason(inputs.funding_lookup_status)
    if _has_block_or_tx(funding, block_key, tx_key):
        return EXPLAINED_FUNDING_CLOCK_MISSING
    return EXPLAINED_FUNDING_HIT_NO_EVIDENCE


def _has_block_or_tx(funding: dict[str, Any] | None, block_key: str, tx_key: str) -> bool:
    if funding is None:
        return False
    block = funding.get(block_key)
    if isinstance(block, int) and not isinstance(block, bool):
        return True
    tx_hash = funding.get(tx_key)
    return isinstance(tx_hash, str) and bool(tx_hash)


def _derived_secs_status(value: object, *, clock_reason: str, hydrate_reason: str) -> str:
    if value is not None:
        return FIELD_OK
    if clock_reason != FIELD_OK:
        return clock_reason
    if hydrate_reason != FIELD_OK:
        return hydrate_reason
    return FIELD_OK


def _stamp_cluster(
    status: dict[str, str], inputs: WalletFundingCoreInputs, values: Mapping[str, Any]
) -> None:
    for key in _CLUSTER_FIELDS:
        if key == "funded_by_prior_winner":
            status[key] = _prior_winner_status(inputs, values[key])
        else:
            status[key] = _cluster_gate_status(inputs, values[key])


def _cluster_gate_status(inputs: WalletFundingCoreInputs, value: object) -> str:
    if value is not None:
        return FIELD_OK
    if inputs.funding_lookup_status != "hit":
        return _funding_incomplete_reason(inputs.funding_lookup_status)
    if inputs.first_funding_exact is not True:
        return EXPLAINED_EXACT_FUNDING_REQUIRED
    return FIELD_OK


def _prior_winner_status(inputs: WalletFundingCoreInputs, value: object) -> str:
    if value is not None:
        return FIELD_OK
    if inputs.funding_lookup_status != "hit":
        return _funding_incomplete_reason(inputs.funding_lookup_status)
    if inputs.first_funding_exact is not True:
        return EXPLAINED_EXACT_FUNDING_REQUIRED
    if inputs.funder_hydrate_status != "hit":
        return _hydrate_incomplete_reason(inputs.funder_hydrate_status)
    return FIELD_OK


def _hydrate_incomplete_reason(status: str | None) -> str:
    if status == "partial":
        return EXPLAINED_WALLET_HYDRATE_PARTIAL
    if status == "miss":
        return EXPLAINED_WALLET_HYDRATE_MISS
    if status == "failed":
        return EXPLAINED_WALLET_HYDRATE_FAILED
    if status == "skipped_budget":
        return EXPLAINED_WALLET_HYDRATE_SKIPPED_BUDGET
    if status in {"pending", "not_attempted", None, ""}:
        return EXPLAINED_WALLET_HYDRATE_PENDING
    return EXPLAINED_WALLET_HYDRATE_PENDING


def _funding_incomplete_reason(status: str | None) -> str:
    if status == "partial":
        return EXPLAINED_FUNDING_LOOKUP_PARTIAL
    if status == "miss":
        return EXPLAINED_FUNDING_LOOKUP_MISS
    if status == "failed":
        return EXPLAINED_FUNDING_LOOKUP_FAILED
    if status == "skipped_budget":
        return EXPLAINED_FUNDING_LOOKUP_SKIPPED_BUDGET
    if status in {"pending", "not_attempted", None, ""}:
        return EXPLAINED_FUNDING_LOOKUP_PENDING
    return EXPLAINED_FUNDING_LOOKUP_PENDING


def _history_complete(hydrate_status: str | None) -> bool | None:
    if hydrate_status == "hit":
        return True
    if hydrate_status in {"miss", "failed", "skipped_budget", "pending", None, ""}:
        return False if hydrate_status else None
    return False


def _hit_int(
    inputs: WalletFundingCoreInputs, hydrate: dict[str, Any] | None, key: str
) -> int | None:
    if inputs.wallet_hydrate_status != "hit" or hydrate is None:
        return None
    count = hydrate.get(key)
    return int(count) if isinstance(count, int) and not isinstance(count, bool) else None


def _hit_float(
    inputs: WalletFundingCoreInputs, hydrate: dict[str, Any] | None, key: str
) -> float | None:
    if inputs.wallet_hydrate_status != "hit" or hydrate is None:
        return None
    value = hydrate.get(key)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value)


def _lifetime_first_trade_ts(
    inputs: WalletFundingCoreInputs, hydrate: dict[str, Any] | None
) -> str | None:
    if inputs.wallet_hydrate_status != "hit" or hydrate is None:
        return None
    raw = hydrate.get("first_trade_ts")
    if isinstance(raw, bool) or not isinstance(raw, int):
        return None
    return datetime.fromtimestamp(raw, tz=UTC).isoformat()


def _wallet_age_secs(trade_ts: datetime | None, first_trade_ts: str | None) -> float | None:
    if trade_ts is None or first_trade_ts is None:
        return None
    first = datetime.fromisoformat(first_trade_ts)
    return (trade_ts - first).total_seconds()


def _secs_between(start_iso: str | None, end_iso: str | None) -> float | None:
    if start_iso is None or end_iso is None:
        return None
    return (datetime.fromisoformat(end_iso) - datetime.fromisoformat(start_iso)).total_seconds()


def _secs_funding_to_first_bet(
    inputs: WalletFundingCoreInputs,
    first_funded_at: str | None,
    first_trade_ts: str | None,
) -> float | None:
    """Withhold negative deltas unless first funding is exact (soak9 inexact hazard)."""
    secs = _secs_between(first_funded_at, first_trade_ts)
    if secs is None:
        return None
    if secs < 0 and inputs.first_funding_exact is not True:
        return None
    return secs


def _secs_funding_status(
    inputs: WalletFundingCoreInputs,
    value: float | None,
    *,
    clock_reason: str,
    hydrate_reason: str,
    funded_at: str | None,
    first_trade_ts: str | None,
) -> str:
    raw = _secs_between(funded_at, first_trade_ts)
    if raw is not None and raw < 0 and inputs.first_funding_exact is not True:
        return EXPLAINED_INEXACT_FUNDING_CLOCK
    return _derived_secs_status(value, clock_reason=clock_reason, hydrate_reason=hydrate_reason)


def _secs_to_trade(trade_ts: datetime | None, start_iso: str | None) -> float | None:
    if trade_ts is None or start_iso is None:
        return None
    delta = (trade_ts - datetime.fromisoformat(start_iso)).total_seconds()
    return delta if delta >= 0 else None


def _funding_ratio(notional: Decimal | None, last_deposit_usdc: str | None) -> float | None:
    if notional is None or last_deposit_usdc is None:
        return None
    try:
        deposit = Decimal(last_deposit_usdc)
    except InvalidOperation:
        return None
    if deposit <= 0:
        return None
    return float(notional / deposit)


def _funding_str(funding: dict[str, Any] | None, key: str) -> str | None:
    if funding is None:
        return None
    value = funding.get(key)
    return value if isinstance(value, str) and value else None


def _funding_exactness_reason(funding: dict[str, Any] | None) -> str | None:
    """Core name for payload ``exactness_reason`` (Transfer genesis / lookback honesty)."""
    return _funding_str(funding, "exactness_reason")


def _funding_bool(funding: dict[str, Any] | None, key: str) -> bool | None:
    if funding is None:
        return None
    value = funding.get(key)
    return value if isinstance(value, bool) else None


def _funding_int(funding: dict[str, Any] | None, key: str) -> int | None:
    if funding is None:
        return None
    value = funding.get(key)
    return int(value) if isinstance(value, int) and not isinstance(value, bool) else None


def _hydrate_map(inputs: WalletFundingCoreInputs) -> dict[str, Any] | None:
    if is_stub_hydrate_payload(inputs.hydrate_payload):
        return None
    return inputs.hydrate_payload if isinstance(inputs.hydrate_payload, dict) else None


def _funding_map(inputs: WalletFundingCoreInputs) -> dict[str, Any] | None:
    if is_stub_funding_payload(inputs.funding_payload):
        return None
    return inputs.funding_payload if isinstance(inputs.funding_payload, dict) else None


def _funder_skill_map(inputs: WalletFundingCoreInputs) -> dict[str, Any] | None:
    if is_stub_hydrate_payload(inputs.funder_hydrate_payload):
        return None
    if not isinstance(inputs.funder_hydrate_payload, dict):
        return None
    return inputs.funder_hydrate_payload


def _skill_int(payload: dict[str, Any] | None, key: str) -> int | None:
    if payload is None:
        return None
    value = payload.get(key)
    return int(value) if isinstance(value, int) and not isinstance(value, bool) else None


def _skill_float(payload: dict[str, Any] | None, key: str) -> float | None:
    if payload is None:
        return None
    value = payload.get(key)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value)


def _stub_success(inputs: WalletFundingCoreInputs) -> bool:
    hydrate_bad = inputs.wallet_hydrate_status in {
        "hit",
        "partial",
        "miss",
        "ok",
    } and is_stub_hydrate_payload(inputs.hydrate_payload)
    funding_bad = inputs.funding_lookup_status in {
        "hit",
        "partial",
        "miss",
        "ok",
    } and is_stub_funding_payload(inputs.funding_payload)
    return hydrate_bad or funding_bad


def _iso(value: datetime | None) -> str | None:
    return value.isoformat() if value is not None else None
