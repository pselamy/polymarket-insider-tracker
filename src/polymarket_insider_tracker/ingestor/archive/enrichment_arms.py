"""Default enrichment arm runners (markets / receipt / funding / hydrate)."""

from __future__ import annotations

from polymarket_insider_tracker.constants import RECEIPT_VALUE_OK
from polymarket_insider_tracker.ingestor.archive.core_snapshot_build import (
    build_core_producer_result,
)
from polymarket_insider_tracker.ingestor.archive.enrichment import (
    FULLY_ENRICHED_REPLACE_TRIGGERS,
    ArmContext,
    ArmRunner,
)
from polymarket_insider_tracker.ingestor.archive.fingerprint import (
    FingerprintResult,
    compute_fill_fingerprint,
)
from polymarket_insider_tracker.ingestor.archive.funding_sync import run_funding_arm
from polymarket_insider_tracker.ingestor.archive.receipt_decode import (
    apply_decoded_fill,
    decode_receipt_for_trade,
)
from polymarket_insider_tracker.ingestor.archive.trade_features import (
    materialize_fully_enriched,
    materialize_live_as_of,
    merge_core_payload,
    merge_useful_payload,
    replace_fully_enriched,
)
from polymarket_insider_tracker.ingestor.archive.useful_snapshot_build import (
    build_useful_producer_result_for_trade,
)
from polymarket_insider_tracker.ingestor.archive.wallet_hydrate import run_hydrate_arm
from polymarket_insider_tracker.storage.repos import MarketsRepository

__all__ = [
    "apply_observation_fingerprint",
    "default_arm_runners",
    "materialize_fully_enriched_after_arms",
    "run_markets_arm",
    "run_receipt_arm",
]


async def run_markets_arm(context: ArmContext) -> str:
    """Markets/Gamma arm: A1 snapshot join → ``partial``; miss → ``failed``.

    Status is stored on ``trades.gamma_enrichment_status`` (arm key remains
    ``markets`` in orchestration). Never claim ``ok`` without a live Gamma refresh.
    """
    row = await MarketsRepository(context.session).latest_at_or_before(
        context.trade.condition_id, context.trade.trade_ts
    )
    if row is None:
        return "failed"
    return "partial"


async def run_receipt_arm(context: ArmContext) -> str:
    """Decode this leg; charge RPC only on a tx cache miss (FR-017)."""
    early = _receipt_early_status(context)
    if early is not None:
        return early
    tx_hash = context.trade.transaction_hash
    assert tx_hash is not None
    assert context.fetch_receipt is not None
    if _receipt_cache_miss(context.fetch_receipt, tx_hash):
        if not context.ledger.can_spend_rpc():
            return "skipped_budget"
        context.ledger.spend_rpc(1)
    receipt = await context.fetch_receipt(tx_hash)
    if receipt is None:
        context.trade.receipt_status = "failed"
        return "failed"
    fill = decode_receipt_for_trade(
        receipt,
        proxy_wallet=context.trade.proxy_wallet,
        token_id=context.trade.token_id,
    )
    return apply_decoded_fill(context.trade, fill)


def _receipt_early_status(context: ArmContext) -> str | None:
    if not context.trade.transaction_hash:
        context.trade.receipt_status = "failed"
        return "failed"
    if context.fetch_receipt is None:
        context.trade.receipt_status = "pending"
        return "pending"
    return None


def _receipt_cache_miss(fetcher: object, tx_hash: str) -> bool:
    has = getattr(fetcher, "has", None)
    if callable(has):
        return not bool(has(tx_hash))
    return True


async def apply_observation_fingerprint(context: ArmContext, *, receipt_status: str) -> None:
    """Per-observation fingerprint; freeze immutable live_as_of after receipt ok/partial."""
    result = compute_fill_fingerprint(
        transaction_hash=context.trade.transaction_hash,
        token_id=context.trade.token_id,
        fingerprint_version=context.archive.fingerprint_version,
        log_index=context.trade.log_index,
        price=context.trade.price,
        size_shares=context.trade.size_shares,
    )
    context.trade.fill_fingerprint = result.fill_fingerprint
    context.trade.fingerprint_version = result.fingerprint_version
    if receipt_status not in RECEIPT_VALUE_OK:
        return
    await _materialize_live_as_of(context, result)


async def materialize_fully_enriched_after_arms(context: ArmContext) -> None:
    """Write fully_enriched after funding/hydrate so stored Core+Useful match completed arms.

    ``live_as_of`` stays the immutable tip freeze from receipt. ``insert_time`` inserts
    once; ``hydrate_upgrade`` / ``retry`` rewrite fully_enriched in the same Core+Useful
    pass (FR-003 / FR-003a). Call only after ARM_ORDER finishes.
    """
    if context.trade.receipt_status not in RECEIPT_VALUE_OK:
        return
    if not context.trade.fill_fingerprint:
        return
    result = _fingerprint_from_trade(context)
    payload = await _core_snapshot_payload(context, result)
    await _persist_fully_enriched(context, result, payload)


async def _persist_fully_enriched(
    context: ArmContext, result: FingerprintResult, payload: dict[str, object]
) -> None:
    writer = (
        replace_fully_enriched
        if context.work_trigger in FULLY_ENRICHED_REPLACE_TRIGGERS
        else materialize_fully_enriched
    )
    await writer(
        context.session,
        observation_id=context.trade.observation_id,
        trade_ts=context.trade.trade_ts,
        feature_version=context.archive.feature_version,
        enrichment_budget_version=context.archive.enrichment_budget_version,
        fingerprint_version=result.fingerprint_version,
        payload=payload,
    )


async def _materialize_live_as_of(context: ArmContext, result: FingerprintResult) -> None:
    """Freeze live_as_of once at receipt ok/partial; never write fully_enriched here."""
    payload = await _core_snapshot_payload(context, result)
    await materialize_live_as_of(
        context.session,
        observation_id=context.trade.observation_id,
        trade_ts=context.trade.trade_ts,
        feature_version=context.archive.feature_version,
        enrichment_budget_version=context.archive.enrichment_budget_version,
        fingerprint_version=result.fingerprint_version,
        payload=payload,
    )


def _fingerprint_from_trade(context: ArmContext) -> FingerprintResult:
    return compute_fill_fingerprint(
        transaction_hash=context.trade.transaction_hash,
        token_id=context.trade.token_id,
        fingerprint_version=context.archive.fingerprint_version,
        log_index=context.trade.log_index,
        price=context.trade.price,
        size_shares=context.trade.size_shares,
    )


async def _core_snapshot_payload(
    context: ArmContext, result: FingerprintResult
) -> dict[str, object]:
    """Build Core+Useful payload in one pass (FR-003 / FR-003a)."""
    core = await build_core_producer_result(context.session, context.trade)
    payload = merge_core_payload(
        {"strength": result.strength},
        core_values=core.values,
        core_status=core.status,
        field_status=core.field_status,
    )
    useful = await build_useful_producer_result_for_trade(context.session, context.trade)
    return merge_useful_payload(
        payload,
        useful_values=useful.values,
        useful_status=useful.status,
        field_status=useful.field_status,
    )


async def _run_receipt_and_fingerprint(context: ArmContext) -> str:
    status = await run_receipt_arm(context)
    await apply_observation_fingerprint(context, receipt_status=status)
    return status


def default_arm_runners() -> dict[str, ArmRunner]:
    return {
        "markets": run_markets_arm,
        "receipt": _run_receipt_and_fingerprint,
        "funding": run_funding_arm,
        "hydrate": run_hydrate_arm,
    }
