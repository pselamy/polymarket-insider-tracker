"""Exact first-funder fanout / cluster Core (gated; null unless exact)."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from polymarket_insider_tracker.ingestor.archive.single_trade_core import match_once_notionals

__all__ = [
    "ClusterMarketFill",
    "LOW_FANOUT_MAX",
    "exact_funded_by_prior_winner",
    "exact_funder_cluster_values",
    "exact_market_cluster_values",
]

# Provisional under gated_wallet_funding; high fanout stays unclustered (weak link).
LOW_FANOUT_MAX = 10


@dataclass(frozen=True)
class ClusterMarketFill:
    proxy_wallet: str
    token_id: str
    notional_usdc: Decimal
    fill_fingerprint: str


def exact_funder_cluster_values(
    *,
    first_funding_exact: bool | None,
    first_funder: str | None,
    subject_wallet: str | None,
    cohort_wallets: Sequence[str],
) -> dict[str, Any]:
    """Fanout + sibling counts + low-fanout cluster id/size from exact edges only."""
    empty = {
        "wallets_same_first_funder": None,
        "funder_fanout": None,
        "funding_cluster_id": None,
        "funding_cluster_size": None,
    }
    if first_funding_exact is not True:
        return empty
    funder = _norm(first_funder)
    subject = _norm(subject_wallet)
    if funder is None or subject is None:
        return empty
    members = {_norm(wallet) for wallet in cohort_wallets}
    members.discard(None)
    members.add(subject)
    fanout = len(members)
    cluster_id = None
    cluster_size = None
    if fanout <= LOW_FANOUT_MAX:
        cluster_id = f"funder:{funder}"
        cluster_size = fanout
    return {
        "wallets_same_first_funder": fanout - 1,
        "funder_fanout": fanout,
        "funding_cluster_id": cluster_id,
        "funding_cluster_size": cluster_size,
    }


def exact_market_cluster_values(
    *,
    funding_cluster_id: str | None,
    subject_wallet: str | None,
    subject_token_id: str | None,
    subject_fingerprint: str | None,
    fills: Sequence[ClusterMarketFill],
) -> dict[str, Any]:
    """Market-local cluster stats; null unless a low-fanout funding_cluster_id exists."""
    subject = _norm(subject_wallet)
    token = _norm(subject_token_id)
    if not funding_cluster_id or subject is None or token is None:
        return _empty_market_cluster()
    return _market_cluster_from_fills(
        fills,
        subject=subject,
        token=token,
        fingerprint=_norm(subject_fingerprint),
    )


def _empty_market_cluster() -> dict[str, Any]:
    return {
        "cluster_wallets_in_this_market": None,
        "cluster_same_side_share": None,
        "counterparty_in_same_cluster": None,
    }


def _market_cluster_from_fills(
    fills: Sequence[ClusterMarketFill],
    *,
    subject: str,
    token: str,
    fingerprint: str | None,
) -> dict[str, Any]:
    wallets = {_norm(row.proxy_wallet) for row in fills}
    wallets.discard(None)
    total = _fp_once_notional(fills)
    same_side = _fp_once_notional([row for row in fills if _norm(row.token_id) == token])
    share = None if total <= 0 else float(same_side / total)
    return {
        "cluster_wallets_in_this_market": {
            "wallet_count": len(wallets),
            "notional_usdc": str(total),
        },
        "cluster_same_side_share": share,
        "counterparty_in_same_cluster": _counterparty_in_cluster(
            fills, subject=subject, fingerprint=fingerprint
        ),
    }


def _fp_once_notional(fills: Sequence[ClusterMarketFill]) -> Decimal:
    pairs = [
        (row.fill_fingerprint, row.notional_usdc)
        for row in fills
        if row.fill_fingerprint and row.notional_usdc is not None
    ]
    notionals = match_once_notionals(pairs)
    return sum(notionals, start=Decimal(0))


def _counterparty_in_cluster(
    fills: Sequence[ClusterMarketFill], *, subject: str, fingerprint: str | None
) -> bool | None:
    if not fingerprint:
        return None
    return any(
        _is_cluster_counterparty(row, subject=subject, fingerprint=fingerprint) for row in fills
    )


def _is_cluster_counterparty(row: ClusterMarketFill, *, subject: str, fingerprint: str) -> bool:
    wallet = _norm(row.proxy_wallet)
    if wallet is None or wallet == subject:
        return False
    return _norm(row.fill_fingerprint) == fingerprint


def exact_funded_by_prior_winner(
    *,
    first_funding_exact: bool | None,
    funder_hydrate_status: str | None,
    funder_wins: int | None,
    funder_expected_wins: float | None,
    funder_resolved_bets: int | None,
) -> bool | None:
    """True when exact first funder outperformed closed-position chance before trade.

    Provisional under gated_wallet_funding: uses hydrate hit closed-position tallies
    (wins vs expected_wins), not Useful ``lifetime_skill_pvalue``. Null when inexact,
    funder hydrate incomplete, or entry prices missing.
    """
    skill = _funder_skill_inputs(
        first_funding_exact=first_funding_exact,
        funder_hydrate_status=funder_hydrate_status,
        funder_wins=funder_wins,
        funder_expected_wins=funder_expected_wins,
        funder_resolved_bets=funder_resolved_bets,
    )
    if skill is None:
        return None
    wins, expected = skill
    return wins > expected


def _funder_skill_inputs(
    *,
    first_funding_exact: bool | None,
    funder_hydrate_status: str | None,
    funder_wins: int | None,
    funder_expected_wins: float | None,
    funder_resolved_bets: int | None,
) -> tuple[int, float] | None:
    if not _exact_funder_hit(first_funding_exact, funder_hydrate_status):
        return None
    if not _has_resolved_bets(funder_resolved_bets):
        return None
    if funder_wins is None or funder_expected_wins is None:
        return None
    return funder_wins, funder_expected_wins


def _exact_funder_hit(first_funding_exact: bool | None, hydrate_status: str | None) -> bool:
    return first_funding_exact is True and hydrate_status == "hit"


def _has_resolved_bets(resolved_bets: int | None) -> bool:
    return resolved_bets is not None and resolved_bets >= 1


def _norm(value: str | None) -> str | None:
    if value is None:
        return None
    text = value.strip().lower()
    return text if text else None
