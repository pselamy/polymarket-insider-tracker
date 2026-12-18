"""Wave-1 tape peer Useful producers."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

from polymarket_insider_tracker.ingestor.archive.useful_tape_peers import (
    TapePeerFill,
    produce_tape_peer_useful,
)


def test_tape_peers_with_priors() -> None:
    now = datetime(2026, 12, 17, 12, 0, tzinfo=UTC)
    wallet_priors = [
        TapePeerFill(
            trade_ts=now - timedelta(hours=1),
            side="BUY",
            notional_usdc=Decimal("10"),
            price=Decimal("0.4"),
            proxy_wallet="w1",
        )
    ]
    market_priors = wallet_priors + [
        TapePeerFill(
            trade_ts=now - timedelta(minutes=1),
            side="BUY",
            notional_usdc=Decimal("90"),
            price=Decimal("0.45"),
            proxy_wallet="w2",
        )
    ]
    result = produce_tape_peer_useful(
        trade_ts=now,
        side="BUY",
        notional_usdc=Decimal("10"),
        price=Decimal("0.5"),
        proxy_wallet="w1",
        fills_in_tx=2,
        receipt_ok=True,
        prior_wallet_fills=wallet_priors,
        prior_market_fills=market_priors,
    )
    assert result.values["fills_in_tx"] == 2
    assert result.values["secs_since_first_entry"] == 3600
    assert result.values["adding_into_rise"] is True
    assert result.field_status["fills_in_tx"] == "ok"


def test_fills_in_tx_requires_receipt() -> None:
    now = datetime(2026, 12, 17, 12, 0, tzinfo=UTC)
    result = produce_tape_peer_useful(
        trade_ts=now,
        side="BUY",
        notional_usdc=Decimal("10"),
        price=Decimal("0.5"),
        proxy_wallet="w1",
        fills_in_tx=3,
        receipt_ok=False,
        prior_wallet_fills=(),
        prior_market_fills=(),
    )
    assert result.values["fills_in_tx"] is None
    assert result.field_status["fills_in_tx"] == "receipt_incomplete"


def test_native_cite_fields_documented_in_matrix() -> None:
    """Native-grain peers are matrix-owned without mandatory Useful mirror."""
    from polymarket_insider_tracker.ingestor.archive.useful_matrix import (
        parse_matrix_rows,
        repository_root,
    )

    rows = {
        r.field_id: r
        for r in parse_matrix_rows(
            repository_root()
            / "specs/011-featured-useful-features/contracts/useful-coverage-matrix.md"
        )
    }
    assert rows["`observed_at`"].producer == "native"
    assert rows["`neg_risk`"].producer == "native"
    assert rows["`event_outcome_count`"].producer == "native"
