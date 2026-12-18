"""CV-021 / T050 funding_route classifier."""

from __future__ import annotations

from polymarket_insider_tracker.ingestor.archive.funding_route import classify_funding_route


def test_classify_direct_when_tx_to_proxy() -> None:
    proxy = "0xAbcDef0123456789abcdef0123456789abcdef01"
    assert (
        classify_funding_route(
            proxy_wallet=proxy,
            first_funded_tx_hash="0x" + "ab" * 32,
            tx={"to": proxy},
        )
        == "direct"
    )


def test_classify_router_when_tx_to_other() -> None:
    assert (
        classify_funding_route(
            proxy_wallet="0xabcdef0123456789abcdef0123456789abcdef01",
            first_funded_tx_hash="0x" + "cd" * 32,
            tx={"to": "0x1111111111111111111111111111111111111111"},
        )
        == "router_or_deposit"
    )


def test_classify_none_without_tx() -> None:
    assert (
        classify_funding_route(
            proxy_wallet="0xabcdef0123456789abcdef0123456789abcdef01",
            first_funded_tx_hash="0x" + "ef" * 32,
            tx=None,
        )
        is None
    )
