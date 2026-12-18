"""Funding eth_getLogs endpoint selection (Alchemy CU offload)."""

from __future__ import annotations

from polymarket_insider_tracker.ingestor.archive.funding_logs_endpoint import (
    is_alchemy_rpc_url,
    select_funding_logs_rpc_url,
)

_ALCHEMY = "https://polygon-mainnet.g.alchemy.com/v2/test"
_PUBLICNODE = "https://polygon-bor.publicnode.com"


def test_alchemy_url_detection() -> None:
    assert is_alchemy_rpc_url(_ALCHEMY) is True
    assert is_alchemy_rpc_url(_PUBLICNODE) is False


def test_select_prefers_non_alchemy_fallback() -> None:
    assert select_funding_logs_rpc_url(_ALCHEMY, _PUBLICNODE) == _PUBLICNODE


def test_select_keeps_primary_when_fallback_missing_or_same() -> None:
    assert select_funding_logs_rpc_url(_ALCHEMY, None) == _ALCHEMY
    assert select_funding_logs_rpc_url(_PUBLICNODE, _PUBLICNODE) == _PUBLICNODE


def test_select_keeps_non_alchemy_primary() -> None:
    other = "https://polygon.example-rpc.test"
    assert select_funding_logs_rpc_url(_PUBLICNODE, other) == _PUBLICNODE
