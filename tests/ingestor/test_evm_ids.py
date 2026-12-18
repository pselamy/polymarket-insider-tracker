"""EVM address / tx-hash normalization for archive RPC calls."""

from __future__ import annotations

from polymarket_insider_tracker.ingestor.archive.evm_ids import (
    checksum_evm_address,
    normalize_tx_hash,
)


def test_checksum_evm_address_accepts_lower_and_rejects_junk() -> None:
    lower = "0xabcdef0123456789abcdef0123456789abcdef01"
    assert checksum_evm_address(lower) == checksum_evm_address(lower.upper())
    assert checksum_evm_address(lower) is not None
    assert checksum_evm_address("0xabc") is None
    assert checksum_evm_address("not-hex") is None


def test_normalize_tx_hash() -> None:
    body = "ab" * 32
    assert normalize_tx_hash("0x" + body.upper()) == "0x" + body
    assert normalize_tx_hash("0x" + body[:10]) is None
    assert normalize_tx_hash(bytes.fromhex(body)) == "0x" + body
