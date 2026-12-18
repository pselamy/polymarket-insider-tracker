"""Funding payload currency for Transfer genesis schema."""

from __future__ import annotations

from polymarket_insider_tracker.ingestor.archive.funding_sync import (
    WRITER_SCHEMA_CURRENT,
    funding_payload_current,
    is_stub_funding_payload,
)


def test_funding_payload_current_requires_v3() -> None:
    assert funding_payload_current({"writer": "transfer_logs", "writer_schema": "transfer_logs_v3"})
    assert not funding_payload_current(
        {"writer": "transfer_logs", "writer_schema": "transfer_logs_v2"}
    )
    assert not funding_payload_current(
        {"writer": "transfer_logs", "writer_schema": "transfer_logs_v1"}
    )
    assert WRITER_SCHEMA_CURRENT == "transfer_logs_v3"
    assert is_stub_funding_payload({"writer": "transfer_logs_stub"})
    assert not funding_payload_current({"writer": "transfer_logs_stub"})
