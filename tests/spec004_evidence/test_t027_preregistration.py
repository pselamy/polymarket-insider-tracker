"""Offline regression evidence for the T027 Part B preregistration."""

import argparse
import asyncio
import json
from pathlib import Path

import httpx
import pytest
from hypothesis import given
from hypothesis import strategies as st
from scripts.spec004_evidence import t027_budget, t027_capture, t027_cli, t027_guard, t027_walk


@given(st.integers(min_value=0, max_value=1_000_000))
def test_read1_cap_preserves_the_unclamped_ground_truth_budget(k: int) -> None:
    # Arrange
    expected = max(2, (k + 999) // 1000 + 1)

    # Act
    actual = t027_cli.page_cap(k)

    # Assert
    assert actual == expected


def fail_transport(request: httpx.Request) -> httpx.Response:
    raise AssertionError(f"unexpected request: {request.method}")


def fail_http_transport(**_kwargs: object) -> httpx.MockTransport:
    return httpx.MockTransport(fail_transport)


def fail_client() -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.MockTransport(fail_transport))


@pytest.mark.parametrize("reference,budget", [(None, None), ("", 23000), ("  ", 23000), ("ref", 1)])
def test_capture_requires_authorization_before_transport(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, reference: str | None, budget: int | None
) -> None:
    # Arrange
    monkeypatch.setattr(httpx, "AsyncHTTPTransport", fail_http_transport)

    # Act / Assert
    with pytest.raises(SystemExit, match="authorization"):
        asyncio.run(
            t027_capture.capture(tmp_path / "capture", 1, "redis://localhost", reference, budget)
        )


@pytest.mark.parametrize("reference,budget", [(None, None), ("", 23000), ("ref", 22999)])
def test_history_requires_authorization_before_transport(
    reference: str | None, budget: int | None
) -> None:
    # Arrange
    args = argparse.Namespace(authorization_reference=reference, request_budget=budget)

    # Act / Assert
    with pytest.raises(SystemExit, match="authorization"):
        t027_cli.walk_command(args, fail_client)


def test_history_refuses_oversized_plan_before_transport(tmp_path: Path) -> None:
    # Arrange
    sample = tmp_path / "sample.json"
    sample.write_text(json.dumps({"walk_end": 1}))
    plan = tmp_path / "plan.json"
    plan.write_text(json.dumps({"caps": {"wallet": 801}}))
    args = argparse.Namespace(
        authorization_reference="ref",
        request_budget=23000,
        sample=sample,
        prior=[],
        read=1,
        plan=plan,
        out=tmp_path / "walks",
    )

    # Act / Assert
    with pytest.raises(ValueError, match="800"):
        t027_cli.walk_command(args, fail_client)


@pytest.mark.parametrize("caps,expected", [({"a": 799, "b": 1}, None), ({"a": 801}, ValueError)])
def test_read1_plan_allocation(caps: dict[str, int], expected: type[Exception] | None) -> None:
    # Arrange
    result = None

    # Act
    try:
        t027_guard.require_read1_budget(caps)
    except ValueError as exc:
        result = type(exc)

    # Assert
    assert result is expected


@pytest.mark.parametrize(
    "method,url",
    [
        ("POST", "https://data-api.polymarket.com/v2/trades?limit=1000"),
        ("GET", "http://data-api.polymarket.com/v2/trades?limit=1000"),
        ("GET", "https://example.com/v2/trades?limit=1000"),
        ("GET", "https://data-api.polymarket.com/v2/other?limit=1000"),
        ("GET", "https://data-api.polymarket.com/v2/trades?offset=1"),
    ],
)
@pytest.mark.asyncio
async def test_allow_list_refuses_before_transport(method: str, url: str) -> None:
    # Arrange
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(fail_transport),
        event_hooks={"request": [t027_guard.allow_request]},
    ) as client:
        # Act / Assert
        with pytest.raises(ValueError):
            await client.request(method, url)


@pytest.mark.parametrize(
    "params",
    [
        {"taker_only": "false", "start": "1", "end": "2", "limit": "1000"},
        {"user": "wallet", "taker_only": "false", "start": "1", "end": "2", "cursor": "next"},
    ],
)
@pytest.mark.asyncio
async def test_allow_list_permits_preregistered_names(params: dict[str, str]) -> None:
    # Arrange
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _request: httpx.Response(200)),
        event_hooks={"request": [t027_guard.allow_request]},
    ) as client:
        # Act
        response = await client.get("https://data-api.polymarket.com/v2/trades", params=params)

    # Assert
    assert response.status_code == 200


def test_generated_read1_plan_refuses_more_than_800_pages(tmp_path: Path) -> None:
    # Arrange
    (tmp_path / "status.jsonl").write_text(
        '{"boundary_time": 1600000000}\n{"boundary_time": 1600090000}\n'
    )
    (tmp_path / "trades.jsonl").write_text("")
    document: dict[str, object] = {"sample": [f"wallet-{number}" for number in range(401)]}

    # Act / Assert
    with pytest.raises(ValueError, match="800"):
        t027_cli.read1_plan(tmp_path, document)


def forbidden_params(_address: str, _end: int) -> dict[str, str]:
    return {"offset": "1"}


def test_history_attaches_allow_list_before_transport(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Arrange
    sample = tmp_path / "sample.json"
    sample.write_text(json.dumps({"walk_end": 2}))
    plan = tmp_path / "plan.json"
    plan.write_text(json.dumps({"caps": {"wallet": 2}}))
    args = argparse.Namespace(
        authorization_reference="ref",
        request_budget=23000,
        sample=sample,
        prior=[],
        read=1,
        plan=plan,
        out=tmp_path / "walks",
        raw_dir=None,
    )
    ledger = t027_budget.RequestBudget(tmp_path, "capture", create=True)
    asyncio.run(ledger(httpx.Request("GET", "https://example.test")))
    (tmp_path / "requests.jsonl").write_text(
        json.dumps(
            {
                "phase": "capture",
                "outcome": "ReadTimeout",
                "body_sha256": None,
                "body_length": None,
                "content_encoding": None,
                "content_type": None,
                "started_utc": "test",
                "started_monotonic": 0,
                "ended_utc": "test",
                "ended_monotonic": 0,
                "method": "GET",
                "url": "https://example.test",
                "query": [],
                "attempt": 1,
                "error": "ReadTimeout",
            }
        )
        + "\n"
    )
    monkeypatch.setattr(t027_walk, "first_params", forbidden_params)

    # Act / Assert
    with pytest.raises(ValueError, match="parameter"):
        t027_cli.walk_command(args, fail_client)
