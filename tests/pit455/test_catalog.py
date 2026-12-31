"""The catalog has a separate approval and shares the study's request budget."""

import httpx
import pytest
from hypothesis import given
from hypothesis import strategies as st
from scripts.pit455 import protocol
from scripts.pit455.budget import CaptureStopped, Mode
from scripts.pit455.catalog import CatalogPage, collect_catalog
from scripts.pit455.cli import Study
from scripts.pit455.fetch import Scope, collect
from scripts.pit455.protocol import choose_controls, parse_market, parse_seal
from tests.pit455.conftest import CONDITION, market
from tests.pit455.test_replay import no_wait, page


@pytest.fixture
def approved_job(job: Study, monkeypatch: pytest.MonkeyPatch) -> Study:
    monkeypatch.setattr(protocol, "CATALOG_APPROVAL", "invented approval")
    monkeypatch.setattr(protocol, "CATALOG_TAG_ID", 123)
    return job


def gamma_event(index: int, *, version: str = "v1") -> dict[str, object]:
    identifiers: dict[str, object] = (
        {"clobTokenIds": '["456","123"]'} if version == "v1" else {"positionIds": ["456", "123"]}
    )
    return {
        "slug": f"synthetic-{index}",
        "closed": True,
        "markets": [
            {
                "conditionId": f"0x{index:064x}" if index else CONDITION,
                "question": f"Invented control {index}" if index else protocol.TARGET_QUESTION,
                "version": version,
                "endDate": "2026-12-31T23:59:59+00:00",
                "outcomes": '["No","Yes"]',
                "outcomePrices": '["0","1"]',
                "volume": 9000,
                "resolutionStatus": "resolved",
                **identifiers,
            }
        ],
    }


async def test_pending_catalog_approval_prevents_sending(job: Study) -> None:
    # Arrange
    def unreachable(_: httpx.Request) -> httpx.Response:
        pytest.fail("the pending catalog sent a request")

    # Act / Assert
    with pytest.raises(ValueError, match="approval reference and registered topic tag are pending"):
        await collect_catalog(job.folder, transport=httpx.MockTransport(unreachable))


@pytest.mark.parametrize("version", ["v1", "v2"])
def test_projection_keeps_only_registered_fields_and_correct_outcome_mapping(version: str) -> None:
    # Arrange
    response = {"events": [gamma_event(1, version=version)], "next_cursor": "next"}

    # Act
    captured = CatalogPage.from_response(response, 123)

    # Assert
    assert captured == CatalogPage(
        [
            {
                **market(f"0x{1:064x}", "Invented control 1", "synthetic-1"),
                "protocol_version": version,
            }
        ],
        "next",
    )


@given(order=st.permutations(tuple(range(1, 7))))
def test_market_draw_does_not_depend_on_list_order(order: list[int]) -> None:
    # Arrange
    target = parse_market(market(CONDITION, protocol.TARGET_QUESTION, "target"))
    candidates = [parse_market(market(f"0x{i:064x}", "Synthetic", str(i))) for i in order]
    expected = tuple(f"0x{i:064x}" for i in (6, 1, 5, 2, 3))

    # Act
    result = choose_controls(target, candidates)

    # Assert
    assert tuple(row.condition for row in result) == expected


async def test_catalog_paging_only_uses_documented_anonymous_gets(approved_job: Study) -> None:
    # Arrange
    job = approved_job
    seen: list[tuple[str, str, str | None, str | None]] = []
    pauses: list[float] = []

    async def pause(seconds: float) -> None:
        pauses.append(seconds)

    def serve(request: httpx.Request) -> httpx.Response:
        seen.append(
            (
                request.method,
                str(request.url),
                request.headers.get("Authorization"),
                request.headers.get("Cookie"),
            )
        )
        if "after_cursor" in request.url.params:
            return httpx.Response(200, json={"events": [gamma_event(i) for i in range(1, 6)]})
        return httpx.Response(
            200,
            json={"events": [gamma_event(0)], "next_cursor": "opaque"},
            headers={"Set-Cookie": "synthetic=session; Path=/"},
        )

    # Act
    await collect_catalog(job.folder, transport=httpx.MockTransport(serve), pause=pause)

    # Assert
    url = (
        "https://gamma-api.polymarket.com/events/keyset?limit=100&tag_id=123&version=v1&version=v2"
    )
    assert (seen, pauses) == (
        [("GET", url, None, None), ("GET", f"{url}&after_cursor=opaque", None, None)],
        [2, 2],
    )


async def test_catalog_attempts_count_in_the_sealed_trades_ledger(approved_job: Study) -> None:
    # Arrange
    job = approved_job
    events = [gamma_event(i) for i in range(6)]
    listing = httpx.MockTransport(lambda _: httpx.Response(200, json={"events": events}))
    trades = httpx.MockTransport(lambda _: httpx.Response(200, json=page()))
    await collect_catalog(job.folder, transport=listing, pause=no_wait)
    seal = parse_seal((job.folder / "proposed-market-seal.json").read_bytes())

    # Act
    used = await collect(
        job, Scope.PARTICIPANTS, 1, seal=seal, mode=Mode.PILOT, transport=trades, pause=no_wait
    )

    # Assert
    assert used == 2


async def test_nonterminal_catalog_never_spends_a_sixth_attempt(approved_job: Study) -> None:
    # Arrange
    job = approved_job
    seen: list[str] = []

    def serve(request: httpx.Request) -> httpx.Response:
        seen.append(request.url.params.get("after_cursor", "first"))
        return httpx.Response(200, json={"events": [], "next_cursor": str(len(seen))})

    # Act
    with pytest.raises(CaptureStopped, match="catalog request cap exhausted"):
        await collect_catalog(job.folder, transport=httpx.MockTransport(serve), pause=no_wait)

    # Assert
    assert (len(seen), (job.folder / "proposed-market-seal.json").exists()) == (5, False)
