"""Offline regression evidence for the round-four collection safeguards."""

import logging

import httpx
import pytest
from scripts.pit455 import budget, protocol
from scripts.pit455.budget import CaptureStopped, Mode
from scripts.pit455.cli import Study
from scripts.pit455.fetch import Scope, collect, planned_attempts
from scripts.pit455.pages import Query, Walk
from scripts.pit455.protocol import Seal
from scripts.pit455.replay import publish_study, replay_market
from tests.pit455.test_replay import (
    OTHER,
    WALLET,
    no_wait,
    page,
    record_market,
    save_other_market_walks,
    trade,
)


def test_replay_failure_preserves_caller_logging(
    job: Study, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Arrange
    logger = logging.getLogger("polymarket_insider_tracker")
    monkeypatch.setattr(logger, "level", logging.WARNING)

    # Act
    with pytest.raises(ValueError, match="still pending"):
        publish_study(job)

    # Assert
    assert logger.level == logging.WARNING


def test_ledger_refuses_saved_pages_without_attempts(job: Study, seal: Seal) -> None:
    # Arrange
    with budget.ledger(job.folder, seal.fingerprint, Mode.PILOT):
        Walk(job.folder, Query("condition", job.condition)).save(page())

    # Act / Assert
    with (
        pytest.raises(CaptureStopped, match="fewer attempts than saved pages"),
        budget.ledger(job.folder, seal.fingerprint, Mode.ESTIMATE),
    ):
        pass


async def test_failed_first_page_can_use_the_unspent_pilot_attempt(job: Study, seal: Seal) -> None:
    # Arrange
    failed = httpx.MockTransport(lambda _: httpx.Response(503))
    succeeded = httpx.MockTransport(lambda _: httpx.Response(200, json=page()))
    with pytest.raises(CaptureStopped, match="HTTP 503"):
        await collect(
            job, Scope.PARTICIPANTS, 2, seal=seal, mode=Mode.PILOT, transport=failed, pause=no_wait
        )

    # Act
    used = await collect(
        job, Scope.PARTICIPANTS, 1, seal=seal, mode=Mode.PILOT, transport=succeeded, pause=no_wait
    )

    # Assert
    assert used == 2


@pytest.mark.parametrize(("accounts", "full_request_count"), [(40, 305), (61, 457), (150, 1097)])
def test_budget_forecast_includes_all_six_markets_and_the_list(
    accounts: int, full_request_count: int
) -> None:
    # Arrange
    projected_histories = accounts * 6

    # Act
    total = planned_attempts(1, projected_histories, 5)

    # Assert
    assert total == full_request_count


def test_ledger_refuses_a_changed_limit(
    job: Study, seal: Seal, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Arrange
    with budget.ledger(job.folder, seal.fingerprint, Mode.PILOT):
        pass
    monkeypatch.setattr(protocol, "MAX_ATTEMPTS", 301)

    # Act / Assert
    with (
        pytest.raises(CaptureStopped, match="different approval or set of limits"),
        budget.ledger(job.folder, seal.fingerprint, Mode.ESTIMATE),
    ):
        pass


@pytest.mark.parametrize("malformed", [{"condition_id": ""}, None])
def test_malformed_trade_is_counted_and_keeps_other_rows(
    job: Study, malformed: dict[str, object] | None
) -> None:
    # Arrange
    valid = trade(job.start, 1)
    query = Query("condition", job.condition)
    Walk(job.folder, query).save({**page(), "data": [valid, malformed]})

    # Act
    rows = Walk(job.folder, query).load().trade_rows()

    # Assert
    assert (len(rows.valid), rows.malformed) == (1, 1)


async def test_terminal_wallet_history_with_a_bad_row_remains_unknown(job: Study) -> None:
    # Arrange
    fill = trade(job.start, 1)
    record_market(job.folder, [fill], [fill])
    Walk(job.folder, Query("user", WALLET, end=job.start)).save(
        page(fill, {**fill, "condition_id": ""})
    )

    # Act
    result = await replay_market(job.folder, job.condition, job.start, job.end)

    # Assert
    assert ([row.age for row in result.rows], result.malformed_wallet_rows) == ([None], 1)


async def test_wallet_queue_uses_one_hash_order_for_target_and_controls(
    job: Study, seal: Seal
) -> None:
    # Arrange
    with budget.ledger(job.folder, seal.fingerprint, Mode.PILOT) as opened:
        opened.charge(300)
        Walk(job.folder, Query("condition", job.condition)).save(
            page(trade(job.start, 1, size=5000))
        )
    control = seal.controls[0].market.condition
    fill = {**trade(job.start, 2, wallet=OTHER, size=3000), "condition_id": control}
    save_other_market_walks(job, seal, {control: [fill]})
    seen: list[str] = []

    def serve(request: httpx.Request) -> httpx.Response:
        seen.append(request.url.params["user"])
        return httpx.Response(200, json=page())

    # Act
    await collect(
        job,
        Scope.WALLETS,
        2,
        seal=seal,
        mode=Mode.CONTINUE,
        transport=httpx.MockTransport(serve),
        pause=no_wait,
    )

    # Assert
    assert seen == [OTHER, WALLET]
