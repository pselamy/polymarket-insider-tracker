"""Additional evidence for poller failure reporting."""

import asyncio
import logging
from datetime import UTC, datetime

import pytest
from fakeredis import FakeAsyncRedis
from hypothesis import given
from hypothesis import strategies as st

from polymarket_insider_tracker.config import TradesCoverage
from polymarket_insider_tracker.ingestor.models import TradeEvent
from polymarket_insider_tracker.ingestor.observation_boundary import (
    BoundaryOrigin,
    LossReason,
    ProofResult,
)
from polymarket_insider_tracker.ingestor.page_analysis import PageAnalysis
from polymarket_insider_tracker.ingestor.trade_poller import (
    IngestionState,
    TradePoller,
    redact_error,
)
from polymarket_insider_tracker.ingestor.trade_rows import row_hash
from tests.fakes import (
    FakeClock,
    FakeMetadataSync,
    FakeV2TradesServer,
    make_test_settings,
    server_error,
    terminal,
    trade_row,
    v2_row,
)
from tests.ingestor._poller_harness import RecordingTradeCallback, build_poller


class InspectableTradePoller(TradePoller):
    """Expose otherwise unreachable invariant and loop states for characterization."""

    def open_gap_with_start(self, start: int | None, proof: ProofResult) -> None:
        self._provisional = start
        self._open_gap(None, proof)

    def continuation_for(self, stopped: bool, state: IngestionState) -> bool:
        self._state = state
        if stopped:
            self._stop_event.set()
        return self._should_continue()


@given(st.text(alphabet="0123456789abcdefABCDEF", min_size=40, max_size=40))
def test_wallet_scrub_has_a_stable_marker(address: str) -> None:
    # Arrange
    diagnostic = f"wallet 0x{address} failed"

    # Act
    result = redact_error(diagnostic)

    # Assert
    assert result == "wallet 0x… failed"


@given(st.text(alphabet="abcdefghijklmnopqrstuvwxyz0123456789", min_size=1))
def test_query_scrub_has_a_stable_marker(query: str) -> None:
    # Arrange
    diagnostic = f"request ?{query} failed"

    # Act
    result = redact_error(diagnostic)

    # Assert
    assert result == "request ?… failed"


@pytest.mark.parametrize("label", ["Invalid port:", "Port out of range"])
def test_port_scrub_has_a_stable_marker(label: str) -> None:
    # Arrange
    diagnostic = f"{label} 'token'"

    # Act
    result = redact_error(diagnostic)

    # Assert
    assert result == "invalid request port: '***'"


async def test_consecutive_failed_cycles_accumulate(fake_redis: FakeAsyncRedis) -> None:
    # Arrange
    clock = FakeClock(1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock)
    poller = build_poller(
        server, clock, fake_redis, make_test_settings().polymarket, RecordingTradeCallback()
    )
    server.fail_next(server_error(503), times=10)

    # Act
    await poller.run_cycle()
    await poller.run_cycle()

    # Assert
    assert poller.status.consecutive_failures == 2


async def test_failed_cycle_logs_the_sanitized_error(
    fake_redis: FakeAsyncRedis, caplog: pytest.LogCaptureFixture
) -> None:
    # Arrange
    clock = FakeClock(1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock)
    poller = build_poller(
        server, clock, fake_redis, make_test_settings().polymarket, RecordingTradeCallback()
    )
    server.fail_next(server_error(503), times=5)

    # Act
    await poller.run_cycle()

    # Assert
    assert any(
        record.getMessage().startswith("acquisition cycle failed: transient failure (HTTP 503)")
        for record in caplog.records
    )


async def test_terminal_failure_logs_the_sanitized_error(
    fake_redis: FakeAsyncRedis, caplog: pytest.LogCaptureFixture
) -> None:
    # Arrange
    clock = FakeClock(1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock)
    poller = build_poller(
        server, clock, fake_redis, make_test_settings().polymarket, RecordingTradeCallback()
    )
    server.fail_next(terminal(403))

    # Act
    await poller.run_cycle()

    # Assert
    assert any(
        record.levelno == logging.ERROR
        and record.getMessage().startswith("acquisition stopped: ")
        and "HTTP 403" in record.getMessage()
        for record in caplog.records
    )


async def test_terminal_failure_after_transient_failure_accumulates(
    fake_redis: FakeAsyncRedis,
) -> None:
    # Arrange
    clock = FakeClock(1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock)
    poller = build_poller(
        server, clock, fake_redis, make_test_settings().polymarket, RecordingTradeCallback()
    )
    server.fail_next(server_error(503), times=5)
    await poller.run_cycle()
    server.fail_next(terminal(403))

    # Act
    await poller.run_cycle()

    # Assert
    assert poller.status.consecutive_failures == 2


async def test_failed_state_callback_is_logged(
    fake_redis: FakeAsyncRedis, caplog: pytest.LogCaptureFixture
) -> None:
    # Arrange
    clock = FakeClock(1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock)

    def fail_callback(state: IngestionState) -> None:
        raise ValueError(f"cannot report {state.value}")

    poller = TradePoller(
        RecordingTradeCallback(),
        redis=fake_redis,
        settings=make_test_settings().polymarket,
        http_client=server.client(),
        clock=clock,
        sleeper=clock.sleep,
        on_state_change=fail_callback,
    )

    # Act
    await poller.run_cycle()

    # Assert
    assert any(
        record.levelno == logging.ERROR
        and record.getMessage() == "ingestion state callback failed: cannot report running"
        for record in caplog.records
    )


@pytest.mark.parametrize(
    ("state", "level"),
    [
        (IngestionState.RUNNING, logging.INFO),
        (IngestionState.DEGRADED, logging.WARNING),
        (IngestionState.POSSIBLE_DATA_LOSS, logging.ERROR),
        (IngestionState.FAILED, logging.ERROR),
    ],
)
async def test_state_transition_logs_old_and_new_state_at_expected_level(
    fake_redis: FakeAsyncRedis,
    caplog: pytest.LogCaptureFixture,
    state: IngestionState,
    level: int,
) -> None:
    # Arrange
    clock = FakeClock(1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock)
    poller = build_poller(
        server, clock, fake_redis, make_test_settings().polymarket, RecordingTradeCallback()
    )
    now = int(clock())
    if state is IngestionState.POSSIBLE_DATA_LOSS:
        await poller.boundary.advance(
            boundary_time=now - 10,
            origin=BoundaryOrigin.FIRST_START,
            last_request_end=now - 10,
            identities={},
        )
        server.publish(v2_row(trade_row(timestamp=now)))
    if state is IngestionState.DEGRADED:
        server.fail_next(server_error(503), times=5)
    if state is IngestionState.FAILED:
        server.fail_next(terminal(403))
    caplog.set_level(logging.INFO)

    # Act
    await poller.run_cycle()

    # Assert
    assert [
        (record.levelno, record.getMessage())
        for record in caplog.records
        if record.getMessage().startswith("ingestion state:")
    ] == [
        (logging.INFO, "ingestion state: stopped -> starting"),
        (level, f"ingestion state: starting -> {state.value}"),
    ]


async def test_loss_log_contains_the_interval_reason_and_pages(
    fake_redis: FakeAsyncRedis, caplog: pytest.LogCaptureFixture
) -> None:
    # Arrange
    clock = FakeClock(1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock)
    poller = build_poller(
        server, clock, fake_redis, make_test_settings().polymarket, RecordingTradeCallback()
    )
    now = int(clock())
    await poller.boundary.advance(
        boundary_time=now - 10,
        origin=BoundaryOrigin.FIRST_START,
        last_request_end=now - 10,
        identities={},
    )
    server.publish(v2_row(trade_row(timestamp=now)))
    await poller.run_cycle()
    clock.advance(601)
    server.publish(v2_row(trade_row(timestamp=int(clock()), transaction=1)))

    # Act
    await poller.run_cycle()

    # Assert
    assert [
        (record.levelno, record.getMessage())
        for record in caplog.records
        if record.getMessage().startswith("loss event recorded:")
    ] == [
        (logging.ERROR, f"loss event recorded: [{now - 10}, {now}] horizon-expired after 4 pages"),
        (logging.ERROR, f"loss event recorded: [{now}, {now}] horizon-expired after 2 pages"),
    ]


@pytest.mark.parametrize(
    ("reach", "reason"),
    [(True, "continuity-mismatch"), (False, "horizon-expired")],
)
async def test_open_gap_logs_the_unproven_interval(
    fake_redis: FakeAsyncRedis,
    caplog: pytest.LogCaptureFixture,
    reach: bool,
    reason: str,
) -> None:
    # Arrange
    clock = FakeClock(1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock)
    poller = build_poller(
        server, clock, fake_redis, make_test_settings().polymarket, RecordingTradeCallback()
    )
    now = int(clock())
    await poller.boundary.advance(
        boundary_time=now - 10,
        origin=BoundaryOrigin.FIRST_START,
        last_request_end=now - 10,
        identities={"missing-identity": now - 10} if reach else {},
    )
    oldest = now - 11 if reach else now - 3
    server.publish(v2_row(trade_row(timestamp=oldest)))

    # Act
    await poller.run_cycle()

    # Assert
    assert any(
        record.levelno == logging.ERROR
        and record.getMessage()
        == f"possible data loss: interval [{now - 10}, {oldest}) unproven ({reason}); boundary frozen"
        for record in caplog.records
    )


async def test_closing_a_gap_logs_continuity_proof(
    fake_redis: FakeAsyncRedis, caplog: pytest.LogCaptureFixture
) -> None:
    # Arrange
    clock = FakeClock(1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock)
    poller = build_poller(
        server, clock, fake_redis, make_test_settings().polymarket, RecordingTradeCallback()
    )
    now = int(clock())
    await poller.boundary.advance(
        boundary_time=now - 10,
        origin=BoundaryOrigin.FIRST_START,
        last_request_end=now - 10,
        identities={},
    )
    server.publish(v2_row(trade_row(timestamp=now - 3)))
    await poller.run_cycle()
    server.publish(v2_row(trade_row(timestamp=now - 11, transaction=1)))
    caplog.set_level(logging.INFO)
    caplog.clear()

    # Act
    await poller.run_cycle()

    # Assert
    assert (
        sum(
            record.levelno == logging.INFO
            and record.getMessage()
            == "possible-data-loss resolved: a later page proved the frozen boundary"
            for record in caplog.records
        )
        == 1
    )


async def test_failed_outcome_repair_logs_the_lookup_error(
    fake_redis: FakeAsyncRedis, caplog: pytest.LogCaptureFixture
) -> None:
    # Arrange
    clock = FakeClock(1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock)
    metadata = FakeMetadataSync()
    metadata.failures["0xmarket"] = RuntimeError("cache unavailable")
    poller = TradePoller(
        RecordingTradeCallback(),
        redis=fake_redis,
        settings=make_test_settings().polymarket,
        http_client=server.client(),
        clock=clock,
        sleeper=clock.sleep,
        metadata=metadata,
    )
    server.publish(v2_row(trade_row(timestamp=int(clock()), outcome=None, outcome_index=None)))

    # Act
    await poller.run_cycle()

    # Assert
    assert any(
        record.levelno == logging.WARNING
        and record.getMessage() == "metadata lookup failed during outcome repair: cache unavailable"
        for record in caplog.records
    )


async def test_provided_outcome_does_not_trigger_metadata_lookup(
    fake_redis: FakeAsyncRedis, caplog: pytest.LogCaptureFixture
) -> None:
    # Arrange
    clock = FakeClock(1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock)
    metadata = FakeMetadataSync()
    metadata.failures["0xmarket"] = RuntimeError("unexpected lookup")
    poller = TradePoller(
        RecordingTradeCallback(),
        redis=fake_redis,
        settings=make_test_settings().polymarket,
        http_client=server.client(),
        clock=clock,
        sleeper=clock.sleep,
        metadata=metadata,
    )
    server.publish(v2_row(trade_row(timestamp=int(clock()))))

    # Act
    await poller.run_cycle()

    # Assert
    assert "unexpected lookup" not in caplog.text


@pytest.mark.parametrize(
    ("age", "pending", "expected"),
    [(599, True, False), (600, True, False), (601, True, True), (601, False, False)],
)
async def test_restart_walk_stops_early_only_beyond_horizon(
    fake_redis: FakeAsyncRedis, age: int, pending: bool, expected: bool
) -> None:
    # Arrange
    clock = FakeClock(1_788_983_119.0 if not pending else 1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock, page_size=1)
    poller = build_poller(
        server, clock, fake_redis, make_test_settings().polymarket, RecordingTradeCallback()
    )
    boundary_time = int(clock()) - age if pending else int(clock())
    await poller.boundary.advance(
        boundary_time=boundary_time,
        origin=BoundaryOrigin.FIRST_START,
        last_request_end=boundary_time,
        identities={},
    )
    if not pending:
        server.publish(v2_row(trade_row(timestamp=boundary_time)))
        await poller.run_cycle()
        clock.advance(age)
        server.requests.clear()
    now = int(clock())
    server.publish(v2_row(trade_row(timestamp=now, transaction=1)))
    server.publish(v2_row(trade_row(timestamp=now - 1, transaction=2)))

    # Act
    await poller.run_cycle()
    result = len(server.requests) == 1

    # Assert
    assert result is expected


@pytest.mark.parametrize("age", [599, 600])
async def test_restart_within_horizon_clears_pending_check(
    fake_redis: FakeAsyncRedis, age: int
) -> None:
    # Arrange
    clock = FakeClock(1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock)
    poller = build_poller(
        server, clock, fake_redis, make_test_settings().polymarket, RecordingTradeCallback()
    )
    await poller.boundary.advance(
        boundary_time=int(clock()) - age,
        origin=BoundaryOrigin.FIRST_START,
        last_request_end=int(clock()) - age,
        identities={},
    )
    server.publish(v2_row(trade_row(timestamp=int(clock()))))
    await poller.run_cycle()
    clock.advance(601)
    server.publish(v2_row(trade_row(timestamp=int(clock()), transaction=1)))

    # Act
    await poller.run_cycle()

    # Assert
    assert all(
        event.reason is not LossReason.RESTART_BEYOND_HORIZON for event in poller.status.loss_events
    )


async def test_invalid_row_diagnostics_are_bounded_and_identify_fields(
    fake_redis: FakeAsyncRedis, caplog: pytest.LogCaptureFixture
) -> None:
    # Arrange
    caplog.set_level(logging.WARNING)
    clock = FakeClock(1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock)
    poller = build_poller(
        server, clock, fake_redis, make_test_settings().polymarket, RecordingTradeCallback()
    )
    invalid_rows: list[tuple[dict[str, object], str]] = []
    for field in (
        "transactionHash",
        "proxyWallet",
        "conditionId",
        "asset",
        "side",
        "price",
        "size",
    ):
        row = trade_row(timestamp=int(clock()))
        del row[field]
        invalid_rows.append((row, field))
        server.publish(v2_row(row))

    # Act
    await poller.run_cycle()

    # Assert
    assert [record.getMessage() for record in caplog.records] == [
        f"invalid trade row {row_hash(row)[:16]}: {field}"
        for row, field in reversed(invalid_rows[-5:])
    ]


async def test_record_analysis_keeps_zero_as_the_latest_seen_timestamp(
    fake_redis: FakeAsyncRedis,
) -> None:
    # Arrange
    clock = FakeClock(1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock)
    poller = build_poller(
        server, clock, fake_redis, make_test_settings().polymarket, RecordingTradeCallback()
    )
    server.publish(v2_row(trade_row(timestamp=0)))

    # Act
    await poller.run_cycle()

    # Assert
    assert poller.status.latest_seen_at == datetime.fromtimestamp(0, tz=UTC)


@pytest.mark.parametrize("duration", [0.25, 2.0])
async def test_delivery_accumulates_callback_duration(
    fake_redis: FakeAsyncRedis, duration: float
) -> None:
    # Arrange
    clock = FakeClock(1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock)

    async def slow_callback(_trade: TradeEvent) -> None:
        clock.advance(duration)

    poller = TradePoller(
        slow_callback,
        redis=fake_redis,
        settings=make_test_settings().polymarket,
        http_client=server.client(),
        clock=clock,
        sleeper=clock.sleep,
    )
    server.publish(v2_row(trade_row(timestamp=int(clock()), transaction=0)))
    await poller.run_cycle()
    clock.advance(1)
    for transaction in (1, 2):
        server.publish(v2_row(trade_row(timestamp=int(clock()), transaction=transaction)))

    # Act
    await poller.run_cycle()

    # Assert
    assert poller.status.processing_lag_seconds == 2 * duration


async def test_delivery_retains_zero_as_latest_trade_timestamp(fake_redis: FakeAsyncRedis) -> None:
    # Arrange
    clock = FakeClock(1.0)
    server = FakeV2TradesServer(clock=clock)
    poller = build_poller(
        server, clock, fake_redis, make_test_settings().polymarket, RecordingTradeCallback()
    )
    await poller.boundary.advance(
        boundary_time=-1,
        origin=BoundaryOrigin.FIRST_START,
        last_request_end=-1,
        identities={},
    )
    server.publish(v2_row(trade_row(timestamp=0)))

    # Act
    await poller.run_cycle()

    # Assert
    assert poller.status.last_trade_at == datetime.fromtimestamp(0, tz=UTC)


async def test_callback_failure_logs_short_identity_and_error(
    fake_redis: FakeAsyncRedis, caplog: pytest.LogCaptureFixture
) -> None:
    # Arrange
    clock = FakeClock(1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock)

    async def fail_callback(_trade: TradeEvent) -> None:
        raise RuntimeError("delivery unavailable")

    poller = TradePoller(
        fail_callback,
        redis=fake_redis,
        settings=make_test_settings().polymarket,
        http_client=server.client(),
        clock=clock,
        sleeper=clock.sleep,
    )
    server.publish(v2_row(trade_row(timestamp=int(clock()), transaction=1)))
    await poller.run_cycle()
    clock.advance(1)
    row = trade_row(timestamp=int(clock()), transaction=2)
    analysis = PageAnalysis(cutoff=int(clock()))
    analysis.add_rows([row], now=int(clock()))
    (observation,) = analysis.observations.values()
    server.publish(v2_row(row))

    # Act
    await poller.run_cycle()

    # Assert
    assert [
        (record.levelno, record.getMessage())
        for record in caplog.records
        if record.getMessage().startswith("trade callback failed")
    ] == [
        (
            logging.ERROR,
            f"trade callback failed for {observation.identity[:12]}: delivery unavailable",
        )
    ]


async def test_empty_responses_accumulate_across_cycles(fake_redis: FakeAsyncRedis) -> None:
    # Arrange
    clock = FakeClock(1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock)
    poller = build_poller(
        server, clock, fake_redis, make_test_settings().polymarket, RecordingTradeCallback()
    )

    # Act
    await poller.run_cycle()
    await poller.run_cycle()

    # Assert
    assert poller.status.counts["empty_responses"] == 2


@pytest.mark.parametrize(("extra_cycle", "expected"), [(False, 7.0), (True, 0.0)])
async def test_empty_cycle_resets_processing_lag(
    fake_redis: FakeAsyncRedis, extra_cycle: bool, expected: float
) -> None:
    # Arrange
    clock = FakeClock(1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock)

    async def slow_callback(_trade: TradeEvent) -> None:
        clock.advance(7.0)

    poller = TradePoller(
        slow_callback,
        redis=fake_redis,
        settings=make_test_settings().polymarket,
        http_client=server.client(),
        clock=clock,
        sleeper=clock.sleep,
    )
    server.publish(v2_row(trade_row(timestamp=int(clock()), transaction=1)))
    await poller.run_cycle()
    clock.advance(1)
    server.publish(v2_row(trade_row(timestamp=int(clock()), transaction=2)))
    await poller.run_cycle()

    # Act
    if extra_cycle:
        await poller.run_cycle()

    # Assert
    assert poller.status.processing_lag_seconds == expected


async def test_poll_uses_saved_boundary_for_start_parameter(fake_redis: FakeAsyncRedis) -> None:
    # Arrange
    clock = FakeClock(1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock)
    poller = build_poller(
        server, clock, fake_redis, make_test_settings().polymarket, RecordingTradeCallback()
    )
    await poller.boundary.advance(
        boundary_time=int(clock()) - 100,
        origin=BoundaryOrigin.FIRST_START,
        last_request_end=int(clock()) - 100,
        identities={},
    )

    # Act
    await poller.run_cycle()

    # Assert
    assert server.requests[0].params["start"] == str(int(clock()) - 700)


async def test_restart_advances_the_saved_request_end(fake_redis: FakeAsyncRedis) -> None:
    # Arrange
    clock = FakeClock(1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock)
    poller = build_poller(
        server, clock, fake_redis, make_test_settings().polymarket, RecordingTradeCallback()
    )
    saved_end = int(clock())
    await poller.boundary.advance(
        boundary_time=saved_end - 10,
        origin=BoundaryOrigin.FIRST_START,
        last_request_end=saved_end,
        identities={},
    )

    # Act
    await poller.run_cycle()

    # Assert
    assert server.requests[0].params["end"] == str(saved_end + 1)


@pytest.mark.parametrize("missing", ["start", "oldest"])
def test_gap_requires_both_interval_endpoints(fake_redis: FakeAsyncRedis, missing: str) -> None:
    # Arrange
    clock = FakeClock(1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock)
    poller = InspectableTradePoller(
        RecordingTradeCallback(),
        redis=fake_redis,
        settings=make_test_settings().polymarket,
        http_client=server.client(),
        clock=clock,
        sleeper=clock.sleep,
    )
    proof = ProofResult(reach=False, continuity=False, oldest=None if missing == "oldest" else 20)

    # Act / Assert
    with pytest.raises(AssertionError):
        poller.open_gap_with_start(None if missing == "start" else 10, proof)


@pytest.mark.parametrize("operation", ["retain", "advance"])
async def test_completed_delivery_is_persisted_after_stop(
    fake_redis: FakeAsyncRedis, operation: str
) -> None:
    # Arrange
    clock = FakeClock(1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock)

    async def stop_after_delivery(_trade: TradeEvent) -> None:
        await poller.stop()

    poller = TradePoller(
        stop_after_delivery,
        redis=fake_redis,
        settings=make_test_settings().polymarket,
        http_client=server.client(),
        clock=clock,
        sleeper=clock.sleep,
    )
    now = int(clock())
    await poller.boundary.advance(
        boundary_time=now - 10,
        origin=BoundaryOrigin.FIRST_START,
        last_request_end=now - 10,
        identities={},
    )
    server.publish(v2_row(trade_row(timestamp=now)))
    if operation == "advance":
        server.publish(v2_row(trade_row(timestamp=now - 11, transaction=1)))

    # Act
    await poller.run_cycle()

    # Assert
    assert (
        poller.boundary.checkpoint is not None
        and poller.boundary.checkpoint.last_request_end == now
    )


async def test_provisional_page_reports_provider_lag(fake_redis: FakeAsyncRedis) -> None:
    # Arrange
    clock = FakeClock(1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock)
    poller = build_poller(
        server, clock, fake_redis, make_test_settings().polymarket, RecordingTradeCallback()
    )
    now = int(clock())
    await poller.boundary.advance(
        boundary_time=now - 10,
        origin=BoundaryOrigin.FIRST_START,
        last_request_end=now - 10,
        identities={},
    )
    server.publish(v2_row(trade_row(timestamp=now - 3)))

    # Act
    await poller.run_cycle()

    # Assert
    assert (poller.state, poller.status.provider_lag_seconds) == (
        IngestionState.POSSIBLE_DATA_LOSS,
        3,
    )


async def test_taker_only_coverage_reaches_the_provider(fake_redis: FakeAsyncRedis) -> None:
    # Arrange
    clock = FakeClock(1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock)
    settings = make_test_settings().polymarket.model_copy(
        update={"trades_coverage": TradesCoverage.TAKER_ONLY}
    )
    poller = build_poller(server, clock, fake_redis, settings, RecordingTradeCallback())

    # Act
    await poller.run_cycle()

    # Assert
    assert server.requests[0].params["taker_only"] == "true"


async def test_boundary_write_uses_injected_clock(fake_redis: FakeAsyncRedis) -> None:
    # Arrange
    clock = FakeClock(1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock)
    poller = build_poller(
        server, clock, fake_redis, make_test_settings().polymarket, RecordingTradeCallback()
    )
    server.publish(v2_row(trade_row(timestamp=int(clock()))))

    # Act
    await poller.run_cycle()

    # Assert
    assert poller.boundary.checkpoint is not None and poller.boundary.checkpoint.written_at == int(
        clock()
    )


async def test_start_while_running_warns(
    fake_redis: FakeAsyncRedis, caplog: pytest.LogCaptureFixture
) -> None:
    # Arrange
    caplog.set_level(logging.WARNING)
    clock = FakeClock(1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock)
    sleeping = asyncio.Event()

    async def hold_cycle(_delay: float) -> None:
        sleeping.set()
        await asyncio.Event().wait()

    poller = TradePoller(
        RecordingTradeCallback(),
        redis=fake_redis,
        settings=make_test_settings().polymarket,
        http_client=server.client(),
        clock=clock,
        sleeper=hold_cycle,
    )
    task = asyncio.create_task(poller.start())

    # Act
    try:
        async with asyncio.timeout(1):
            await sleeping.wait()
        await poller.start()
    finally:
        async with asyncio.timeout(1):
            await poller.stop()
            await task

    # Assert
    assert [record.getMessage() for record in caplog.records] == ["Trade poller already running"]


async def test_overdue_cycle_does_not_add_a_minimum_delay(fake_redis: FakeAsyncRedis) -> None:
    # Arrange
    clock = FakeClock(1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock)
    sleeping = asyncio.Event()
    delays: list[float] = []

    def advance_during_cycle(state: IngestionState) -> None:
        if state is IngestionState.RUNNING:
            clock.advance(100)

    async def record_delay(delay: float) -> None:
        delays.append(delay)
        sleeping.set()
        await asyncio.Event().wait()

    poller = TradePoller(
        RecordingTradeCallback(),
        redis=fake_redis,
        settings=make_test_settings().polymarket,
        http_client=server.client(),
        clock=clock,
        sleeper=record_delay,
        on_state_change=advance_during_cycle,
    )

    # Act
    task = asyncio.create_task(poller.start())
    try:
        async with asyncio.timeout(1):
            await sleeping.wait()
    finally:
        async with asyncio.timeout(1):
            await poller.stop()
            await task

    # Assert
    assert delays == [0.0]


async def test_interruptible_operation_registers_its_task(fake_redis: FakeAsyncRedis) -> None:
    # Arrange
    clock = FakeClock(1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock)
    sleeping = asyncio.Event()
    cancelled = asyncio.Event()

    async def hold_cycle(_delay: float) -> None:
        sleeping.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.set()
            raise

    poller = TradePoller(
        RecordingTradeCallback(),
        redis=fake_redis,
        settings=make_test_settings().polymarket,
        http_client=server.client(),
        clock=clock,
        sleeper=hold_cycle,
    )
    task = asyncio.create_task(poller.start())
    async with asyncio.timeout(1):
        await sleeping.wait()

    # Act
    try:
        async with asyncio.timeout(1):
            await poller.stop()
            await task
    finally:
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    # Assert
    assert cancelled.is_set()


async def test_resolved_outcomes_record_progress(fake_redis: FakeAsyncRedis) -> None:
    # Arrange
    clock = FakeClock(1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock)
    poller = build_poller(
        server, clock, fake_redis, make_test_settings().polymarket, RecordingTradeCallback()
    )
    now = int(clock())
    await poller.boundary.advance(
        boundary_time=now - 10,
        origin=BoundaryOrigin.FIRST_START,
        last_request_end=now - 10,
        identities={},
    )
    server.publish(v2_row(trade_row(timestamp=now)))

    # Act
    await poller.run_cycle()

    # Assert
    assert poller.status.outcome_counts["provided"] == 1


async def test_lost_restart_clears_pending_check(fake_redis: FakeAsyncRedis) -> None:
    # Arrange
    clock = FakeClock(1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock)
    poller = build_poller(
        server, clock, fake_redis, make_test_settings().polymarket, RecordingTradeCallback()
    )
    now = int(clock())
    await poller.boundary.advance(
        boundary_time=now - 601,
        origin=BoundaryOrigin.FIRST_START,
        last_request_end=now - 601,
        identities={},
    )
    server.publish(v2_row(trade_row(timestamp=now)))

    await poller.run_cycle()
    clock.advance(601)
    server.publish(v2_row(trade_row(timestamp=int(clock()), transaction=1)))

    # Act
    await poller.run_cycle()

    # Assert
    assert [event.reason for event in poller.status.loss_events].count(
        LossReason.RESTART_BEYOND_HORIZON
    ) == 1


async def test_gap_at_horizon_remains_open(fake_redis: FakeAsyncRedis) -> None:
    # Arrange
    clock = FakeClock(1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock)
    poller = build_poller(
        server, clock, fake_redis, make_test_settings().polymarket, RecordingTradeCallback()
    )
    now = int(clock())
    await poller.boundary.advance(
        boundary_time=now - 600,
        origin=BoundaryOrigin.FIRST_START,
        last_request_end=now - 600,
        identities={},
    )
    server.publish(v2_row(trade_row(timestamp=now)))

    # Act
    await poller.run_cycle()

    # Assert
    assert (poller.state, poller.status.boundary_time) == (
        IngestionState.POSSIBLE_DATA_LOSS,
        now - 600,
    )


@pytest.mark.parametrize(
    ("stopped", "state", "expected"),
    [
        (False, IngestionState.RUNNING, True),
        (True, IngestionState.RUNNING, False),
        (False, IngestionState.FAILED, False),
        (True, IngestionState.FAILED, False),
    ],
)
def test_loop_continues_only_while_active_and_not_failed(
    fake_redis: FakeAsyncRedis, stopped: bool, state: IngestionState, expected: bool
) -> None:
    # Arrange
    clock = FakeClock(1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock)
    poller = InspectableTradePoller(
        RecordingTradeCallback(),
        redis=fake_redis,
        settings=make_test_settings().polymarket,
        http_client=server.client(),
        clock=clock,
        sleeper=clock.sleep,
    )

    # Act
    result = poller.continuation_for(stopped, state)

    # Assert
    assert result is expected


def test_new_poller_is_not_running(fake_redis: FakeAsyncRedis) -> None:
    # Arrange
    clock = FakeClock(1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock)
    poller = build_poller(
        server, clock, fake_redis, make_test_settings().polymarket, RecordingTradeCallback()
    )

    # Act
    running = poller.is_running

    # Assert
    assert running is False


async def test_stop_before_start_returns_without_waiting(fake_redis: FakeAsyncRedis) -> None:
    # Arrange
    clock = FakeClock(1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock)
    poller = build_poller(
        server, clock, fake_redis, make_test_settings().polymarket, RecordingTradeCallback()
    )

    # Act
    async with asyncio.timeout(1):
        await poller.stop()

    # Assert
    assert poller.state is IngestionState.STOPPED


async def test_stop_from_loop_task_signals_without_joining(fake_redis: FakeAsyncRedis) -> None:
    # Arrange
    clock = FakeClock(1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock)
    delivered: list[int] = []

    async def stop_after_delivery(trade: TradeEvent) -> None:
        delivered.append(int(trade.timestamp.timestamp()))
        await poller.stop()

    poller = TradePoller(
        stop_after_delivery,
        redis=fake_redis,
        settings=make_test_settings().polymarket,
        http_client=server.client(),
        clock=clock,
        sleeper=clock.sleep,
    )
    now = int(clock())
    await poller.boundary.advance(
        boundary_time=now - 10,
        origin=BoundaryOrigin.FIRST_START,
        last_request_end=now - 10,
        identities={},
    )
    server.publish(v2_row(trade_row(timestamp=now - 10)))
    server.publish(v2_row(trade_row(timestamp=now, transaction=1)))

    # Act
    async with asyncio.timeout(1):
        await poller.start()

    # Assert
    assert delivered == [now - 10]


async def test_loop_can_stop_itself_through_start(
    fake_redis: FakeAsyncRedis, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Arrange
    clock = FakeClock(1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock)
    poller = build_poller(
        server, clock, fake_redis, make_test_settings().polymarket, RecordingTradeCallback()
    )

    async def stop_from_loop() -> None:
        await poller.stop()

    monkeypatch.setattr(poller, "_loop", stop_from_loop)

    # Act
    async with asyncio.timeout(1):
        await poller.start()

    # Assert
    assert poller.state is IngestionState.STOPPED


async def test_completed_start_reports_boolean_not_running(
    fake_redis: FakeAsyncRedis, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Arrange
    clock = FakeClock(1_788_983_720.0)
    server = FakeV2TradesServer(clock=clock)
    poller = build_poller(
        server, clock, fake_redis, make_test_settings().polymarket, RecordingTradeCallback()
    )

    async def stop_from_loop() -> None:
        await poller.stop()

    monkeypatch.setattr(poller, "_loop", stop_from_loop)

    # Act
    async with asyncio.timeout(1):
        await poller.start()

    # Assert
    assert poller.is_running is False
