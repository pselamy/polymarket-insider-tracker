"""Offline receipt for the README newcomer walkthrough."""

from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest
from tests.fakes import FakeAlertChannel, FakeClock, Substitutes, make_test_settings, v2_row
from tests.fakes.redis_await import keys_matching
from tests.integration._journey_harness import (
    POLL_START,
    JourneyEnvironment,
    RecordingFormatter,
    persisted_assessments,
    pipeline_row,
    run_until,
    running_pipeline,
    seeded_v2_server,
    wire_journey_pipeline,
)
from tests.integration.test_scoring_config_rows import contract_errors
from tests.test_readme_sample import (
    README_WALKTHROUGH_MARKET,
    README_WALKTHROUGH_TRADE,
    SAMPLE_BLOCK,
)

from polymarket_insider_tracker.__main__ import main
from polymarket_insider_tracker.config import DetectorSettings
from polymarket_insider_tracker.ingestor.volume_observation import GAMMA_SOURCE, VolumeObservation

ROOT = Path(__file__).resolve().parents[2]
README = ROOT / "README.md"
WALKTHROUGH = ROOT / "docs/walkthrough.md"


def config_receipt(args: list[str], capsys: pytest.CaptureFixture[str]) -> tuple[object, str]:
    try:
        main(args)
    except SystemExit as exc:
        code = exc.code
    else:
        code = None
    output = capsys.readouterr().out
    lines = [
        line for line in output.splitlines() if line.strip().startswith(("Dry Run:", "Alert Path:"))
    ]
    return code, "\n".join(lines)


def walkthrough_receipt(name: str) -> str:
    text = WALKTHROUGH.read_text(encoding="utf-8")
    return text.split(f"<!-- {name}:start -->\n```text\n", 1)[1].split("\n```", 1)[0]


@pytest.mark.asyncio
async def test_newcomer_walkthrough_default_disclosure_and_040_dry_run(
    journey_environment: JourneyEnvironment,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    # Arrange
    monkeypatch.setenv("DATABASE_URL", "postgresql+psycopg://localhost/test")
    monkeypatch.delenv("DETECTOR_ALERT_THRESHOLD", raising=False)
    monkeypatch.delenv("DRY_RUN", raising=False)
    default = config_receipt(["--config-check"], capsys)
    monkeypatch.setenv("DETECTOR_ALERT_THRESHOLD", "0.40")
    monkeypatch.setenv("DETECTOR_PERSIST_ASSESSMENTS", "true")
    reachable = config_receipt(["--config-check", "--dry-run"], capsys)
    env = journey_environment
    clock = FakeClock(POLL_START)
    server = seeded_v2_server(clock)
    market = replace(
        README_WALKTHROUGH_MARKET,
        volume=VolumeObservation(True, "10000", datetime.now(UTC).isoformat(), GAMMA_SOURCE),
    )
    discord, telegram = FakeAlertChannel("discord"), FakeAlertChannel("telegram")
    formatter = RecordingFormatter()
    settings = make_test_settings(
        dry_run=True,
        alert_threshold=0.4,
        persist_assessments=True,
        health_port=env.health_port,
        trades_url=None,
    )
    settings = settings.model_copy(update={"detector": DetectorSettings()})
    pipeline = await wire_journey_pipeline(
        settings,
        redis=env.redis,
        market=market,
        db_manager=env.db_manager,
        channels=[discord, telegram],
        trades=server,
        poll_clock=clock,
        substitutes=Substitutes(formatter=formatter),
    )

    # Act
    async with running_pipeline(pipeline):
        await run_until(lambda: len(server.requests) >= 3)
        trade = pipeline_row(README_WALKTHROUGH_TRADE, clock)
        trade.update(title=README_WALKTHROUGH_TRADE.event_title, slug="", eventSlug="")
        server.publish(v2_row(trade))
        await run_until(lambda: pipeline.stats.trades_processed >= 1)
    rows = await persisted_assessments(env.engine)
    row = rows[0]
    rendered = formatter.rendered[0][1].plain_text
    walkthrough = WALKTHROUGH.read_text(encoding="utf-8")
    sample = SAMPLE_BLOCK.search(README.read_text(encoding="utf-8"))
    sample_text = sample.group(1) if sample else ""
    print(rendered)
    actual = (
        default,
        reachable,
        walkthrough_receipt("walkthrough-default"),
        walkthrough_receipt("walkthrough-dry-run"),
        "uv run --env-file .env polymarket-insider-tracker --config-check\n" in walkthrough,
        (
            "DETECTOR_ALERT_THRESHOLD=0.40 uv run --env-file .env "
            "polymarket-insider-tracker --config-check --dry-run\n"
        )
        in walkthrough,
        len(rows),
        row.weighted_score,
        row.signals_triggered,
        row.should_alert,
        row.dry_run,
        row.delivery_disposition,
        row.scoring_algorithm_version,
        contract_errors(row.scoring_config),
        len(discord.deliveries),
        len(telegram.deliveries),
        await keys_matching(env.redis, "alert:dedup:*"),
        await keys_matching(env.redis, "alert:ambiguous:*"),
        rendered,
    )

    # Assert
    assert actual == (
        (0, walkthrough_receipt("walkthrough-default")),
        (0, walkthrough_receipt("walkthrough-dry-run")),
        "  Dry Run: False\n  Alert Path: unreachable (threshold 0.800, best-case score 0.450, "
        "wallet group unqualified_pre_T027)",
        "  Dry Run: True\n  Alert Path: reachable (threshold 0.400, best-case score 0.450, "
        "wallet group unqualified_pre_T027)",
        True,
        True,
        1,
        Decimal("0.450"),
        1,
        True,
        True,
        "dry_run",
        "004.1",
        [],
        0,
        0,
        [],
        [],
        sample_text,
    )
