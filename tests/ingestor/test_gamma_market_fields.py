"""Gamma nested seriesSlug extraction."""

from __future__ import annotations

from polymarket_insider_tracker.ingestor.archive.gamma_market_fields import gamma_series_slug


def test_top_level_series_slug() -> None:
    assert gamma_series_slug({"seriesSlug": "nba"}) == "nba"
    assert gamma_series_slug({"series_slug": "mlb"}) == "mlb"


def test_nested_events_series_slug() -> None:
    raw = {"events": [{"seriesSlug": "premier-league"}]}
    assert gamma_series_slug(raw) == "premier-league"


def test_nested_events_series_list_slug() -> None:
    raw = {"events": [{"series": [{"slug": "fed-rate"}]}]}
    assert gamma_series_slug(raw) == "fed-rate"


def test_top_level_wins_over_nested() -> None:
    raw = {"seriesSlug": "top", "events": [{"seriesSlug": "nested"}]}
    assert gamma_series_slug(raw) == "top"


def test_missing_or_blank() -> None:
    assert gamma_series_slug(None) is None
    assert gamma_series_slug({}) is None
    assert gamma_series_slug({"seriesSlug": "  "}) is None
    assert gamma_series_slug({"events": []}) is None
    assert gamma_series_slug({"events": ["not-a-dict"]}) is None
