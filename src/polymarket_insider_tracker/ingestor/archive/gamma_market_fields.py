"""Extract durable market fields from Gamma market JSON."""

from __future__ import annotations

from typing import Any

__all__ = ["gamma_series_slug"]


def gamma_series_slug(raw: dict[str, Any] | None) -> str | None:
    """Resolve series slug from top-level or nested ``events[0]`` Gamma fields."""
    if not isinstance(raw, dict):
        return None
    top = _text(raw.get("seriesSlug")) or _text(raw.get("series_slug"))
    if top is not None:
        return top
    return _series_from_events(raw.get("events"))


def _series_from_events(events: object) -> str | None:
    if not isinstance(events, list) or not events:
        return None
    first = events[0]
    if not isinstance(first, dict):
        return None
    nested = _text(first.get("seriesSlug")) or _text(first.get("series_slug"))
    if nested is not None:
        return nested
    return _series_list_slug(first.get("series"))


def _series_list_slug(series: object) -> str | None:
    if not isinstance(series, list) or not series:
        return None
    entry = series[0]
    if not isinstance(entry, dict):
        return None
    return _text(entry.get("slug"))


def _text(value: object) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None
