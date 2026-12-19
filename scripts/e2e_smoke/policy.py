"""Destination and physical-attempt budget policy for the smoke harness.

This module alone does not intercept network traffic. A runner must invoke it at
each physical send and deny every send that does not pass through it.
"""

from __future__ import annotations

from threading import Lock
from urllib.parse import urlsplit

CLOB_CAP = 300
CAPS = {"trades": 1000, "gamma": 200, "polygon": 2000, "clob": CLOB_CAP}


class Refused(ValueError):
    """The destination or attempt exceeds the authorized policy."""


def _polygon_destination(method: str, url: str, polygon_url: str) -> bool:
    polygon = urlsplit(polygon_url)
    actual = urlsplit(url)
    return (
        polygon.scheme == "https"
        and polygon.netloc == "polygon-rpc.com"
        and not polygon.username
        and not polygon.password
        and not polygon.fragment
        and actual._replace(path=actual.path or "/") == polygon._replace(path=polygon.path or "/")
        and method == "POST"
    )


def _validate_url(url: str) -> None:
    parsed = urlsplit(url)
    if parsed.scheme != "https" or parsed.username or parsed.password or parsed.fragment:
        raise Refused("invalid destination")


def destination(method: str, url: str, polygon_url: str) -> str:
    """Classify an exact HTTPS destination or refuse it before sending."""
    parsed = urlsplit(url)
    _validate_url(url)
    if (
        parsed.netloc == "data-api.polymarket.com"
        and method == "GET"
        and parsed.path == "/v2/trades"
    ):
        return "trades"
    if parsed.netloc == "gamma-api.polymarket.com" and method == "GET":
        return "gamma"
    if parsed.netloc == "clob.polymarket.com" and method == "GET":
        parts = parsed.path.split("/")
        if parsed.path == "/simplified-markets" or (
            len(parts) == 3 and parts[1] == "markets" and bool(parts[2])
        ):
            return "clob"
    if _polygon_destination(method, url, polygon_url):
        return "polygon"
    raise Refused("destination is not allowed")


class Budget:
    """Atomically reserve a slot before each physical request starts."""

    def __init__(self) -> None:
        self._counts = dict.fromkeys(CAPS, 0)
        self._lock = Lock()

    def reserve(self, name: str) -> int:
        """Reserve one attempt, or fail closed once the cap is reached."""
        with self._lock:
            if name not in CAPS or self._counts[name] >= CAPS[name]:
                raise Refused("request budget exhausted or destination unknown")
            self._counts[name] += 1
            return self._counts[name]
