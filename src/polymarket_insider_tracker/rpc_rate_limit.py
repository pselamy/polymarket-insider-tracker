"""Detect and log provider RPC rate-limit / CU-cap failures for mid-soak ops."""

from __future__ import annotations

import logging
import re
import time
from typing import Final

from polymarket_insider_tracker.redaction import redact_exception_message

__all__ = [
    "exception_looks_like_rate_limit",
    "warn_rpc_rate_limit",
]

logger = logging.getLogger(__name__)

# Prefer phrases over bare digits so hex observation ids do not false-trigger.
_PHRASE_MARKERS: Final[tuple[str, ...]] = (
    "too many requests",
    "rate limit",
    "ratelimit",
    "rate-limit",
    "compute unit",
    "compute units",
    "exceeded your",
    "monthly capacity",
    "throughput",
    "capacity limit",
    "request rate",
)
_CODE_MARKERS: Final[tuple[str, ...]] = (
    "-32005",  # common Alchemy rate / CU style code
)
_HTTP_429 = re.compile(r"(?:status[=:\s]|http[/\s]?)?429\b|\b429\b")

_WARN_COOLDOWN_SECONDS = 30.0
_last_warn_at = 0.0
_suppressed_since_warn = 0


def exception_looks_like_rate_limit(exc: BaseException) -> bool:
    """True when an RPC/HTTP error looks like a provider rate or CU cap.

    aiohttp ``ClientResponseError`` args are ``(RequestInfo, history)``; redaction
    collapses those to ``('***', '***')``, so status/message attrs are checked first.
    """
    if _attrs_look_like_rate_limit(exc):
        return True
    if _args_look_like_rate_limit(exc):
        return True
    return _text_looks_like_rate_limit(redact_exception_message(exc))


def _attrs_look_like_rate_limit(exc: BaseException) -> bool:
    if _http_status(exc) == 429:
        return True
    if _text_looks_like_rate_limit(_safe_attr_text(exc, "message")):
        return True
    return _text_looks_like_rate_limit(_safe_attr_text(exc, "reason"))


def _args_look_like_rate_limit(exc: BaseException) -> bool:
    return any(_arg_looks_like_rate_limit(arg) for arg in exc.args)


def _arg_looks_like_rate_limit(arg: object) -> bool:
    if isinstance(arg, int):
        return arg == 429
    if isinstance(arg, str):
        return _text_looks_like_rate_limit(arg)
    return False


def warn_rpc_rate_limit(*, provider: str, method: str, exc: BaseException) -> bool:
    """Log a stable ``RPC_RATE_LIMIT`` line when ``exc`` looks rate-limited.

    Returns True when a rate-limit was detected (whether or not logged this call;
    logging is cooldown-throttled so mid-run ``rg RPC_RATE_LIMIT`` stays usable).
    """
    global _last_warn_at, _suppressed_since_warn
    if not exception_looks_like_rate_limit(exc):
        return False
    now = time.monotonic()
    if now - _last_warn_at < _WARN_COOLDOWN_SECONDS:
        _suppressed_since_warn += 1
        return True
    suppressed = _suppressed_since_warn
    _suppressed_since_warn = 0
    _last_warn_at = now
    detail = _rate_limit_detail(exc)
    if suppressed:
        logger.warning(
            "RPC_RATE_LIMIT provider=%s method=%s suppressed_since_last=%d detail=%s",
            provider,
            method,
            suppressed,
            detail,
        )
    else:
        logger.warning(
            "RPC_RATE_LIMIT provider=%s method=%s detail=%s",
            provider,
            method,
            detail,
        )
    return True


def _http_status(exc: BaseException) -> int | None:
    for name in ("status", "status_code"):
        raw = getattr(exc, name, None)
        if isinstance(raw, int):
            return raw
    return None


def _safe_attr_text(exc: BaseException, name: str) -> str:
    raw = getattr(exc, name, None)
    return raw if isinstance(raw, str) else ""


def _text_looks_like_rate_limit(text: str) -> bool:
    lowered = text.lower()
    if not lowered:
        return False
    if any(marker in lowered for marker in _PHRASE_MARKERS):
        return True
    if any(marker in lowered for marker in _CODE_MARKERS):
        return True
    return _HTTP_429.search(lowered) is not None


def _rate_limit_detail(exc: BaseException) -> str:
    """Prefer status+message over fully scrubbed ``(*** , ***)`` arg tuples."""
    status = _http_status(exc)
    message = _safe_attr_text(exc, "message") or _safe_attr_text(exc, "reason")
    if status is not None and message:
        return f"status={status} message={redact_exception_message(RuntimeError(message))}"
    if status is not None:
        return f"status={status}"
    if message:
        return redact_exception_message(RuntimeError(message))
    return redact_exception_message(exc)
