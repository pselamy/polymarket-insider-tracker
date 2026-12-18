"""Choose which Polygon HTTP endpoint owns funding ``eth_getLogs`` traffic.

Alchemy compute units are dominated by Transfer-log scans. Prefer a non-Alchemy
URL (typically ``POLYGON_FALLBACK_RPC_URL`` / publicnode) for that path so the
primary Alchemy endpoint stays available for receipts and other low-volume calls.
"""

from __future__ import annotations

__all__ = [
    "is_alchemy_rpc_url",
    "select_funding_logs_rpc_url",
]


def is_alchemy_rpc_url(url: str) -> bool:
    """True when the URL host looks like Alchemy's public RPC product."""
    lowered = url.lower()
    return "alchemy.com" in lowered or "alchemyapi.io" in lowered


def select_funding_logs_rpc_url(primary: str, fallback: str | None) -> str:
    """Return the HTTP URL that should serve funding Transfer ``eth_getLogs``.

    When primary is Alchemy and a distinct non-Alchemy fallback exists, use the
    fallback. Otherwise keep primary (single-provider or already non-Alchemy).
    """
    if not fallback or fallback == primary:
        return primary
    if is_alchemy_rpc_url(primary) and not is_alchemy_rpc_url(fallback):
        return fallback
    return primary
