"""Pre-request safeguards for the T027 Part B preregistration."""

import httpx

from polymarket_insider_tracker.endpoints import OFFICIAL_V2_TRADES_URL

PREREGISTRATION_REQUEST_BUDGET = 23_000
READ1_PAGE_BUDGET = 800
ALLOWED_PARAMETERS = frozenset({"user", "taker_only", "start", "end", "limit", "cursor"})


def require_authorization(reference: str | None, budget: int | None) -> None:
    if not reference or not reference.strip() or budget != PREREGISTRATION_REQUEST_BUDGET:
        raise SystemExit("T027 requires an authorization reference and a 23000 request budget")


def require_read1_budget(caps: dict[str, int]) -> None:
    if sum(caps.values()) > READ1_PAGE_BUDGET:
        raise ValueError("read-1 plan exceeds the 800-page allocation")


async def allow_request(request: httpx.Request) -> None:
    if request.method != "GET" or str(request.url.copy_with(query=None)) != OFFICIAL_V2_TRADES_URL:
        raise ValueError("T027 request endpoint or method is not allowed")
    if not set(request.url.params.keys()) <= ALLOWED_PARAMETERS:
        raise ValueError("T027 request parameter is not allowed")
