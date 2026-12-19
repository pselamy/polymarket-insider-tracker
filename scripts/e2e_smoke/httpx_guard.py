"""An HTTPX transport guard; this is not a process-wide egress boundary."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from pathlib import Path
from threading import Lock
from typing import cast

import httpx
from scripts.e2e_smoke.journal import Journal
from scripts.e2e_smoke.policy import Budget, Refused, destination


def require_json_rpc(body: bytes) -> None:
    """Refuse Polygon POST bodies that are not individual JSON-RPC calls."""
    try:
        value = json.loads(body)
    except (UnicodeDecodeError, ValueError) as exc:
        raise Refused("invalid JSON-RPC body") from exc
    if not isinstance(value, dict):
        raise Refused("invalid JSON-RPC body")
    value = cast(dict[str, object], value)
    if value.get("jsonrpc") != "2.0" or not isinstance(value.get("method"), str):
        raise Refused("invalid JSON-RPC body")
    if not isinstance(value.get("params"), (list, dict)):
        raise Refused("invalid JSON-RPC body")


class Evidence:
    """Store completed HTTPX attempts and their response bodies."""

    def __init__(self, directory: Path) -> None:
        directory.mkdir(parents=True, exist_ok=False)
        self._directory = directory
        self._lock = Lock()
        self.journal = Journal(directory)

    def finish(self, attempt: int, record: dict[str, object], body: bytes | None) -> None:
        """Persist a response body and the final outcome."""
        with self._lock:
            if body is not None:
                digest = hashlib.sha256(body).hexdigest()
                (self._directory / digest).write_bytes(body)
            self.journal.finish(attempt, record)
            self.journal.export(self._directory)


class GuardedTransport(httpx.AsyncBaseTransport):
    """Guard attempts made through this transport only."""

    def __init__(
        self,
        budget: Budget,
        evidence: Evidence,
        polygon_url: str,
        *,
        _test_transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._inner = _test_transport or httpx.AsyncHTTPTransport(
            retries=0, http1=True, http2=False, trust_env=False
        )
        self._budget = budget
        self._evidence = evidence
        self._polygon_url = polygon_url

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        """Reserve before invoking the inner transport and record its result."""
        name = destination(request.method, str(request.url), self._polygon_url)
        body = await request.aread()
        if name == "polygon":
            require_json_rpc(body)
        self._budget.reserve(name)
        record: dict[str, object] = {
            "time": datetime.now(UTC).isoformat(),
            "destination": name,
            "method": request.method,
            "path": request.url.path,
            "request_sha256": hashlib.sha256(body).hexdigest(),
            "response_sha256": None,
            "error": "interrupted",
        }
        attempt = self._evidence.journal.begin(record)
        try:
            response = await self._inner.handle_async_request(request)
            response_body = await response.aread()
        except BaseException as exc:
            record["error"] = type(exc).__name__
            self._evidence.finish(attempt, record, None)
            raise
        del record["error"]
        record["status"] = response.status_code
        record["response_sha256"] = hashlib.sha256(response_body).hexdigest()
        self._evidence.finish(attempt, record, response_body)
        return response

    async def aclose(self) -> None:
        await self._inner.aclose()
