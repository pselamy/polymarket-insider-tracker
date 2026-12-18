"""Byte-exact, append-only HTTP evidence for T027 requests."""

from __future__ import annotations

import gzip
import hashlib
import json
import sqlite3
import time
import zlib
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path

import httpx

from scripts.spec004_evidence import t027_guard
from scripts.spec004_evidence.t027_budget import LEDGER, RequestBudget

INDEX = "requests.jsonl"
BODIES = "bodies"
REQUIRED_FIELDS = frozenset(
    {
        "started_utc",
        "started_monotonic",
        "ended_utc",
        "ended_monotonic",
        "method",
        "url",
        "query",
        "phase",
        "attempt",
        "outcome",
        "error",
        "body_length",
        "body_sha256",
        "content_encoding",
        "content_type",
    }
)


def utc_now() -> str:
    return datetime.now(UTC).isoformat()


def verify_index(directory: Path) -> list[str]:
    """Return discrepancies between retained records, bodies, and the physical-attempt ledger."""
    errors, counts = read_index(directory)
    try:
        with sqlite3.connect(f"file:{directory / LEDGER}?mode=ro", uri=True) as db:
            ledger = dict(db.execute("SELECT phase, COUNT(*) FROM attempts GROUP BY phase"))
    except sqlite3.Error as exc:
        return [*errors, f"unreadable ledger: {exc}"]
    if missing_index_with_evidence(directory):
        errors.append("missing or empty request index with retained evidence")
    errors.extend(count_discrepancies(counts, ledger))
    return errors


def missing_index_with_evidence(directory: Path) -> bool:
    index = directory / INDEX
    if index.is_file() and index.stat().st_size:
        return False
    bodies = directory / BODIES
    trades = directory / "trades.jsonl"
    return bool(
        (bodies.is_dir() and any(bodies.iterdir()))
        or (trades.is_file() and trades.stat().st_size > 0)
        or any(history_evidence(path) for path in directory.glob("*.jsonl") if path != index)
    )


def history_record(line: str) -> bool:
    try:
        value = json.loads(line)
    except ValueError:
        return False
    return isinstance(value, dict) and {"requested_at", "params", "read"} <= value.keys()


def history_evidence(path: Path) -> bool:
    with path.open(encoding="utf-8") as source:
        return any(history_record(line) for line in source)


def count_discrepancies(counts: Counter[str], ledger: dict[str, int]) -> list[str]:
    return [
        f"{phase}: {counts[phase]} records, {ledger.get(phase, 0)} ledger entries"
        for phase in set(ledger) | {"capture", "read1", "read2"}
        if counts[phase] != ledger.get(phase, 0)
    ]


def read_index(directory: Path) -> tuple[list[str], Counter[str]]:
    errors: list[str] = []
    counts: Counter[str] = Counter()
    index = directory / INDEX
    if not index.exists():
        return errors, counts
    for number, line in enumerate(index.read_text().splitlines(), 1):
        try:
            verify_record(directory, json.loads(line), counts)
        except (ValueError, KeyError, TypeError, OSError) as exc:
            errors.append(f"record {number}: {exc}")
    return errors, counts


def verify_record(directory: Path, record: dict[str, object], counts: Counter[str]) -> None:
    if not record.keys() >= REQUIRED_FIELDS:
        raise ValueError("missing request fields")
    phase = record["phase"]
    if phase not in ("capture", "read1", "read2"):
        raise ValueError("invalid phase")
    if record["outcome"] != "refused before send":
        counts[str(phase)] += 1
    verify_body(directory, record)


def verify_body(directory: Path, record: dict[str, object]) -> None:
    digest = record["body_sha256"]
    if digest is None:
        verify_absent_body(record)
        return
    digest = body_digest(digest)
    body = (directory / BODIES / digest).read_bytes()
    if hashlib.sha256(body).hexdigest() != digest or len(body) != record["body_length"]:
        raise ValueError("body hash or length mismatch")


def verify_absent_body(record: dict[str, object]) -> None:
    if record["body_length"] is not None or isinstance(record["outcome"], int):
        raise ValueError("missing body")


def body_digest(value: object) -> str:
    if not isinstance(value, str) or len(value) != 64 or not set(value) <= set("0123456789abcdef"):
        raise ValueError("invalid body hash")
    return value


def decode_coding(raw: bytes, coding: str) -> bytes:
    if coding == "identity":
        return raw
    if coding == "gzip":
        return gzip.decompress(raw)
    if coding == "deflate":
        return zlib.decompress(raw)
    raise ValueError(f"unsupported content encoding: {coding}")


def decode_body(raw: bytes, encoding: str | None) -> bytes:
    """Decode the recorded HTTP content codings in reverse application order."""
    codings = [] if encoding is None else encoding.lower().split(",")
    for coding in reversed(codings):
        raw = decode_coding(raw, coding.strip())
    return raw


def retain_body(path: Path, raw: bytes) -> None:
    try:
        with path.open("xb") as handle:
            handle.write(raw)
            handle.flush()
    except FileExistsError:
        if path.read_bytes() != raw:
            raise OSError("existing body differs from its hash") from None


async def raw_body(response: httpx.Response) -> bytes:
    if response.is_stream_consumed:
        if "content-encoding" in response.headers:
            raise ValueError("buffered encoded body cannot be retained byte-exactly")
        return response.content
    return b"".join([chunk async for chunk in response.aiter_raw()])


def redact_refused_query(record: dict[str, object], request: httpx.Request) -> None:
    if set(request.url.params.keys()) <= t027_guard.ALLOWED_PARAMETERS:
        return
    record["query"] = [
        (key, value if key in t027_guard.ALLOWED_PARAMETERS else "[redacted]")
        for key, value in request.url.params.multi_items()
    ]
    record["query_string"] = "[redacted]"


class ReceiptTransport(httpx.AsyncBaseTransport):
    """Apply the existing guard and ledger before sending and retain each outcome."""

    def __init__(self, inner: httpx.AsyncBaseTransport, directory: Path, budget: RequestBudget):
        self.inner = inner
        self.directory = directory
        self.budget = budget
        self.failed = False
        self.number = 0
        index = directory / INDEX
        if index.exists():
            self.number = sum(1 for _ in index.open())
        if verify_index(directory):
            raise RuntimeError("T027 request evidence does not match ledger")
        (directory / BODIES).mkdir(parents=True, exist_ok=True)

    def append(self, record: dict[str, object]) -> None:
        try:
            with (self.directory / INDEX).open("a", encoding="utf-8") as handle:
                handle.write(json.dumps(record, sort_keys=True) + "\n")
                handle.flush()
        except OSError:
            self.failed = True
            raise

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        if self.failed:
            raise RuntimeError("T027 evidence retention failed")
        self.number += 1
        record: dict[str, object] = {
            "started_utc": utc_now(),
            "started_monotonic": time.monotonic(),
            "method": request.method,
            "url": str(request.url.copy_with(username="", password="", query=None)),
            "query": list(request.url.params.multi_items()),
            "query_string": request.url.query.decode("ascii"),
            "phase": self.budget.phase,
            "attempt": self.number,
            "body_length": None,
            "body_sha256": None,
            "content_encoding": None,
            "content_type": None,
        }
        try:
            await t027_guard.allow_request(request)
            await self.budget(request)
        except Exception as exc:
            redact_refused_query(record, request)
            self.finish(record, "refused before send", type(exc).__name__)
            raise
        try:
            response = await self.inner.handle_async_request(request)
            record["content_encoding"] = response.headers.get("content-encoding")
            record["content_type"] = response.headers.get("content-type")
            raw = await self.read_body(response)
            await response.aclose()
        except BaseException as exc:
            self.finish(record, type(exc).__name__, type(exc).__name__)
            raise
        try:
            digest = hashlib.sha256(raw).hexdigest()
            retain_body(self.directory / BODIES / digest, raw)
            record.update(body_length=len(raw), body_sha256=digest)
            self.finish(record, response.status_code, None)
        except OSError:
            self.failed = True
            raise
        return httpx.Response(
            response.status_code,
            headers=response.headers,
            stream=httpx.ByteStream(raw),
            extensions=response.extensions,
            request=request,
        )

    async def read_body(self, response: httpx.Response) -> bytes:
        try:
            return await raw_body(response)
        except ValueError:
            self.failed = True
            raise

    def finish(self, record: dict[str, object], outcome: object, error: str | None) -> None:
        record.update(
            ended_utc=utc_now(), ended_monotonic=time.monotonic(), outcome=outcome, error=error
        )
        self.append(record)

    async def aclose(self) -> None:
        await self.inner.aclose()


class ClientTransport(httpx.AsyncBaseTransport):
    """Send through the supplied client, including an offline client's fake transport."""

    def __init__(self, client: httpx.AsyncClient) -> None:
        self.client = client

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        return await self.client.send(request, stream=True, auth=None, follow_redirects=False)

    async def aclose(self) -> None:
        await self.client.aclose()


def recording_client(
    client: httpx.AsyncClient, directory: Path, budget: RequestBudget
) -> httpx.AsyncClient:
    """Wrap an existing client without reaching into HTTPX internals."""
    return httpx.AsyncClient(transport=ReceiptTransport(ClientTransport(client), directory, budget))
