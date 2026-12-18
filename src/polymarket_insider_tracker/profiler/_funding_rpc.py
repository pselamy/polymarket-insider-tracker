"""Provider-safe Polygon log-scanning helpers for the funding tracer.

This module holds the low-level plumbing that turns a requested block range
into chunked ``eth_getLogs`` calls for
:mod:`polymarket_insider_tracker.profiler.funding`: the USDC contract and
Transfer-topic constants, the chunking/lookback defaults, the pruned-history
classifier, and :class:`TransferLogScanner`. It performs RPC I/O only through
the injected :class:`~polymarket_insider_tracker.profiler.chain.PolygonClient`
and holds no per-trace state of its own.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol, TypeGuard
from urllib.parse import urlparse

from eth_typing import HexStr
from web3 import AsyncWeb3
from web3.providers import AsyncHTTPProvider

from polymarket_insider_tracker.redaction import redact_exception_message
from polymarket_insider_tracker.rpc_rate_limit import warn_rpc_rate_limit

if TYPE_CHECKING:
    from polymarket_insider_tracker.profiler.rpc_handle import Web3Handle

logger = logging.getLogger(__name__)

# USDC contract addresses on Polygon
USDC_BRIDGED = "0x2791Bca1f2de4661ED88A30C99A7a9449Aa84174"
USDC_NATIVE = "0x3c499c542cEF5E3811e1192ce70d8cC03d5c3359"

# ERC20 Transfer event signature. ``HexBytes.hex()`` returns a *bare* hex
# string without the ``0x`` prefix; publicnode tolerates that, but stricter
# providers (e.g. drpc — which we use as the fallback) reject it with
# ``invalid argument 0: hex string without 0x prefix``. Always pass the
# 0x-prefixed form to ``eth_getLogs``.
TRANSFER_EVENT_SIGNATURE = AsyncWeb3.keccak(text="Transfer(address,address,uint256)")
TRANSFER_EVENT_TOPIC = HexStr("0x" + TRANSFER_EVENT_SIGNATURE.hex().removeprefix("0x"))

# eth_getLogs block-range chunking. Most public Polygon RPCs (publicnode, ankr,
# llamarpc) cap the range at 10_000 blocks per call; pick a window slightly
# under the cap so off-by-one differences between providers don't trip us up.
DEFAULT_CHUNK_SIZE_BLOCKS = 9_000
# Public nodes sometimes reject eth_getLogs whose toBlock is the just-read head.
_UNINDEXED_TIP_BLOCKS = 8
# Polygon block time is ~2.0s. publicnode (the most common free RPC) prunes
# log history aggressively — empirically only ~100k blocks (~55 hours) are
# served before requests start returning "History has been pruned". We default
# to 80k blocks (~44 hours), which is more than enough for fresh-wallet
# funding traces (those wallets are by definition new) and fits comfortably
# inside what most public providers retain.
DEFAULT_MAX_LOOKBACK_BLOCKS = 80_000

# Substrings that, when present in an RPC error, indicate the chunk we just
# asked for is outside the provider's archive horizon. Walking further back
# is futile, so we stop the trace early instead of hammering every chunk.
_PRUNED_HISTORY_MARKERS: tuple[str, ...] = (
    "history has been pruned",
    "missing trie node",
    "older than",
)


class TransferLogHost(Protocol):
    """The RPC surface a Transfer-log scan needs: one slot, then ``eth_getLogs``."""

    async def acquire_rate_limit(self) -> None:
        """Wait for a request slot. A dedicated logs host may no-op."""
        ...

    def select_web3(self) -> Web3Handle:
        """Return the handle that serves ``eth_getLogs`` for this scan."""
        ...


class FundingLogsHost:
    """Web3 host for Transfer ``eth_getLogs`` on one chosen endpoint."""

    def __init__(self, w3: Web3Handle, *, provider_label: str) -> None:
        self._w3 = w3
        self.provider_label = provider_label

    async def acquire_rate_limit(self) -> None:
        return None

    def select_web3(self) -> Web3Handle:
        return self._w3


def _rpc_host_label(url: str) -> str:
    host = urlparse(url).hostname
    return host or "funding"


def build_funding_logs_host(rpc_url: str) -> FundingLogsHost:
    """Build a logs-only host. Callers pass a non-Alchemy URL when one is configured."""
    handle: Web3Handle = AsyncWeb3(AsyncHTTPProvider(rpc_url))
    return FundingLogsHost(handle, provider_label=_rpc_host_label(rpc_url))


def _funding_provider_label(polygon_client: object) -> str:
    """Ops label for rate-limit lines (host when the lightweight funding host sets it)."""
    label = getattr(polygon_client, "provider_label", None)
    return label if isinstance(label, str) and label else "funding"


def _is_invalid_block_range(err: BaseException) -> bool:
    """True when a node rejects the tip block as not yet indexed for getLogs."""
    return "invalid block range" in str(err).lower()


def _transfer_query(to_address: str, token_address: str) -> tuple[str, list[HexStr | None]]:
    padded_to = HexStr("0x" + to_address.lower().replace("0x", "").zfill(64))
    topics: list[HexStr | None] = [TRANSFER_EVENT_TOPIC, None, padded_to]
    return AsyncWeb3.to_checksum_address(token_address), topics


def _outcome_from_fetch(
    fetched: _ChunkFetch, from_block: int, to_block: int
) -> TransferScanOutcome:
    if fetched.stop:
        return TransferScanOutcome([], True, from_block, to_block)
    if fetched.failed:
        return TransferScanOutcome([], False, from_block, to_block, incomplete=True)
    logs = [dict(log) for log in fetched.logs or []]
    end = to_block if fetched.covered_to is None else fetched.covered_to
    return TransferScanOutcome(logs, False, from_block, end)


def is_pruned_history_error(err: BaseException) -> bool:
    """Return True if the RPC error indicates pruned history.

    Public Polygon nodes only retain a recent slice of log history. When we
    walk back through that slice in chunks and hit the cutoff, every further
    chunk will fail with the same message — so we stop early instead of
    burning quota on guaranteed failures.
    """
    text = str(err).lower()
    return any(marker in text for marker in _PRUNED_HISTORY_MARKERS)


@dataclass(frozen=True)
class TransferLogFields:
    """The fields of an ERC-20 ``Transfer`` log the funding tracer reads, shape-checked."""

    from_topic: bytes
    to_topic: bytes
    amount: int
    block_number: int
    tx_hash: bytes


def _bytes_field(value: object, name: str) -> bytes:
    if not isinstance(value, bytes):
        raise ValueError(f"Transfer log {name} is not bytes")
    return value


def _is_entry_sequence(value: object) -> TypeGuard[Sequence[object]]:
    return isinstance(value, Sequence) and not isinstance(value, str | bytes)


def _address_topics(log: Mapping[str, object]) -> tuple[bytes, bytes]:
    topics = log.get("topics")
    if not _is_entry_sequence(topics) or len(topics) < 3:
        raise ValueError("Transfer log topics must hold the event, sender and recipient")
    return _bytes_field(topics[1], "sender topic"), _bytes_field(topics[2], "recipient topic")


def _block_number(log: Mapping[str, object]) -> int:
    block_number = log.get("blockNumber")
    if not isinstance(block_number, int):
        raise ValueError("Transfer log blockNumber is not an integer")
    return block_number


def parse_transfer_log(log: Mapping[str, object]) -> TransferLogFields:
    """Narrow one ``eth_getLogs`` entry to :class:`TransferLogFields`, rejecting bad shapes."""
    from_topic, to_topic = _address_topics(log)
    return TransferLogFields(
        from_topic=from_topic,
        to_topic=to_topic,
        amount=int(_bytes_field(log.get("data"), "data").hex(), 16),
        block_number=_block_number(log),
        tx_hash=_bytes_field(log.get("transactionHash"), "transactionHash"),
    )


@dataclass(frozen=True)
class TransferScanOutcome:
    """Logs plus walk honesty for genesis / empty-prefix proofs."""

    logs: list[dict[str, object]]
    pruned: bool
    start_block: int
    end_block: int
    incomplete: bool = False


@dataclass(frozen=True)
class _ChunkFetch:
    """One chunk: logs, a prune stop, or a hole that leaves the walk incomplete."""

    logs: Sequence[Mapping[str, object]] | None
    stop: bool = False
    failed: bool = False
    covered_to: int | None = None


class TransferLogScanner:
    """Walk ``eth_getLogs`` over a block range in provider-safe chunks."""

    def __init__(
        self,
        polygon_client: TransferLogHost,
        *,
        chunk_size_blocks: int = DEFAULT_CHUNK_SIZE_BLOCKS,
        max_lookback_blocks: int = DEFAULT_MAX_LOOKBACK_BLOCKS,
    ) -> None:
        self.polygon_client = polygon_client
        self._chunk_size_blocks = chunk_size_blocks
        self._max_lookback_blocks = max_lookback_blocks

    @property
    def max_lookback_blocks(self) -> int:
        return self._max_lookback_blocks

    @property
    def chunk_size_blocks(self) -> int:
        return self._chunk_size_blocks

    async def resolve_scan_bounds(
        self, from_block: int | str, to_block: int | str
    ) -> tuple[int, int]:
        """Resolve symbolic bounds the same way a multi-chunk scan does."""
        return await self._resolve_block_range(from_block, to_block)

    async def get_transfer_logs(
        self,
        to_address: str,
        token_address: str,
        limit: int = 10,
        from_block: int | str = 0,
        to_block: int | str = "latest",
    ) -> list[dict[str, object]]:
        """Get ERC20 Transfer event logs (oldest first, capped at ``limit``)."""
        return (
            await self.scan_transfer_logs(
                to_address,
                token_address,
                limit=limit,
                from_block=from_block,
                to_block=to_block,
            )
        ).logs

    async def scan_transfer_logs(
        self,
        to_address: str,
        token_address: str,
        limit: int = 10,
        from_block: int | str = 0,
        to_block: int | str = "latest",
    ) -> TransferScanOutcome:
        """Chunked oldest-first Transfer walk with prune / covered-range metadata.

        Public Polygon RPCs cap ``eth_getLogs`` at ~10_000 blocks per call.
        ``from_block=0`` rewrites to ``latest - max_lookback_blocks``. Pruned
        history short-circuits the walk (``pruned=True``).
        """
        contract_address, topics = _transfer_query(to_address, token_address)
        start_block, end_block = await self._resolve_block_range(from_block, to_block)
        if start_block > end_block:
            return TransferScanOutcome([], False, start_block, end_block)
        logs, pruned, incomplete, covered_end = await self._scan_log_chunks(
            contract_address, topics, start_block, end_block, to_address, limit
        )
        return TransferScanOutcome(logs, pruned, start_block, covered_end, incomplete=incomplete)

    async def fetch_chunk_logs(
        self,
        to_address: str,
        token_address: str,
        from_block: int,
        to_block: int,
        *,
        at_head: bool,
    ) -> TransferScanOutcome:
        """One ``eth_getLogs`` chunk. A head chunk retries an unindexed tip."""
        contract_address, topics = _transfer_query(to_address, token_address)
        fetched = await self._fetch_chunk_with_handling(
            contract_address,
            topics,
            from_block,
            to_block,
            to_address,
            at_head=at_head,
        )
        return _outcome_from_fetch(fetched, from_block, to_block)

    async def _fetch_chunk_with_handling(
        self,
        contract_address: str,
        topics: list[HexStr | None],
        chunk_start: int,
        chunk_end: int,
        to_address: str,
        *,
        at_head: bool,
    ) -> _ChunkFetch:
        """Fetch logs for a chunk. A non-prune error is a hole, not an empty window."""
        try:
            logs = await self._fetch_logs_chunk(
                contract_address=contract_address,
                topics=topics,
                from_block=chunk_start,
                to_block=chunk_end,
            )
            return _ChunkFetch(logs)
        except Exception as exc:
            return await self._failed_chunk(
                exc,
                contract_address,
                topics,
                chunk_start,
                chunk_end,
                to_address,
                at_head=at_head,
            )

    async def _failed_chunk(
        self,
        exc: Exception,
        contract_address: str,
        topics: list[HexStr | None],
        chunk_start: int,
        chunk_end: int,
        to_address: str,
        *,
        at_head: bool,
    ) -> _ChunkFetch:
        if is_pruned_history_error(exc):
            logger.info(
                "eth_getLogs chunk %d-%d outside archive horizon for %s; stopping trace",
                chunk_start,
                chunk_end,
                to_address,
            )
            return _ChunkFetch(None, stop=True)
        recovered = await self._retry_unindexed_head(
            exc,
            contract_address,
            topics,
            chunk_start,
            chunk_end,
            at_head=at_head,
        )
        if recovered is not None:
            return recovered
        self._warn_chunk_failure(exc, chunk_start, chunk_end, to_address)
        return _ChunkFetch(None, failed=True)

    async def _retry_unindexed_head(
        self,
        exc: Exception,
        contract_address: str,
        topics: list[HexStr | None],
        chunk_start: int,
        chunk_end: int,
        *,
        at_head: bool,
    ) -> _ChunkFetch | None:
        """Retry a head chunk whose toBlock the node has not indexed yet."""
        if not at_head or not _is_invalid_block_range(exc):
            return None
        same = await self._refetch_logs(contract_address, topics, chunk_start, chunk_end)
        if same is not None:
            return _ChunkFetch(same)
        shortened = chunk_end - _UNINDEXED_TIP_BLOCKS
        if shortened < chunk_start:
            return None
        logs = await self._refetch_logs(contract_address, topics, chunk_start, shortened)
        if logs is None:
            return None
        return _ChunkFetch(logs, covered_to=shortened)

    async def _refetch_logs(
        self,
        contract_address: str,
        topics: list[HexStr | None],
        chunk_start: int,
        chunk_end: int,
    ) -> list[Mapping[str, object]] | None:
        try:
            return await self._fetch_logs_chunk(
                contract_address=contract_address,
                topics=topics,
                from_block=chunk_start,
                to_block=chunk_end,
            )
        except Exception:
            return None

    def _warn_chunk_failure(
        self, exc: Exception, chunk_start: int, chunk_end: int, to_address: str
    ) -> None:
        provider = _funding_provider_label(self.polygon_client)
        if warn_rpc_rate_limit(provider=provider, method="eth_getLogs", exc=exc):
            return
        logger.warning(
            "eth_getLogs chunk %d-%d failed for %s: %s",
            chunk_start,
            chunk_end,
            to_address,
            redact_exception_message(exc),
        )

    def _append_chunk_logs(
        self,
        results: list[dict[str, object]],
        chunk_logs: Sequence[Mapping[str, object]] | None,
        limit: int,
    ) -> bool:
        if not chunk_logs:
            return False
        for log in chunk_logs:
            results.append(dict(log))
            if len(results) >= limit:
                return True
        return False

    async def _scan_log_chunks(
        self,
        contract_address: str,
        topics: list[HexStr | None],
        start_block: int,
        end_block: int,
        to_address: str,
        limit: int,
    ) -> tuple[list[dict[str, object]], bool, bool, int]:
        results: list[dict[str, object]] = []
        chunk_size = max(1, self._chunk_size_blocks)
        chunk_start = start_block
        pruned = False
        incomplete = False
        covered_end = end_block

        while chunk_start <= end_block:
            chunk_start, pruned, incomplete, covered_end, done = await self._walk_one_chunk(
                results,
                contract_address,
                topics,
                chunk_start,
                end_block,
                to_address,
                limit,
                chunk_size,
                pruned,
                incomplete,
                covered_end,
            )
            if done:
                break

        return results, pruned, incomplete, covered_end

    async def _walk_one_chunk(
        self,
        results: list[dict[str, object]],
        contract_address: str,
        topics: list[HexStr | None],
        chunk_start: int,
        end_block: int,
        to_address: str,
        limit: int,
        chunk_size: int,
        pruned: bool,
        incomplete: bool,
        covered_end: int,
    ) -> tuple[int, bool, bool, int, bool]:
        chunk_end = min(chunk_start + chunk_size - 1, end_block)
        fetched = await self._fetch_chunk_with_handling(
            contract_address,
            topics,
            chunk_start,
            chunk_end,
            to_address,
            at_head=chunk_end == end_block,
        )
        chunk_pruned, chunk_incomplete, done = self._absorb_chunk(results, fetched, limit)
        if fetched.covered_to is not None:
            covered_end = fetched.covered_to
        return (
            chunk_end + 1,
            pruned or chunk_pruned,
            incomplete or chunk_incomplete,
            covered_end,
            done,
        )

    def _absorb_chunk(
        self,
        results: list[dict[str, object]],
        fetched: _ChunkFetch,
        limit: int,
    ) -> tuple[bool, bool, bool]:
        """Return (pruned, incomplete, stop_walk) for one fetched chunk."""
        if fetched.stop:
            return True, False, True
        if fetched.failed:
            return False, True, False
        return False, False, self._append_chunk_logs(results, fetched.logs, limit)

    async def _resolve_block_range(
        self,
        from_block: int | str,
        to_block: int | str,
    ) -> tuple[int, int]:
        """Resolve symbolic block params to concrete numeric bounds.

        ``from_block=0`` (the historical default) is rewritten to
        ``latest - max_lookback_blocks`` so we don't try to scan all of Polygon.
        """
        w3 = self._select_w3()

        if isinstance(to_block, str):
            await self.polygon_client.acquire_rate_limit()
            head = int(await w3.eth.block_number)
            end = head
        else:
            end = int(to_block)

        if isinstance(from_block, str):
            # Treat any symbolic from-block (e.g. "earliest") as "go back
            # max_lookback_blocks from end"; that's what callers actually want.
            start = max(0, end - self._max_lookback_blocks)
        elif from_block == 0:
            start = max(0, end - self._max_lookback_blocks)
        else:
            start = int(from_block)

        return start, end

    async def _fetch_logs_chunk(
        self,
        contract_address: str,
        topics: list[HexStr | None],
        from_block: int,
        to_block: int,
    ) -> list[Mapping[str, object]]:
        """Issue a single bounded ``eth_getLogs`` call."""
        await self.polygon_client.acquire_rate_limit()
        w3 = self._select_w3()
        # Note: web3 typing is overly restrictive for block params
        return list(
            await w3.eth.get_logs(
                {
                    "address": AsyncWeb3.to_checksum_address(contract_address),
                    "topics": topics,
                    "fromBlock": from_block,
                    "toBlock": to_block,
                }
            )
        )

    def _select_w3(self) -> Web3Handle:
        """Pick primary or fallback web3 instance based on health."""
        return self.polygon_client.select_web3()
