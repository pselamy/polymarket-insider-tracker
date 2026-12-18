"""Funding chain tracer for wallet analysis.

This module provides the FundingTracer class for tracing the funding chain
of wallets to identify where their USDC/MATIC originated from.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from typing import TYPE_CHECKING

from polymarket_insider_tracker.profiler.entities import EntityRegistry
from polymarket_insider_tracker.profiler.models import FundingChain, FundingTransfer
from polymarket_insider_tracker.profiler.rpc_handle import block_timestamp
from polymarket_insider_tracker.redaction import redact_exception_message

from ._funding_rpc import (
    DEFAULT_CHUNK_SIZE_BLOCKS as DEFAULT_CHUNK_SIZE_BLOCKS,
)
from ._funding_rpc import (
    DEFAULT_MAX_LOOKBACK_BLOCKS as DEFAULT_MAX_LOOKBACK_BLOCKS,
)
from ._funding_rpc import (
    TRANSFER_EVENT_SIGNATURE as TRANSFER_EVENT_SIGNATURE,
)
from ._funding_rpc import (
    TRANSFER_EVENT_TOPIC as TRANSFER_EVENT_TOPIC,
)
from ._funding_rpc import (
    USDC_BRIDGED as USDC_BRIDGED,
)
from ._funding_rpc import (
    USDC_NATIVE as USDC_NATIVE,
)
from ._funding_rpc import (
    TransferLogHost,
    TransferLogScanner,
    TransferScanOutcome,
    parse_transfer_log,
)
from ._funding_rpc import (
    is_pruned_history_error as _is_pruned_history_error,
)

if TYPE_CHECKING:
    from collections.abc import Mapping

    from polymarket_insider_tracker.profiler.chain import PolygonClient

logger = logging.getLogger(__name__)

_INCOMPLETE_ORIGIN = "incomplete"
_INCOMPLETE_TRACE_SCORE = 0.5


@dataclass(frozen=True)
class _Hop:
    """One funding hop, including a scan that failed before a transfer could be proven."""

    transfer: FundingTransfer | None
    origin_address: str
    origin_type: str
    stop: bool
    incomplete: bool = False


def _apply_hop(chain: list[FundingTransfer], step: _Hop) -> tuple[str, str, str] | None:
    """Append a proven transfer. ``None`` ends the walk (miss, hole, or terminal)."""
    transfer = step.transfer
    if step.incomplete or transfer is None:
        return None
    chain.append(transfer)
    if step.stop:
        return None
    return transfer.from_address, step.origin_address, step.origin_type


@dataclass(frozen=True)
class _UsdcHit:
    """The earliest USDC transfer, or a flag that the scan could not prove the window."""

    transfer: FundingTransfer | None = None
    incomplete: bool = False


# Compatibility: keep the historical ``funding.<name>`` module identity so
# existing import paths, qualnames and pickle references keep resolving.
_is_pruned_history_error.__module__ = __name__
_is_pruned_history_error.__qualname__ = "_is_pruned_history_error"


class FundingTracer:
    """Traces funding chains to identify wallet funding sources.

    The tracer follows USDC transfers backwards from a target wallet
    to find where the funds originated, stopping at known entities
    (CEX hot wallets, bridges) or reaching the maximum hop count.

    Attributes:
        polygon_client: Client for Polygon blockchain queries.
        entity_registry: Registry of known blockchain entities.
        max_hops: Maximum number of hops to trace (default 3).
    """

    def __init__(
        self,
        polygon_client: PolygonClient,
        entity_registry: EntityRegistry | None = None,
        *,
        max_hops: int = 3,
        usdc_addresses: list[str] | None = None,
        chunk_size_blocks: int = DEFAULT_CHUNK_SIZE_BLOCKS,
        max_lookback_blocks: int = DEFAULT_MAX_LOOKBACK_BLOCKS,
        logs_client: TransferLogHost | None = None,
    ) -> None:
        """Initialize the funding tracer.

        Args:
            polygon_client: Polygon blockchain client for block timestamps and
                other non-log calls. Receipts, nonce, and balances stay here.
            entity_registry: Registry for entity classification. Creates default if None.
            max_hops: Maximum hops to trace back (default 3).
            usdc_addresses: USDC contract addresses to track. Uses defaults if None.
            chunk_size_blocks: Block window size per eth_getLogs call. Public
                Polygon RPCs cap at 10_000 blocks; default leaves a safety margin.
            max_lookback_blocks: How far back to scan when caller passes
                ``from_block=0``. Default ~44 hours at 2s block time, which
                fits inside the pruned-history horizon of most public RPCs.
            logs_client: Host for Transfer ``eth_getLogs``. When omitted, log
                scans use ``polygon_client``.
        """
        self.polygon_client = polygon_client
        self.entity_registry = entity_registry or EntityRegistry()
        self.max_hops = max_hops
        self._usdc_addresses = [
            addr.lower() for addr in (usdc_addresses or [USDC_BRIDGED, USDC_NATIVE])
        ]
        self._log_scanner = TransferLogScanner(
            logs_client or polygon_client,
            chunk_size_blocks=chunk_size_blocks,
            max_lookback_blocks=max_lookback_blocks,
        )

    @property
    def log_provider_label(self) -> str:
        """Host label for the Transfer-log scans, or ``funding`` when they share the main client."""
        label = getattr(self._log_scanner.polygon_client, "provider_label", None)
        if isinstance(label, str) and label:
            return label
        return "funding"

    def _terminal_origin(self, address: str) -> str | None:
        if not self.entity_registry.is_terminal(address):
            return None
        return self.entity_registry.classify(address).value

    async def _execute_trace_hop(
        self, current_address: str, hop: int, current_origin_type: str
    ) -> _Hop:
        """One hop: a terminal stop, a proven transfer, a proven miss, or an incomplete scan."""
        terminal = self._terminal_origin(current_address)
        if terminal is not None:
            logger.debug("Trace terminated at known entity: %s (%s)", current_address, terminal)
            return _Hop(None, current_address, terminal, True)
        found = await self._lookup_first_usdc(current_address)
        if found.incomplete or found.transfer is None:
            logger.debug("No USDC transfer found for %s at hop %d", current_address, hop)
            return _Hop(None, current_address, current_origin_type, True, found.incomplete)
        return self._hop_after_transfer(found.transfer, current_origin_type)

    def _hop_after_transfer(self, transfer: FundingTransfer, current_origin_type: str) -> _Hop:
        origin_address = transfer.from_address
        terminal = self._terminal_origin(origin_address)
        if terminal is not None:
            logger.debug("Trace found terminal entity: %s (%s)", origin_address, terminal)
            return _Hop(transfer, origin_address, terminal, True)
        return _Hop(transfer, origin_address, current_origin_type, False)

    async def _trace_loop(
        self, start_address: str, max_hops: int
    ) -> tuple[list[FundingTransfer], str, str, bool]:
        chain: list[FundingTransfer] = []
        current = start_address
        origin = start_address
        origin_type = "unknown"
        for hop in range(max_hops):
            step = await self._execute_trace_hop(current, hop, origin_type)
            nxt = _apply_hop(chain, step)
            if nxt is None:
                return chain, step.origin_address, step.origin_type, step.incomplete
            current, origin, origin_type = nxt
        return chain, origin, origin_type, False

    async def trace(
        self,
        address: str,
        max_hops: int | None = None,
    ) -> FundingChain:
        """Trace the funding chain for a wallet.

        Follows the first USDC transfer into the wallet, then recursively
        traces the source wallet until reaching a known entity or max hops.

        Args:
            address: Target wallet address to trace.
            max_hops: Override default max_hops for this trace.

        Returns:
            FundingChain with the complete trace result.
        """
        effective_max_hops = max_hops if max_hops is not None else self.max_hops
        normalized_address = address.lower()
        chain, origin_address, origin_type, incomplete = await self._trace_loop(
            normalized_address, effective_max_hops
        )
        if incomplete:
            origin_type = _INCOMPLETE_ORIGIN
            logger.info(
                "funding_trace_incomplete address=%s hops=%d",
                normalized_address,
                len(chain),
            )

        return FundingChain(
            target_address=normalized_address,
            chain=chain,
            origin_address=origin_address,
            origin_type=origin_type,
            hop_count=len(chain),
            traced_at=datetime.now(UTC),
            scan_incomplete=incomplete,
        )

    async def get_first_usdc_transfer(
        self,
        address: str,
    ) -> FundingTransfer | None:
        """Get the first USDC transfer into a wallet.

        Queries the blockchain for ERC20 Transfer events to the target
        address for known USDC contracts.

        Args:
            address: Target wallet address.

        Returns:
            First FundingTransfer if found, None otherwise.
        """
        return (await self._lookup_first_usdc(address)).transfer

    async def _lookup_first_usdc(self, address: str) -> _UsdcHit:
        normalized = address.lower()
        for token in self._usdc_addresses:
            hit = await self._lookup_token(normalized, token)
            if hit.incomplete or hit.transfer is not None:
                return hit
        return _UsdcHit()

    async def _lookup_token(self, to_address: str, token_address: str) -> _UsdcHit:
        outcome = await self._scan_token(to_address, token_address)
        if outcome is None or outcome.incomplete:
            return _UsdcHit(incomplete=True)
        if not outcome.logs:
            return _UsdcHit()
        transfer = await self._log_to_funding_transfer(outcome.logs[0], token_address)
        return _UsdcHit(transfer=transfer)

    async def _scan_token(self, to_address: str, token_address: str) -> TransferScanOutcome | None:
        try:
            return await self._log_scanner.scan_transfer_logs(
                to_address=to_address,
                token_address=token_address,
                limit=1,
            )
        except Exception as e:
            logger.warning(
                "Failed to get transfer logs for %s: %s",
                to_address,
                redact_exception_message(e),
            )
            return None

    async def _get_transfer_logs(
        self,
        to_address: str,
        token_address: str,
        limit: int = 10,
        from_block: int | str = 0,
        to_block: int | str = "latest",
    ) -> list[dict[str, object]]:
        """Get ERC20 Transfer event logs.

        Delegates to the shared provider-safe chunk walker; see
        :class:`polymarket_insider_tracker.profiler._funding_rpc.TransferLogScanner`.

        Args:
            to_address: Filter by recipient address.
            token_address: ERC20 token contract address.
            limit: Maximum logs to return.
            from_block: Starting block number (0 means
                ``latest - max_lookback_blocks``).
            to_block: Ending block number ("latest" resolves to current head).

        Returns:
            List of log dictionaries, oldest first, capped at ``limit``.
        """
        return await self._log_scanner.get_transfer_logs(
            to_address=to_address,
            token_address=token_address,
            limit=limit,
            from_block=from_block,
            to_block=to_block,
        )

    async def _log_to_funding_transfer(
        self,
        log: Mapping[str, object],
        token_address: str,
    ) -> FundingTransfer:
        """Convert a log entry to a FundingTransfer.

        Args:
            log: Log dictionary from get_logs.
            token_address: Token contract address.

        Returns:
            FundingTransfer object.
        """
        fields = parse_transfer_log(log)
        # Addresses are the low 20 bytes of the 32-byte padded topics
        from_address = "0x" + fields.from_topic.hex()[-40:]
        to_address = "0x" + fields.to_topic.hex()[-40:]

        block_number = fields.block_number
        try:
            block = await self.polygon_client.get_block(block_number)
            timestamp = datetime.fromtimestamp(block_timestamp(block), tz=UTC)
        except Exception:
            timestamp = datetime.now(UTC)

        # Determine token symbol
        token = "USDC" if token_address.lower() in self._usdc_addresses else "OTHER"

        return FundingTransfer(
            from_address=from_address.lower(),
            to_address=to_address.lower(),
            amount=Decimal(fields.amount),
            token=token,
            tx_hash=fields.tx_hash.hex(),
            block_number=block_number,
            timestamp=timestamp,
        )

    async def get_funding_chains_batch(
        self,
        addresses: list[str],
        max_hops: int | None = None,
    ) -> dict[str, FundingChain]:
        """Trace funding chains for multiple addresses concurrently.

        Args:
            addresses: List of wallet addresses to trace.
            max_hops: Override default max_hops for all traces.

        Returns:
            Dictionary mapping address to FundingChain.
        """
        tasks = [self.trace(addr, max_hops=max_hops) for addr in addresses]
        results = await asyncio.gather(*tasks, return_exceptions=True)

        chains: dict[str, FundingChain] = {}
        for addr, result in zip(addresses, results, strict=True):
            if isinstance(result, BaseException):
                logger.warning("Failed to trace %s: %s", addr, redact_exception_message(result))
                chains[addr.lower()] = FundingChain(
                    target_address=addr.lower(),
                    origin_type="error",
                )
            else:
                chains[addr.lower()] = result

        return chains

    def get_suspiciousness_score(self, chain: FundingChain) -> float:
        """Calculate a suspiciousness score based on funding chain.

        Higher scores indicate more suspicious funding patterns:
        - CEX origin: Lower suspicion (0.0-0.2)
        - Bridge origin: Low suspicion (0.2-0.4)
        - Unknown origin with few hops: High suspicion (0.8-1.0)
        - Unknown origin with many hops: Medium suspicion (0.5-0.8)

        Args:
            chain: Funding chain to score.

        Returns:
            Suspiciousness score from 0.0 to 1.0.
        """
        if chain.scan_incomplete:
            return _INCOMPLETE_TRACE_SCORE

        if chain.is_cex_origin:
            # CEX origin is least suspicious
            return 0.1

        if chain.is_bridge_origin:
            # Bridge origin is slightly more suspicious
            return 0.3

        # Unknown origin
        if chain.hop_count == 0:
            # No transfers found - very suspicious (possible contract or new wallet)
            return 1.0

        if chain.hop_count >= self.max_hops:
            # Max hops reached without finding known entity
            # More hops = more obfuscation = more suspicious
            return 0.7

        # Some hops but didn't reach max - moderately suspicious
        return 0.5 + (0.3 * (1 - chain.hop_count / self.max_hops))
