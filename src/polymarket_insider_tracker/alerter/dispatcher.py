"""Alert dispatcher for multi-channel delivery."""

from __future__ import annotations

import asyncio
import logging
from abc import abstractmethod
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Protocol

from polymarket_insider_tracker.ingestor.volume_observation import JsonValue
from polymarket_insider_tracker.redaction import redact_exception_message

if TYPE_CHECKING:
    from polymarket_insider_tracker.alerter.history import AlertHistory
    from polymarket_insider_tracker.alerter.models import FormattedAlert
    from polymarket_insider_tracker.detector.models import RiskAssessment

logger = logging.getLogger(__name__)

# Channel statuses that are confirmed non-deliveries versus unknown outcomes. A suppressed
# unknown ("ambiguous_timeout") is not a confirmed delivery and must never count as success.
CONFIRMED_FAILURE_STATUSES = ("failed", "circuit_open")
UNKNOWN_OUTCOME_STATUSES = ("ambiguous", "ambiguous_timeout")

# Tri-state result of trying to acquire the per-identity in-flight delivery claim.
CLAIM_ACQUIRED = "acquired"
CLAIM_SUPPRESSED = "suppressed"
CLAIM_UNVERIFIED = "unverified"

# The claim lease and the logical deadline on a single channel send. At the
# deadline a send is classified ambiguous regardless of any later return; a send
# that resists cancellation is handed to a background guard that renews the claim
# until the send truly terminates, so no in-flight send ever outlives its claim and
# two concurrent dispatches of one delivery identity can never both be sending.
DEFAULT_CLAIM_TTL_SECONDS = 60
DEFAULT_SEND_DEADLINE_SECONDS = 45.0
# A guarded claim is renewed well inside its lease; the floor keeps scaled-down
# test leases renewable without busy-looping.
MIN_CLAIM_RENEWAL_INTERVAL_SECONDS = 0.05


# After the initial half-open attempts fail, retry at a bounded slower cadence.
DEFAULT_EXTENDED_RECOVERY_MULTIPLIER = 5


def _resolve_extended_recovery_timeout(
    recovery_timeout_seconds: int,
    extended_recovery_timeout_seconds: int | None,
) -> int:
    if extended_recovery_timeout_seconds is None:
        return recovery_timeout_seconds * DEFAULT_EXTENDED_RECOVERY_MULTIPLIER
    return max(recovery_timeout_seconds, extended_recovery_timeout_seconds)


class AlertChannel(Protocol):
    """Protocol for alert delivery channels."""

    name: str

    @abstractmethod
    async def send(self, alert: FormattedAlert) -> bool:
        """Send alert to channel.

        Returns True on confirmed success and False on confirmed failure. Raises
        TimeoutError when the outcome is ambiguous (the payload may have been accepted
        before the timeout); the dispatcher then applies the ambiguity window.
        """


@dataclass
class CircuitBreakerState:
    """State for circuit breaker pattern.

    Tracks failures and manages open/closed state for a channel.
    """

    failure_count: int = 0
    last_failure_time: datetime | None = None
    is_open: bool = False
    half_open_attempts: int = 0


@dataclass
class DispatchResult:
    """Result of dispatching an alert to all channels."""

    success_count: int
    failure_count: int
    channel_results: dict[str, bool] = field(default_factory=dict[str, bool])
    channel_statuses: dict[str, str] = field(default_factory=dict[str, str])
    disposition: str = "delivered"
    dry_run: bool = False
    timestamp: datetime = field(default_factory=lambda: datetime.now(UTC))

    @property
    def all_succeeded(self) -> bool:
        """Return True if all channels succeeded."""
        return self.failure_count == 0 and self.success_count > 0


class AlertDispatcher:
    """Dispatcher for sending alerts to multiple channels.

    Manages concurrent delivery to all configured channels with
    circuit breaker protection for failing channels.
    """

    def __init__(
        self,
        channels: list[AlertChannel],
        *,
        history: AlertHistory | None = None,
        dry_run: bool = False,
        failure_threshold: int = 5,
        recovery_timeout_seconds: int = 60,
        half_open_max_attempts: int = 3,
        extended_recovery_timeout_seconds: int | None = None,
        claim_ttl_seconds: int = DEFAULT_CLAIM_TTL_SECONDS,
        send_deadline_seconds: float = DEFAULT_SEND_DEADLINE_SECONDS,
    ) -> None:
        """Initialize the dispatcher.

        Args:
            channels: List of alert channels to dispatch to.
            history: Optional alert history tracker for channel-scoped deduplication.
            dry_run: If True, do not send network requests or write deduplication state.
            failure_threshold: Number of consecutive failures before opening circuit.
            recovery_timeout_seconds: Time to wait before initial half-open attempts.
            half_open_max_attempts: Number of fast half-open attempts before extended backoff.
            extended_recovery_timeout_seconds: Cooldown before the next qualifying alert may probe
                recovery once initial half-open attempts fail. Defaults to five times
                ``recovery_timeout_seconds``.
            claim_ttl_seconds: Lease on the per-identity in-flight claim and the
                ambiguity suppression window.
            send_deadline_seconds: Logical bound on one channel send; it must stay
                below the claim lease. At the deadline the outcome is ambiguous
                regardless of any late return, and a send that suppresses
                cancellation keeps its claim renewed until it truly terminates.

        Raises:
            ValueError: If ``send_deadline_seconds`` does not leave the claim lease
                intact for the whole send attempt.
        """
        if send_deadline_seconds >= claim_ttl_seconds:
            raise ValueError(
                "send_deadline_seconds must be smaller than claim_ttl_seconds so a"
                " send attempt can never outlive its in-flight claim"
            )
        self.channels = channels
        self.history = history
        self.dry_run = dry_run
        self.failure_threshold = failure_threshold
        self.recovery_timeout_seconds = recovery_timeout_seconds
        self.half_open_max_attempts = half_open_max_attempts
        self.extended_recovery_timeout_seconds = _resolve_extended_recovery_timeout(
            recovery_timeout_seconds, extended_recovery_timeout_seconds
        )
        self.claim_ttl_seconds = claim_ttl_seconds
        self.send_deadline_seconds = send_deadline_seconds

        # Circuit breaker state per channel
        self._circuit_state: dict[str, CircuitBreakerState] = {
            ch.name: CircuitBreakerState() for ch in channels
        }

        # Background guards for sends that resisted cancellation past the deadline.
        self._abandoned_guards: set[asyncio.Task[None]] = set()

    @property
    def abandoned_send_count(self) -> int:
        """Number of deadline-abandoned sends still being guarded."""
        return len(self._abandoned_guards)

    async def join_abandoned_sends(self) -> None:
        """Wait until every guarded abandoned send has terminated (tests, shutdown)."""
        while self._abandoned_guards:
            await asyncio.gather(*list(self._abandoned_guards), return_exceptions=True)

    def _recovery_cooldown_seconds(self, state: CircuitBreakerState) -> int:
        if state.half_open_attempts < self.half_open_max_attempts:
            return self.recovery_timeout_seconds
        return self.extended_recovery_timeout_seconds

    def _next_retry_at(self, state: CircuitBreakerState) -> str | None:
        if not state.is_open or state.last_failure_time is None:
            return None
        cooldown = timedelta(seconds=self._recovery_cooldown_seconds(state))
        return (state.last_failure_time + cooldown).isoformat()

    def _should_attempt(self, channel_name: str) -> bool:
        """Check if we should attempt delivery to this channel."""
        state = self._circuit_state[channel_name]
        if not state.is_open:
            return True
        last_failure = state.last_failure_time
        if last_failure is None:
            return False
        elapsed = (datetime.now(UTC) - last_failure).total_seconds()
        if elapsed >= self._recovery_cooldown_seconds(state):
            logger.info(
                "Circuit half-open for %s, attempt %d",
                channel_name,
                state.half_open_attempts + 1,
            )
            return True
        return False

    def _record_success(self, channel_name: str) -> None:
        """Record a successful delivery."""
        state = self._circuit_state[channel_name]
        state.failure_count = 0
        state.is_open = False
        state.half_open_attempts = 0
        state.last_failure_time = None
        logger.debug(f"Circuit closed for {channel_name}")

    def _record_failure(self, channel_name: str) -> None:
        """Record a failed delivery."""
        state = self._circuit_state[channel_name]
        state.failure_count += 1
        state.last_failure_time = datetime.now(UTC)

        if state.is_open:
            # Failed during half-open, increment attempts
            state.half_open_attempts += 1
        elif state.failure_count >= self.failure_threshold:
            # Open the circuit
            state.is_open = True
            logger.warning(
                f"Circuit opened for {channel_name} after {state.failure_count} failures"
            )

    def _create_dry_run_result(self) -> DispatchResult:
        statuses = {ch.name: "dry_run" for ch in self.channels}
        results = {ch.name: False for ch in self.channels}
        return DispatchResult(
            success_count=0,
            failure_count=0,
            channel_results=results,
            channel_statuses=statuses,
            disposition="dry_run",
            dry_run=True,
        )

    @staticmethod
    def _extract_wallet_market(
        wallet_address: str | None,
        market_id: str | None,
        assessment: RiskAssessment | None,
    ) -> tuple[str, str]:
        if assessment is not None:
            return assessment.wallet_address, assessment.market_id
        return wallet_address or "", market_id or ""

    async def _check_channel_suppression(
        self, channel_name: str, wallet: str, market: str
    ) -> str | None:
        if not (self.history and wallet and market):
            return None
        try:
            suppressed, reason = await self.history.is_channel_suppressed(
                channel_name, wallet, market
            )
        except Exception as e:
            # Favor eventual delivery over blocking on dedup state; a duplicate is possible.
            logger.warning(
                "Deduplication check unavailable for %s (%s); attempting delivery,"
                " a duplicate is possible",
                channel_name,
                redact_exception_message(e),
            )
            return None
        if not suppressed:
            return None
        return reason

    async def _claim_channel(
        self, channel_name: str, wallet: str, market: str
    ) -> tuple[str, str | None]:
        """Acquire the atomic in-flight claim, degrading toward delivery on claim errors.

        Returns the claim state and, when acquired, this dispatch's ownership token.
        """
        if not (self.history and wallet and market):
            return CLAIM_UNVERIFIED, None
        try:
            token = await self.history.claim_channel_send(
                channel_name, wallet, market, ttl=self.claim_ttl_seconds
            )
        except Exception as e:
            logger.warning(
                "Delivery claim unavailable for %s (%s); attempting delivery,"
                " a duplicate is possible",
                channel_name,
                redact_exception_message(e),
            )
            return CLAIM_UNVERIFIED, None
        if token is None:
            return CLAIM_SUPPRESSED, None
        return CLAIM_ACQUIRED, token

    async def _delivered_while_claiming(
        self, history: AlertHistory, channel_name: str, wallet: str, market: str
    ) -> bool:
        """Re-check the dedup key under the claim; a check error favors delivery."""
        try:
            return await history.is_channel_delivered(channel_name, wallet, market)
        except Exception:
            return False

    async def _release_claim(
        self, channel_name: str, wallet: str, market: str, token: str | None
    ) -> None:
        if not (self.history and wallet and market) or token is None:
            return
        try:
            released = await self.history.release_channel_claim(channel_name, wallet, market, token)
        except Exception as e:
            logger.warning(
                "Failed to release delivery claim for %s (%s); retry may stay"
                " suppressed for up to %ds",
                channel_name,
                redact_exception_message(e),
                self.claim_ttl_seconds,
            )
            return
        if not released:
            logger.warning(
                "Delivery claim for %s expired or changed owner before release;"
                " leaving the current claim untouched",
                channel_name,
            )

    async def _write_outcome_state(
        self,
        history: AlertHistory,
        channel_name: str,
        status: str,
        wallet: str,
        market: str,
        token: str | None,
    ) -> None:
        if status == "delivered":
            await history.record_channel_delivery(channel_name, wallet, market)
            await self._release_claim(channel_name, wallet, market, token)
        elif status == "ambiguous":
            # The claim key becomes the (ownerless) ambiguity marker for the full
            # window; suppressing everyone, including a newer claimant, is the safe
            # direction because it can only delay, never duplicate, a delivery.
            await history.record_channel_ambiguous(
                channel_name, wallet, market, ttl=self.claim_ttl_seconds
            )
        else:
            # Confirmed failure (or an open circuit): the claim must not delay retry.
            await self._release_claim(channel_name, wallet, market, token)

    async def _record_channel_outcome(
        self, channel_name: str, status: str, wallet: str, market: str, token: str | None
    ) -> None:
        history = self.history
        if not (history and wallet and market):
            return
        try:
            await self._write_outcome_state(history, channel_name, status, wallet, market, token)
        except Exception as e:
            logger.warning(
                "Failed to record %s outcome for %s (%s); a later duplicate delivery is possible",
                status,
                channel_name,
                redact_exception_message(e),
            )

    async def _execute_channel_send(
        self,
        channel: AlertChannel,
        alert: FormattedAlert,
        wallet: str,
        market: str,
        token: str | None,
    ) -> tuple[bool, str, bool]:
        """Attempt one send under the logical deadline.

        The third element is True when the claim was handed to a background guard
        because the send refused to stop at the deadline; the caller must then skip
        its own outcome recording (the guard owns the claim lifecycle).
        """
        channel_name = channel.name
        if not self._should_attempt(channel_name):
            logger.debug("Skipping %s - circuit open", channel_name)
            return False, "circuit_open", False
        send_task: asyncio.Task[bool] = asyncio.create_task(channel.send(alert))
        done, _ = await asyncio.wait({send_task}, timeout=self.send_deadline_seconds)
        if send_task in done:
            success, status = self._interpret_send_result(channel_name, send_task)
            return success, status, False
        self._abandon_send(channel_name, send_task, wallet, market, token)
        return False, "ambiguous", True

    def _interpret_send_result(
        self, channel_name: str, send_task: asyncio.Task[bool]
    ) -> tuple[bool, str]:
        try:
            success = send_task.result()
        except TimeoutError:
            logger.warning(
                "Delivery to %s timed out with an ambiguous outcome; suppressing retry for the"
                " ambiguity window, after which a duplicate delivery is possible",
                channel_name,
            )
            self._record_failure(channel_name)
            return False, "ambiguous"
        except Exception as e:
            logger.error("Error sending to %s: %s", channel_name, redact_exception_message(e))
            self._record_failure(channel_name)
            return False, "failed"
        if success:
            self._record_success(channel_name)
            return True, "delivered"
        self._record_failure(channel_name)
        return False, "failed"

    def _abandon_send(
        self,
        channel_name: str,
        send_task: asyncio.Task[bool],
        wallet: str,
        market: str,
        token: str | None,
    ) -> None:
        """The logical deadline passed: the outcome is ambiguous regardless of any
        late return, and the claim must stay owned until the send truly terminates."""
        logger.warning(
            "Send to %s exceeded the %.1fs deadline and resists cancellation; classifying it"
            " ambiguous and guarding its delivery claim until it terminates",
            channel_name,
            self.send_deadline_seconds,
        )
        send_task.cancel()
        self._record_failure(channel_name)
        guard = asyncio.create_task(
            self._guard_abandoned_send(channel_name, send_task, wallet, market, token)
        )
        self._abandoned_guards.add(guard)
        guard.add_done_callback(self._abandoned_guards.discard)

    async def _guard_abandoned_send(
        self,
        channel_name: str,
        send_task: asyncio.Task[bool],
        wallet: str,
        market: str,
        token: str | None,
    ) -> None:
        """Renew the claim while the abandoned send runs, then leave the ambiguity window."""
        interval = max(
            self.claim_ttl_seconds / 4.0,
            MIN_CLAIM_RENEWAL_INTERVAL_SECONDS,
        )
        while True:
            done, _ = await asyncio.wait({send_task}, timeout=interval)
            if send_task in done:
                break
            await self._renew_claim(channel_name, wallet, market, token)
        self._consume_send_result(channel_name, send_task)
        # The terminated send may have been accepted, so the identity keeps the
        # standard ambiguity window; a late success is never recorded as delivered.
        await self._record_channel_outcome(channel_name, "ambiguous", wallet, market, None)

    @staticmethod
    def _consume_send_result(channel_name: str, send_task: asyncio.Task[bool]) -> None:
        if send_task.cancelled():
            return
        exception = send_task.exception()
        if exception is not None:
            logger.debug(
                "Abandoned send to %s terminated with %s",
                channel_name,
                type(exception).__name__,
            )

    async def _renew_claim(
        self, channel_name: str, wallet: str, market: str, token: str | None
    ) -> None:
        if not (self.history and wallet and market) or token is None:
            return
        try:
            renewed = await self.history.extend_channel_claim(
                channel_name,
                wallet,
                market,
                token,
                ttl=self.claim_ttl_seconds,
            )
        except Exception as e:
            logger.warning(
                "Failed to renew delivery claim for %s (%s)",
                channel_name,
                redact_exception_message(e),
            )
            return
        if not renewed:
            logger.warning(
                "Delivery claim for %s changed owner while its send was still running;"
                " a duplicate delivery is possible",
                channel_name,
            )

    async def _duplicate_under_claim(
        self, channel_name: str, wallet: str, market: str, token: str
    ) -> str | None:
        """A dedup key written between the fast-path check and the claim wins."""
        history = self.history
        if history is None:
            return None
        if not await self._delivered_while_claiming(history, channel_name, wallet, market):
            return None
        await self._release_claim(channel_name, wallet, market, token)
        return "duplicate"

    async def _suppression_before_send(
        self, channel_name: str, wallet: str, market: str
    ) -> tuple[str | None, str | None]:
        """Return (suppression status, claim token); a None status means this dispatch may send."""
        suppression = await self._check_channel_suppression(channel_name, wallet, market)
        if suppression is not None:
            return suppression, None
        claim, token = await self._claim_channel(channel_name, wallet, market)
        if claim == CLAIM_SUPPRESSED:
            # A concurrent dispatch holds the claim or an ambiguity window is active.
            return "ambiguous_timeout", None
        if claim == CLAIM_ACQUIRED:
            assert token is not None
            return await self._duplicate_under_claim(channel_name, wallet, market, token), token
        return None, None

    async def _send_to_channel_with_history(
        self, channel: AlertChannel, alert: FormattedAlert, wallet: str, market: str
    ) -> tuple[str, bool, str]:
        channel_name = channel.name
        suppression, token = await self._suppression_before_send(channel_name, wallet, market)
        if suppression is not None:
            return channel_name, False, suppression

        success, status, handed_off = await self._execute_channel_send(
            channel, alert, wallet, market, token
        )
        if not handed_off:
            await self._record_channel_outcome(channel_name, status, wallet, market, token)
        return channel_name, success, status

    @staticmethod
    def _is_all_duplicate(statuses: list[str]) -> bool:
        return bool(statuses) and all(s == "duplicate" for s in statuses)

    @staticmethod
    def _has_status(statuses: list[str], group: tuple[str, ...]) -> bool:
        return any(status in group for status in statuses)

    @classmethod
    def _delivered_disposition(cls, statuses: list[str]) -> str:
        """At least one channel confirmed delivery; anything unresolved makes it partial."""
        unresolved = cls._has_status(statuses, CONFIRMED_FAILURE_STATUSES) or cls._has_status(
            statuses, UNKNOWN_OUTCOME_STATUSES
        )
        if unresolved:
            return "partial_failure"
        return "delivered"

    @classmethod
    def _undelivered_disposition(cls, statuses: list[str]) -> str:
        if cls._has_status(statuses, CONFIRMED_FAILURE_STATUSES):
            return "failed"
        if cls._has_status(statuses, UNKNOWN_OUTCOME_STATUSES):
            return "ambiguous"
        return "failed"

    @classmethod
    def _compute_disposition(cls, statuses: list[str]) -> str:
        if cls._is_all_duplicate(statuses):
            return "duplicate"
        if "delivered" in statuses:
            return cls._delivered_disposition(statuses)
        return cls._undelivered_disposition(statuses)

    async def _dispatch_to_channels(
        self, alert: FormattedAlert, wallet: str, market: str
    ) -> list[tuple[str, bool, str]]:
        tasks = [
            self._send_to_channel_with_history(ch, alert, wallet, market) for ch in self.channels
        ]
        return await asyncio.gather(*tasks)

    @staticmethod
    def _aggregate_results(
        results: list[tuple[str, bool, str]],
    ) -> tuple[dict[str, bool], dict[str, str], int, int]:
        channel_results: dict[str, bool] = {}
        channel_statuses: dict[str, str] = {}
        success_count = 0
        failure_count = 0
        for name, succ, stat in results:
            channel_results[name] = succ
            channel_statuses[name] = stat
            if succ:
                success_count += 1
            elif stat in CONFIRMED_FAILURE_STATUSES or stat in UNKNOWN_OUTCOME_STATUSES:
                failure_count += 1
        return channel_results, channel_statuses, success_count, failure_count

    async def dispatch(
        self,
        alert: FormattedAlert,
        wallet_address: str | None = None,
        market_id: str | None = None,
        *,
        assessment: RiskAssessment | None = None,
    ) -> DispatchResult:
        """Dispatch alert to all channels concurrently.

        Args:
            alert: Formatted alert to send.
            wallet_address: Optional trader wallet address for deduplication.
            market_id: Optional market ID for deduplication.
            assessment: Optional risk assessment for extracting wallet and market.

        Returns:
            DispatchResult with per-channel status.
        """
        if self.dry_run:
            return self._create_dry_run_result()

        if not self.channels:
            logger.warning("No channels configured for dispatch")
            return DispatchResult(success_count=0, failure_count=0, disposition="no_channels")

        wallet, market = self._extract_wallet_market(wallet_address, market_id, assessment)
        results = await self._dispatch_to_channels(alert, wallet, market)
        res, stats, succ_count, fail_count = self._aggregate_results(results)
        disposition = self._compute_disposition(list(stats.values()))

        logger.info(
            "Dispatch complete: %s (%d/%d succeeded)",
            disposition,
            succ_count,
            len(self.channels),
        )

        return DispatchResult(
            success_count=succ_count,
            failure_count=fail_count,
            channel_results=res,
            channel_statuses=stats,
            disposition=disposition,
            dry_run=False,
        )

    async def dispatch_batch(self, alerts: list[FormattedAlert]) -> list[DispatchResult]:
        """Dispatch multiple alerts sequentially.

        Args:
            alerts: List of formatted alerts to send.

        Returns:
            List of DispatchResult for each alert.
        """
        results: list[DispatchResult] = []
        for alert in alerts:
            result = await self.dispatch(alert)
            results.append(result)
        return results

    def get_circuit_status(self) -> dict[str, dict[str, JsonValue]]:
        """Get current circuit breaker status for all channels.

        ``next_retry_at`` is the earliest timestamp when a subsequent qualifying alert may probe
        recovery; in a quiet market it can lie in the past until a qualifying alert arrives.
        """
        return {
            name: {
                "is_open": state.is_open,
                "failure_count": state.failure_count,
                "half_open_attempts": state.half_open_attempts,
                "last_failure": (
                    state.last_failure_time.isoformat() if state.last_failure_time else None
                ),
                "next_retry_at": self._next_retry_at(state),
            }
            for name, state in self._circuit_state.items()
        }

    def reset_circuit(self, channel_name: str) -> bool:
        """Manually reset circuit breaker for a channel.

        Args:
            channel_name: Name of channel to reset.

        Returns:
            True if channel was found and reset.
        """
        if channel_name in self._circuit_state:
            self._circuit_state[channel_name] = CircuitBreakerState()
            logger.info(f"Circuit reset for {channel_name}")
            return True
        return False
