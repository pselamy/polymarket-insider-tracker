"""Data ingestion layer - near-real-time acquisition of public Polymarket trades."""

from polymarket_insider_tracker.ingestor.clob_client import (
    ClobClient,
    ClobClientError,
    RetryError,
)
from polymarket_insider_tracker.ingestor.health import (
    HealthMonitor,
    HealthReport,
    HealthStatus,
    StreamHealth,
    StreamStatus,
)
from polymarket_insider_tracker.ingestor.metadata_sync import (
    MarketMetadataSync,
    MetadataSyncError,
    SyncState,
    SyncStats,
)
from polymarket_insider_tracker.ingestor.models import (
    Market,
    MarketMetadata,
    Orderbook,
    OrderbookLevel,
    Token,
    TradeEvent,
    derive_category,
)
from polymarket_insider_tracker.ingestor.trade_poller import (
    IngestionState,
    IngestionStatus,
    TradePoller,
)
from polymarket_insider_tracker.ingestor.trade_rows import TradeObservation
from polymarket_insider_tracker.ingestor.trades_source import (
    TradesSourceError,
    TradesTerminalError,
    TradesTransientError,
)

__all__ = [
    # CLOB Client
    "ClobClient",
    "ClobClientError",
    "RetryError",
    # Health Monitor
    "HealthMonitor",
    "HealthReport",
    "HealthStatus",
    "StreamHealth",
    "StreamStatus",
    # Metadata Sync
    "MarketMetadataSync",
    "MetadataSyncError",
    "SyncState",
    "SyncStats",
    # Models
    "Market",
    "MarketMetadata",
    "Orderbook",
    "OrderbookLevel",
    "Token",
    "TradeEvent",
    "derive_category",
    # Trade acquisition
    "IngestionState",
    "IngestionStatus",
    "TradePoller",
    "TradeObservation",
    "TradesSourceError",
    "TradesTerminalError",
    "TradesTransientError",
]
