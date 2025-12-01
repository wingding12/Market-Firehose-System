"""
Subscriber models for Market Firehose System.

Defines data structures for pub/sub subscribers who receive processed articles.
"""

from datetime import datetime
from enum import Enum
from typing import Any, Dict, List, Optional
from uuid import UUID, uuid4

from pydantic import BaseModel, Field, field_validator, HttpUrl


class SubscriptionType(str, Enum):
    """Types of subscription delivery methods."""
    WEBSOCKET = "websocket"
    WEBHOOK = "webhook"
    QUEUE = "queue"
    POLLING = "polling"


class WebSocketConfig(BaseModel):
    """Configuration for WebSocket subscriptions."""
    
    channels: List[str] = Field(
        default_factory=lambda: ["all"],
        description="Channels to subscribe to"
    )
    heartbeat_interval: int = Field(
        default=30,
        ge=10,
        le=300,
        description="Heartbeat interval in seconds"
    )
    max_buffer_size: int = Field(
        default=100,
        ge=10,
        le=1000,
        description="Max messages to buffer"
    )


class WebhookConfig(BaseModel):
    """Configuration for webhook subscriptions."""
    
    url: str = Field(..., description="Webhook endpoint URL")
    headers: Dict[str, str] = Field(
        default_factory=dict,
        description="Custom headers to include"
    )
    retry_count: int = Field(
        default=3,
        ge=0,
        le=10,
        description="Number of retry attempts"
    )
    retry_delay_seconds: int = Field(
        default=5,
        ge=1,
        le=300,
        description="Delay between retries"
    )
    timeout_seconds: int = Field(
        default=30,
        ge=5,
        le=120,
        description="Request timeout"
    )
    batch_size: int = Field(
        default=1,
        ge=1,
        le=100,
        description="Articles per webhook call"
    )
    include_raw_content: bool = Field(
        default=False,
        description="Include raw article content"
    )


class QueueConfig(BaseModel):
    """Configuration for queue-based subscriptions."""
    
    queue_name: str = Field(..., description="Redis queue name")
    max_queue_size: int = Field(
        default=10000,
        ge=100,
        le=1000000,
        description="Maximum queue size"
    )
    ttl_seconds: int = Field(
        default=86400,
        ge=3600,
        le=604800,
        description="Message TTL in seconds"
    )


class PollingConfig(BaseModel):
    """Configuration for polling-based subscriptions."""
    
    max_articles_per_request: int = Field(
        default=100,
        ge=1,
        le=1000,
        description="Max articles per poll"
    )
    cursor_field: str = Field(
        default="ingested_at",
        description="Field to use for cursor-based pagination"
    )


class SubscriberBase(BaseModel):
    """Base subscriber model with common fields."""
    
    name: str = Field(
        ...,
        min_length=1,
        max_length=255,
        description="Subscriber display name"
    )
    subscription_type: SubscriptionType = Field(
        ...,
        description="Delivery method"
    )
    is_active: bool = Field(default=True, description="Whether subscription is active")


class SubscriberFilters(BaseModel):
    """Filters for what articles a subscriber receives."""
    
    sector_filters: List[int] = Field(
        default_factory=list,
        description="Only articles in these sectors (empty = all)"
    )
    source_filters: List[UUID] = Field(
        default_factory=list,
        description="Only articles from these sources (empty = all)"
    )
    sentiment_filter: Optional[str] = Field(
        None,
        description="Only articles with this sentiment"
    )
    min_confidence: float = Field(
        default=0.0,
        ge=0.0,
        le=1.0,
        description="Minimum sector classification confidence"
    )
    ticker_filters: List[str] = Field(
        default_factory=list,
        description="Only articles mentioning these tickers"
    )
    keyword_filters: List[str] = Field(
        default_factory=list,
        description="Only articles containing these keywords"
    )


class SubscriberCreate(SubscriberBase):
    """Model for creating a new subscriber."""
    
    config: Dict[str, Any] = Field(
        default_factory=dict,
        description="Subscription-specific configuration"
    )
    filters: SubscriberFilters = Field(
        default_factory=SubscriberFilters,
        description="Article filters"
    )
    
    @field_validator('config')
    @classmethod
    def validate_config(cls, v: Dict, info) -> Dict:
        """Validate config based on subscription_type."""
        return v


class SubscriberUpdate(BaseModel):
    """Model for updating an existing subscriber."""
    
    name: Optional[str] = Field(None, min_length=1, max_length=255)
    config: Optional[Dict[str, Any]] = None
    filters: Optional[SubscriberFilters] = None
    is_active: Optional[bool] = None


class SubscriberInDB(SubscriberBase):
    """Full subscriber model as stored in database."""
    
    id: UUID = Field(default_factory=uuid4, description="Unique subscriber ID")
    config: Dict[str, Any] = Field(default_factory=dict)
    
    # Filters stored as separate columns
    sector_filters: List[int] = Field(default_factory=list)
    source_filters: List[UUID] = Field(default_factory=list)
    sentiment_filter: Optional[str] = None
    min_confidence: float = 0.0
    
    # Statistics
    last_delivery_at: Optional[datetime] = None
    delivery_count: int = 0
    error_count: int = 0
    last_error: Optional[str] = None
    
    # Authentication
    api_key: Optional[str] = None
    api_key_hash: Optional[str] = None
    
    # Timestamps
    created_at: datetime = Field(default_factory=datetime.utcnow)
    updated_at: datetime = Field(default_factory=datetime.utcnow)
    
    class Config:
        from_attributes = True


class Subscriber(SubscriberInDB):
    """
    Subscriber model for API responses.
    
    Excludes sensitive fields like api_key_hash.
    """
    
    # Override to exclude hash
    api_key_hash: Optional[str] = Field(None, exclude=True)
    
    @property
    def is_healthy(self) -> bool:
        """Check if subscriber is healthy (low error rate)."""
        if self.delivery_count == 0:
            return True
        error_rate = self.error_count / max(self.delivery_count, 1)
        return error_rate < 0.1


class DeliveryStatus(str, Enum):
    """Article delivery status."""
    PENDING = "pending"
    DELIVERED = "delivered"
    FAILED = "failed"
    RETRYING = "retrying"


class DeliveryLog(BaseModel):
    """Delivery log entry for audit trail."""
    
    id: UUID = Field(default_factory=uuid4)
    subscriber_id: UUID
    article_id: UUID
    
    # Status
    status: DeliveryStatus = DeliveryStatus.PENDING
    
    # Timing
    queued_at: datetime = Field(default_factory=datetime.utcnow)
    delivered_at: Optional[datetime] = None
    
    # Response tracking (for webhooks)
    response_code: Optional[int] = None
    response_body: Optional[str] = None
    error_message: Optional[str] = None
    
    # Retry tracking
    attempt_count: int = 0
    next_retry_at: Optional[datetime] = None
    
    class Config:
        from_attributes = True


class SubscriberStats(BaseModel):
    """Subscriber statistics for monitoring."""
    
    subscriber_id: UUID
    subscriber_name: str
    subscription_type: SubscriptionType
    is_active: bool
    
    # Delivery stats
    total_deliveries: int
    deliveries_today: int
    deliveries_this_hour: int
    
    # Error tracking
    error_count: int
    error_rate: float
    last_error: Optional[str] = None
    
    # Timing
    last_delivery_at: Optional[datetime] = None
    avg_delivery_latency_ms: float
    
    # Queue stats (if applicable)
    queue_depth: Optional[int] = None
    queue_oldest_message_age_seconds: Optional[int] = None

