"""
Source models for Market Firehose System.

Defines data structures for article feed sources (RSS, API, webhooks, etc.)
"""

from datetime import datetime
from enum import Enum
from typing import Any, Dict, Optional
from uuid import UUID, uuid4

from pydantic import BaseModel, Field, field_validator, HttpUrl


class SourceType(str, Enum):
    """Types of article sources."""
    RSS = "rss"
    API = "api"
    WEBHOOK = "webhook"
    SCRAPER = "scraper"
    MANUAL = "manual"


class RSSConfig(BaseModel):
    """Configuration for RSS feed sources."""
    
    feed_url: str = Field(..., description="RSS feed URL")
    polling_interval_seconds: int = Field(
        default=60, 
        ge=10, 
        le=3600,
        description="How often to poll the feed"
    )
    max_articles_per_poll: int = Field(
        default=50,
        ge=1,
        le=500,
        description="Max articles to fetch per poll"
    )
    parse_full_content: bool = Field(
        default=True,
        description="Attempt to parse full article content"
    )


class APIConfig(BaseModel):
    """Configuration for API-based sources."""
    
    base_url: str = Field(..., description="API base URL")
    endpoint: str = Field(..., description="Articles endpoint")
    polling_interval_seconds: int = Field(
        default=30,
        ge=5,
        le=3600,
        description="How often to poll"
    )
    auth_type: Optional[str] = Field(
        None,
        description="Authentication type (api_key, bearer, basic)"
    )
    auth_header: Optional[str] = Field(None, description="Auth header name")
    auth_value: Optional[str] = Field(None, description="Auth value (encrypted)")
    headers: Dict[str, str] = Field(default_factory=dict, description="Additional headers")
    params: Dict[str, str] = Field(default_factory=dict, description="Query parameters")


class WebhookConfig(BaseModel):
    """Configuration for webhook sources."""
    
    secret_key: Optional[str] = Field(None, description="Webhook secret for validation")
    signature_header: Optional[str] = Field(
        None,
        description="Header containing signature"
    )
    expected_content_type: str = Field(
        default="application/json",
        description="Expected content type"
    )


class ScraperConfig(BaseModel):
    """Configuration for web scraper sources."""
    
    target_url: str = Field(..., description="URL to scrape")
    selectors: Dict[str, str] = Field(
        default_factory=dict,
        description="CSS selectors for content extraction"
    )
    polling_interval_seconds: int = Field(
        default=300,
        ge=60,
        le=86400,
        description="How often to scrape"
    )
    respect_robots_txt: bool = Field(default=True)
    user_agent: Optional[str] = Field(None)


class SourceBase(BaseModel):
    """Base source model with common fields."""
    
    name: str = Field(
        ..., 
        min_length=1, 
        max_length=255,
        description="Source display name"
    )
    source_type: SourceType = Field(..., description="Type of source")
    url: Optional[str] = Field(None, max_length=2048, description="Primary URL")
    is_active: bool = Field(default=True, description="Whether source is active")
    priority: int = Field(
        default=0,
        ge=-10,
        le=10,
        description="Processing priority"
    )


class SourceCreate(SourceBase):
    """Model for creating a new source."""
    
    config: Dict[str, Any] = Field(
        default_factory=dict,
        description="Source-specific configuration"
    )
    
    @field_validator('config')
    @classmethod
    def validate_config(cls, v: Dict, info) -> Dict:
        """Validate config matches source_type."""
        # Config validation happens at runtime based on source_type
        return v


class SourceUpdate(BaseModel):
    """Model for updating an existing source."""
    
    name: Optional[str] = Field(None, min_length=1, max_length=255)
    url: Optional[str] = Field(None, max_length=2048)
    config: Optional[Dict[str, Any]] = None
    is_active: Optional[bool] = None
    priority: Optional[int] = Field(None, ge=-10, le=10)


class SourceInDB(SourceBase):
    """Full source model as stored in database."""
    
    id: UUID = Field(default_factory=uuid4, description="Unique source ID")
    config: Dict[str, Any] = Field(default_factory=dict)
    
    # Statistics
    last_polled_at: Optional[datetime] = None
    last_article_at: Optional[datetime] = None
    article_count: int = 0
    error_count: int = 0
    last_error: Optional[str] = None
    
    # Timestamps
    created_at: datetime = Field(default_factory=datetime.utcnow)
    updated_at: datetime = Field(default_factory=datetime.utcnow)
    
    class Config:
        from_attributes = True


class Source(SourceInDB):
    """
    Source model for API responses.
    
    Same as SourceInDB but may have additional computed fields.
    """
    
    @property
    def is_healthy(self) -> bool:
        """Check if source is healthy (low error rate)."""
        if self.article_count == 0:
            return True
        error_rate = self.error_count / max(self.article_count, 1)
        return error_rate < 0.1  # Less than 10% error rate


class SourceStats(BaseModel):
    """Source statistics for monitoring."""
    
    source_id: UUID
    source_name: str
    source_type: SourceType
    is_active: bool
    
    # Counts
    total_articles: int
    articles_today: int
    articles_this_hour: int
    
    # Error tracking
    error_count: int
    error_rate: float
    last_error: Optional[str] = None
    
    # Timing
    last_polled_at: Optional[datetime] = None
    last_article_at: Optional[datetime] = None
    avg_articles_per_hour: float

