"""
Base Feed Adapter for Market Firehose System.

Abstract base class for all feed adapters (RSS, API, webhook, scraper).
Provides common interface for article ingestion.
"""

from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime
from typing import Any, AsyncIterator, Dict, List, Optional
from uuid import UUID

import structlog

from src.models.article import ArticleCreate
from src.models.source import SourceInDB

logger = structlog.get_logger(__name__)


@dataclass
class FetchResult:
    """Result of fetching articles from a source."""
    success: bool
    articles: List[ArticleCreate]
    error: Optional[str] = None
    fetch_duration_ms: float = 0
    source_metadata: Optional[Dict[str, Any]] = None


class BaseFeedAdapter(ABC):
    """
    Abstract base class for feed adapters.
    
    All feed adapters must implement:
    - fetch(): Fetch articles from the source
    - validate_config(): Validate source configuration
    
    Optional overrides:
    - setup(): One-time setup
    - cleanup(): Cleanup resources
    - health_check(): Check source availability
    """
    
    def __init__(self, source: SourceInDB):
        """
        Initialize the adapter.
        
        Args:
            source: Source configuration
        """
        self.source = source
        self.source_id = source.id
        self.config = source.config
        self.logger = logger.bind(
            source_id=str(source.id),
            source_name=source.name,
            source_type=source.source_type.value,
        )
    
    @abstractmethod
    async def fetch(self) -> FetchResult:
        """
        Fetch articles from the source.
        
        Returns:
            FetchResult with articles or error
        """
        pass
    
    @abstractmethod
    def validate_config(self) -> tuple[bool, Optional[str]]:
        """
        Validate the source configuration.
        
        Returns:
            Tuple of (is_valid, error_message)
        """
        pass
    
    async def setup(self) -> None:
        """
        One-time setup for the adapter.
        
        Override for adapters that need initialization.
        """
        pass
    
    async def cleanup(self) -> None:
        """
        Cleanup resources.
        
        Override for adapters that need cleanup.
        """
        pass
    
    async def health_check(self) -> bool:
        """
        Check if the source is available.
        
        Returns:
            True if healthy, False otherwise
        """
        try:
            result = await self.fetch()
            return result.success
        except Exception:
            return False
    
    def _create_article(
        self,
        raw_content: str,
        external_id: Optional[str] = None,
        external_url: Optional[str] = None,
        title: Optional[str] = None,
        publisher: Optional[str] = None,
        author: Optional[str] = None,
        published_date: Optional[datetime] = None,
        raw_html: Optional[str] = None,
        raw_metadata: Optional[Dict[str, Any]] = None,
    ) -> ArticleCreate:
        """
        Helper to create an ArticleCreate from fetched data.
        
        Args:
            raw_content: Article text content
            external_id: Original article ID
            external_url: Original article URL
            title: Article title (if known)
            publisher: Publisher name (if known)
            author: Author name (if known)
            published_date: Publication date (if known)
            raw_html: Original HTML (if available)
            raw_metadata: Additional metadata
        
        Returns:
            ArticleCreate instance
        """
        return ArticleCreate(
            source_id=self.source_id,
            external_id=external_id,
            external_url=external_url,
            raw_content=raw_content,
            raw_html=raw_html,
            raw_metadata=raw_metadata or {},
            title=title,
            publisher=publisher or self.source.name,
            author=author,
            published_date=published_date,
        )


class StreamingFeedAdapter(BaseFeedAdapter):
    """
    Base class for streaming feed adapters.
    
    For adapters that receive articles via push (webhooks, websockets).
    """
    
    @abstractmethod
    async def stream(self) -> AsyncIterator[ArticleCreate]:
        """
        Stream articles as they arrive.
        
        Yields:
            ArticleCreate instances as they come in
        """
        pass
    
    async def fetch(self) -> FetchResult:
        """
        Fetch is not applicable for streaming adapters.
        
        Returns:
            Empty result
        """
        return FetchResult(
            success=True,
            articles=[],
            error="Streaming adapter - use stream() instead",
        )


class PollingFeedAdapter(BaseFeedAdapter):
    """
    Base class for polling feed adapters.
    
    For adapters that fetch articles periodically (RSS, API).
    """
    
    def __init__(self, source: SourceInDB):
        super().__init__(source)
        self.polling_interval = self.config.get("polling_interval_seconds", 60)
        self.last_poll_time: Optional[datetime] = None
        self.last_article_id: Optional[str] = None
    
    @property
    def should_poll(self) -> bool:
        """Check if enough time has passed to poll again."""
        if self.last_poll_time is None:
            return True
        
        elapsed = (datetime.utcnow() - self.last_poll_time).total_seconds()
        return elapsed >= self.polling_interval
    
    def mark_polled(self) -> None:
        """Mark the source as polled."""
        self.last_poll_time = datetime.utcnow()
    
    async def poll(self) -> FetchResult:
        """
        Poll the source for new articles.
        
        Returns:
            FetchResult with new articles
        """
        if not self.should_poll:
            return FetchResult(
                success=True,
                articles=[],
                error="Polling interval not reached",
            )
        
        result = await self.fetch()
        
        if result.success:
            self.mark_polled()
        
        return result

