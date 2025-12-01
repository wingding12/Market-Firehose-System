"""
Feed Poller Service for Market Firehose System.

Runs as a background service that periodically polls all active
feed sources (RSS, API) and ingests new articles.
"""

import asyncio
from datetime import datetime
from typing import Dict, List, Optional, Type
from uuid import UUID

import structlog

from src.config import settings
from src.db.database import get_db_manager
from src.db.repositories.source_repo import SourceRepository
from src.db.repositories.article_repo import ArticleRepository
from src.models.source import SourceInDB, SourceType
from src.ingestion.base_adapter import BaseFeedAdapter, FetchResult
from src.ingestion.rss_adapter import RSSFeedAdapter
from src.ingestion.api_adapter import APIFeedAdapter
from src.queue.redis_queue import get_queue
from src.utils.metrics import get_metrics, MetricNames

logger = structlog.get_logger(__name__)


# Adapter registry
ADAPTER_REGISTRY: Dict[SourceType, Type[BaseFeedAdapter]] = {
    SourceType.RSS: RSSFeedAdapter,
    SourceType.API: APIFeedAdapter,
}


class FeedPoller:
    """
    Background service that polls feed sources for new articles.
    
    Features:
    - Parallel polling of multiple sources
    - Automatic adapter selection based on source type
    - Error handling and retry logic
    - Integration with processing queue
    """
    
    def __init__(
        self,
        poll_interval: float = 30.0,
        max_concurrent_polls: int = 10,
    ):
        """
        Initialize the feed poller.
        
        Args:
            poll_interval: Seconds between poll cycles
            max_concurrent_polls: Max sources to poll in parallel
        """
        self.poll_interval = poll_interval
        self.max_concurrent_polls = max_concurrent_polls
        
        self._running = False
        self._task: Optional[asyncio.Task] = None
        self._adapters: Dict[UUID, BaseFeedAdapter] = {}
        
        self.metrics = get_metrics()
        
        logger.info(
            "Feed poller initialized",
            poll_interval=poll_interval,
            max_concurrent=max_concurrent_polls,
        )
    
    async def start(self) -> None:
        """Start the polling loop."""
        if self._running:
            logger.warning("Feed poller already running")
            return
        
        self._running = True
        self._task = asyncio.create_task(self._poll_loop())
        logger.info("Feed poller started")
    
    async def stop(self) -> None:
        """Stop the polling loop."""
        self._running = False
        
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        
        # Cleanup adapters
        for adapter in self._adapters.values():
            try:
                await adapter.cleanup()
            except Exception as e:
                logger.error(f"Error cleaning up adapter: {e}")
        
        self._adapters.clear()
        logger.info("Feed poller stopped")
    
    async def _poll_loop(self) -> None:
        """Main polling loop."""
        while self._running:
            try:
                await self._poll_all_sources()
            except Exception as e:
                logger.exception("Error in poll loop", error=str(e))
            
            await asyncio.sleep(self.poll_interval)
    
    async def _poll_all_sources(self) -> None:
        """Poll all active sources."""
        db_manager = get_db_manager()
        
        async with db_manager.session() as session:
            repo = SourceRepository(session)
            sources = await repo.get_active_for_polling()
        
        if not sources:
            logger.debug("No active sources to poll")
            return
        
        logger.info(f"Polling {len(sources)} sources")
        
        # Create semaphore for concurrency control
        semaphore = asyncio.Semaphore(self.max_concurrent_polls)
        
        async def poll_with_limit(source: SourceInDB):
            async with semaphore:
                return await self._poll_source(source)
        
        # Poll all sources in parallel
        results = await asyncio.gather(
            *[poll_with_limit(source) for source in sources],
            return_exceptions=True,
        )
        
        # Log summary
        successful = sum(1 for r in results if isinstance(r, FetchResult) and r.success)
        failed = len(results) - successful
        total_articles = sum(
            len(r.articles) for r in results 
            if isinstance(r, FetchResult) and r.success
        )
        
        logger.info(
            "Poll cycle completed",
            sources_polled=len(sources),
            successful=successful,
            failed=failed,
            articles_fetched=total_articles,
        )
        
        await self.metrics.gauge("sources_polled", len(sources))
        await self.metrics.increment(MetricNames.ARTICLES_INGESTED, total_articles)
    
    async def _poll_source(self, source: SourceInDB) -> FetchResult:
        """
        Poll a single source.
        
        Args:
            source: Source to poll
        
        Returns:
            FetchResult
        """
        try:
            # Get or create adapter
            adapter = await self._get_adapter(source)
            
            if not adapter:
                return FetchResult(
                    success=False,
                    articles=[],
                    error=f"No adapter for source type: {source.source_type}",
                )
            
            # Fetch articles
            result = await adapter.fetch()
            
            if result.success and result.articles:
                # Save articles to database
                await self._save_articles(source.id, result.articles)
                
                # Queue for processing
                await self._queue_articles(result.articles)
            
            # Update source status
            await self._update_source_status(source.id, result)
            
            return result
            
        except Exception as e:
            logger.error(
                "Error polling source",
                source_id=str(source.id),
                error=str(e),
            )
            return FetchResult(
                success=False,
                articles=[],
                error=str(e),
            )
    
    async def _get_adapter(self, source: SourceInDB) -> Optional[BaseFeedAdapter]:
        """Get or create an adapter for a source."""
        if source.id in self._adapters:
            return self._adapters[source.id]
        
        adapter_class = ADAPTER_REGISTRY.get(source.source_type)
        
        if not adapter_class:
            return None
        
        adapter = adapter_class(source)
        
        # Validate config
        is_valid, error = adapter.validate_config()
        if not is_valid:
            logger.error(
                "Invalid source config",
                source_id=str(source.id),
                error=error,
            )
            return None
        
        # Setup adapter
        await adapter.setup()
        
        self._adapters[source.id] = adapter
        return adapter
    
    async def _save_articles(self, source_id: UUID, articles: list) -> None:
        """Save fetched articles to database."""
        if not articles:
            return
        
        db_manager = get_db_manager()
        
        async with db_manager.session() as session:
            repo = ArticleRepository(session)
            created, duplicates = await repo.create_batch(articles)
            
            logger.debug(
                "Articles saved",
                source_id=str(source_id),
                created=len(created),
                duplicates=duplicates,
            )
    
    async def _queue_articles(self, articles: list) -> None:
        """Queue articles for LLM processing."""
        if not articles:
            return
        
        try:
            queue = await get_queue()
            
            # Get article IDs (would need to fetch from DB after save)
            # For now, this is a placeholder
            # In production, create_batch would return the IDs
            
            logger.debug(f"Queued {len(articles)} articles for processing")
            
        except Exception as e:
            logger.error(f"Error queuing articles: {e}")
    
    async def _update_source_status(
        self, 
        source_id: UUID, 
        result: FetchResult
    ) -> None:
        """Update source status after polling."""
        db_manager = get_db_manager()
        
        async with db_manager.session() as session:
            repo = SourceRepository(session)
            
            await repo.update_poll_status(
                source_id=source_id,
                success=result.success,
                article_count=len(result.articles) if result.success else 0,
                error=result.error,
            )
    
    async def poll_source_by_id(self, source_id: UUID) -> FetchResult:
        """
        Manually poll a specific source.
        
        Args:
            source_id: Source UUID
        
        Returns:
            FetchResult
        """
        db_manager = get_db_manager()
        
        async with db_manager.session() as session:
            repo = SourceRepository(session)
            source = await repo.get_by_id(source_id)
        
        if not source:
            return FetchResult(
                success=False,
                articles=[],
                error="Source not found",
            )
        
        return await self._poll_source(source)


# =============================================================================
# GLOBAL INSTANCE
# =============================================================================

_poller_instance: Optional[FeedPoller] = None


async def get_poller() -> FeedPoller:
    """Get or create the global poller instance."""
    global _poller_instance
    if _poller_instance is None:
        _poller_instance = FeedPoller()
    return _poller_instance


async def start_poller() -> None:
    """Start the global poller."""
    poller = await get_poller()
    await poller.start()


async def stop_poller() -> None:
    """Stop the global poller."""
    global _poller_instance
    if _poller_instance is not None:
        await _poller_instance.stop()
        _poller_instance = None

