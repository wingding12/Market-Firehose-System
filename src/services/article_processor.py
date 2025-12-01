"""
Article Processing Pipeline for Market Firehose System.

Orchestrates the end-to-end article processing workflow:
1. Fetch pending articles from queue
2. Parse with LLM
3. Update database with extracted data
4. Publish to subscribers
"""

import asyncio
import time
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple
from uuid import UUID

import structlog
from sqlalchemy.ext.asyncio import AsyncSession

from src.config import settings
from src.db.database import get_db_manager
from src.db.repositories.article_repo import ArticleRepository
from src.models.article import (
    ArticleInDB,
    ArticleUpdate,
    ProcessingStatus,
)
from src.services.llm_parser import LLMArticleParser, ParseResult
from src.utils.metrics import get_metrics, MetricNames

logger = structlog.get_logger(__name__)


class ArticleProcessor:
    """
    High-throughput article processing pipeline.
    
    Features:
    - Batch processing for efficiency
    - Parallel LLM calls
    - Transaction management
    - Error handling and retry
    - Metrics collection
    """
    
    def __init__(
        self,
        llm_parser: Optional[LLMArticleParser] = None,
        batch_size: int = None,
        concurrency: int = None,
    ):
        """
        Initialize the article processor.
        
        Args:
            llm_parser: LLM parser instance (created if not provided)
            batch_size: Articles per batch
            concurrency: Parallel LLM calls
        """
        self.llm_parser = llm_parser or LLMArticleParser()
        self.batch_size = batch_size or settings.processing.batch_size
        self.concurrency = concurrency or settings.processing.worker_concurrency
        self.metrics = get_metrics()
        
        logger.info(
            "Article processor initialized",
            batch_size=self.batch_size,
            concurrency=self.concurrency,
        )
    
    async def process_pending(
        self,
        limit: Optional[int] = None,
    ) -> Dict[str, Any]:
        """
        Process pending articles from the database.
        
        Args:
            limit: Max articles to process (defaults to batch_size)
        
        Returns:
            Processing statistics
        """
        limit = limit or self.batch_size
        start_time = time.perf_counter()
        
        db_manager = get_db_manager()
        
        async with db_manager.session() as session:
            repo = ArticleRepository(session)
            
            # Fetch pending articles
            pending = await repo.get_pending(
                limit=limit,
                max_attempts=settings.processing.max_retries,
            )
            
            if not pending:
                logger.debug("No pending articles to process")
                return {
                    "processed": 0,
                    "successful": 0,
                    "failed": 0,
                    "duration_ms": 0,
                }
            
            logger.info(f"Processing {len(pending)} pending articles")
            
            # Mark as processing
            article_ids = [a.id for a in pending]
            await repo.mark_processing(article_ids)
        
        # Process articles (outside of initial transaction)
        results = await self._process_articles(pending)
        
        # Update database with results
        async with db_manager.session() as session:
            repo = ArticleRepository(session)
            
            successful = 0
            failed = 0
            
            for article, result in zip(pending, results):
                if result.success:
                    await self._update_article_success(
                        repo, article, result
                    )
                    successful += 1
                else:
                    await self._update_article_failure(
                        repo, article, result
                    )
                    failed += 1
        
        duration_ms = (time.perf_counter() - start_time) * 1000
        
        # Record metrics
        await self.metrics.increment(MetricNames.ARTICLES_PROCESSED, successful)
        await self.metrics.increment(MetricNames.ARTICLES_FAILED, failed)
        
        stats = {
            "processed": len(pending),
            "successful": successful,
            "failed": failed,
            "duration_ms": round(duration_ms, 2),
            "articles_per_minute": round(len(pending) / (duration_ms / 60000), 2),
        }
        
        logger.info("Batch processing completed", **stats)
        
        return stats
    
    async def process_single(
        self,
        article: ArticleInDB,
    ) -> Tuple[bool, Optional[str]]:
        """
        Process a single article.
        
        Args:
            article: Article to process
        
        Returns:
            Tuple of (success, error_message)
        """
        results = await self._process_articles([article])
        result = results[0]
        
        db_manager = get_db_manager()
        async with db_manager.session() as session:
            repo = ArticleRepository(session)
            
            if result.success:
                await self._update_article_success(repo, article, result)
                return True, None
            else:
                await self._update_article_failure(repo, article, result)
                return False, result.error
    
    async def process_by_id(
        self,
        article_id: UUID,
    ) -> Tuple[bool, Optional[str]]:
        """
        Process an article by ID.
        
        Args:
            article_id: Article UUID
        
        Returns:
            Tuple of (success, error_message)
        """
        db_manager = get_db_manager()
        async with db_manager.session() as session:
            repo = ArticleRepository(session)
            article = await repo.get_by_id(article_id)
            
            if not article:
                return False, "Article not found"
            
            if article.processing_status == ProcessingStatus.COMPLETED:
                return True, None  # Already processed
        
        return await self.process_single(article)
    
    async def _process_articles(
        self,
        articles: List[ArticleInDB],
    ) -> List[ParseResult]:
        """
        Process a list of articles through the LLM.
        
        Args:
            articles: Articles to process
        
        Returns:
            List of ParseResults
        """
        # Prepare input for batch parsing
        parse_inputs = []
        for article in articles:
            # Use raw_content for parsing
            content = article.raw_content or article.body
            
            # Build known metadata from pre-extracted fields
            metadata = {}
            if article.title and article.title != "Untitled":
                metadata["title"] = article.title
            if article.publisher:
                metadata["publisher"] = article.publisher
            if article.author:
                metadata["author"] = article.author
            if article.published_date:
                metadata["published_date"] = article.published_date.isoformat()
            
            parse_inputs.append((content, metadata if metadata else None))
        
        # Parse with LLM
        return await self.llm_parser.parse_batch(
            parse_inputs,
            concurrency=self.concurrency,
        )
    
    async def _update_article_success(
        self,
        repo: ArticleRepository,
        article: ArticleInDB,
        result: ParseResult,
    ) -> None:
        """Update article after successful processing."""
        extraction = result.extraction
        
        update = ArticleUpdate(
            publisher=extraction.publisher or article.publisher,
            author=extraction.author or article.author,
            published_date=extraction.published_date or article.published_date,
            title=extraction.title or article.title,
            summary=extraction.summary,
            mentioned_tickers=extraction.mentioned_tickers,
            mentioned_companies=extraction.mentioned_companies,
            mentioned_people=extraction.mentioned_people,
            sentiment=extraction.sentiment,
            sentiment_score=extraction.sentiment_score,
            processing_status=ProcessingStatus.COMPLETED,
            processing_duration_ms=int(result.duration_ms),
            llm_model_used=result.model_used,
            llm_tokens_used=result.tokens_used,
        )
        
        await repo.update(article.id, update)
        
        # Add sector classifications
        if extraction.sectors:
            sector_data = []
            for i, sector_slug in enumerate(extraction.sectors):
                confidence = extraction.sector_confidences.get(sector_slug, 0.9)
                is_primary = (i == 0)
                # Note: Would need to look up sector_id from slug
                # For now, we'll handle this in a separate step
                sector_data.append((sector_slug, confidence, is_primary))
            
            # TODO: Map sector slugs to IDs and call repo.add_sectors()
        
        logger.debug(
            "Article processed successfully",
            article_id=str(article.id),
            sectors=extraction.sectors,
            sentiment=extraction.sentiment.value,
        )
    
    async def _update_article_failure(
        self,
        repo: ArticleRepository,
        article: ArticleInDB,
        result: ParseResult,
    ) -> None:
        """Update article after failed processing."""
        update = ArticleUpdate(
            processing_status=ProcessingStatus.FAILED,
            processing_error=result.error,
            processing_duration_ms=int(result.duration_ms),
        )
        
        await repo.update(article.id, update)
        
        logger.warning(
            "Article processing failed",
            article_id=str(article.id),
            error=result.error,
        )


# =============================================================================
# PROCESSING LOOP
# =============================================================================

class ProcessingLoop:
    """
    Continuous processing loop for background worker.
    
    Continuously fetches and processes pending articles.
    """
    
    def __init__(
        self,
        processor: Optional[ArticleProcessor] = None,
        batch_size: int = None,
        poll_interval: float = 1.0,
    ):
        """
        Initialize the processing loop.
        
        Args:
            processor: Article processor instance
            batch_size: Articles per batch
            poll_interval: Seconds between polls when idle
        """
        self.processor = processor or ArticleProcessor()
        self.batch_size = batch_size or settings.processing.batch_size
        self.poll_interval = poll_interval
        self._running = False
        self._task: Optional[asyncio.Task] = None
    
    async def start(self) -> None:
        """Start the processing loop."""
        if self._running:
            logger.warning("Processing loop already running")
            return
        
        self._running = True
        self._task = asyncio.create_task(self._run_loop())
        logger.info("Processing loop started")
    
    async def stop(self) -> None:
        """Stop the processing loop."""
        self._running = False
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        logger.info("Processing loop stopped")
    
    async def _run_loop(self) -> None:
        """Main processing loop."""
        while self._running:
            try:
                stats = await self.processor.process_pending(
                    limit=self.batch_size
                )
                
                # If no articles processed, wait before polling again
                if stats["processed"] == 0:
                    await asyncio.sleep(self.poll_interval)
                    
            except Exception as e:
                logger.exception("Error in processing loop", error=str(e))
                await asyncio.sleep(self.poll_interval * 2)


# =============================================================================
# CONVENIENCE FUNCTIONS
# =============================================================================

_processor_instance: Optional[ArticleProcessor] = None


def get_processor() -> ArticleProcessor:
    """Get or create the global processor instance."""
    global _processor_instance
    if _processor_instance is None:
        _processor_instance = ArticleProcessor()
    return _processor_instance


async def process_pending_articles(limit: int = None) -> Dict[str, Any]:
    """Convenience function to process pending articles."""
    processor = get_processor()
    return await processor.process_pending(limit)


async def process_article_by_id(article_id: UUID) -> Tuple[bool, Optional[str]]:
    """Convenience function to process a single article."""
    processor = get_processor()
    return await processor.process_by_id(article_id)

