"""
Article API endpoints for Market Firehose System.

Provides endpoints for article ingestion, querying, and management.
"""

from datetime import datetime
from typing import Any, Dict, List, Optional
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, BackgroundTasks
from sqlalchemy.ext.asyncio import AsyncSession

from src.db.database import get_db_session
from src.db.repositories.article_repo import ArticleRepository
from src.models.article import (
    ArticleCreate,
    ArticleBatchCreate,
    ArticleResponse,
    ProcessingStatus,
)
from src.utils.metrics import get_metrics, MetricNames

router = APIRouter(prefix="/articles", tags=["Articles"])


@router.post("", status_code=201)
async def ingest_articles(
    batch: ArticleBatchCreate,
    background_tasks: BackgroundTasks,
    db: AsyncSession = Depends(get_db_session),
) -> Dict[str, Any]:
    """
    Ingest one or more articles for processing.
    
    Articles are queued for LLM processing and will be available
    via the query endpoints once processing is complete.
    
    - **articles**: List of articles to ingest (max 100)
    - **priority**: Processing priority (-10 to 10, higher = faster)
    
    Returns the number of articles ingested and any duplicate count.
    """
    repo = ArticleRepository(db)
    metrics = get_metrics()
    
    created, duplicates = await repo.create_batch(
        batch.articles,
        skip_duplicates=True
    )
    
    # Record metrics
    await metrics.increment(MetricNames.ARTICLES_INGESTED, len(created))
    await metrics.increment(MetricNames.ARTICLES_DUPLICATES, duplicates)
    
    # TODO: Queue articles for processing
    # background_tasks.add_task(queue_for_processing, [a.id for a in created])
    
    return {
        "ingested": len(created),
        "duplicates": duplicates,
        "article_ids": [str(a.id) for a in created],
    }


@router.get("", response_model=Dict[str, Any])
async def list_articles(
    source_id: Optional[UUID] = Query(None, description="Filter by source"),
    sector_id: Optional[int] = Query(None, description="Filter by sector"),
    status: Optional[ProcessingStatus] = Query(None, description="Filter by status"),
    sentiment: Optional[str] = Query(None, description="Filter by sentiment"),
    ticker: Optional[str] = Query(None, description="Filter by ticker"),
    from_date: Optional[datetime] = Query(None, description="Start date"),
    to_date: Optional[datetime] = Query(None, description="End date"),
    limit: int = Query(50, ge=1, le=100, description="Page size"),
    offset: int = Query(0, ge=0, description="Offset"),
    db: AsyncSession = Depends(get_db_session),
) -> Dict[str, Any]:
    """
    Query articles with filtering and pagination.
    
    Supports filtering by:
    - Source
    - Sector
    - Processing status
    - Sentiment
    - Ticker mentions
    - Date range
    
    Returns paginated results with total count.
    """
    repo = ArticleRepository(db)
    
    articles, total = await repo.list_articles(
        source_id=source_id,
        sector_id=sector_id,
        status=status,
        sentiment=sentiment,
        ticker=ticker,
        from_date=from_date,
        to_date=to_date,
        limit=limit,
        offset=offset,
    )
    
    return {
        "articles": [a.model_dump() for a in articles],
        "total": total,
        "limit": limit,
        "offset": offset,
        "has_more": offset + len(articles) < total,
    }


@router.get("/{article_id}", response_model=ArticleResponse)
async def get_article(
    article_id: UUID,
    db: AsyncSession = Depends(get_db_session),
) -> ArticleResponse:
    """
    Get a single article by ID.
    
    Returns the full article with all extracted fields and sector classifications.
    """
    repo = ArticleRepository(db)
    article = await repo.get_by_id(article_id)
    
    if not article:
        raise HTTPException(status_code=404, detail="Article not found")
    
    # Convert to response model
    # Note: Would need to fetch sectors separately in production
    return ArticleResponse(
        id=article.id,
        source_id=article.source_id,
        publisher=article.publisher,
        author=article.author,
        published_date=article.published_date,
        title=article.title,
        body=article.body,
        summary=article.summary,
        external_url=article.external_url,
        mentioned_tickers=article.mentioned_tickers,
        mentioned_companies=article.mentioned_companies,
        mentioned_people=article.mentioned_people,
        sectors=[],  # TODO: Fetch from article_sectors
        sentiment=article.sentiment,
        sentiment_score=article.sentiment_score,
        processing_status=article.processing_status,
        ingested_at=article.ingested_at,
        processed_at=article.processed_at,
    )


@router.get("/stats/summary")
async def get_article_stats(
    hours: int = Query(24, ge=1, le=168, description="Hours to look back"),
    db: AsyncSession = Depends(get_db_session),
) -> Dict[str, Any]:
    """
    Get article processing statistics.
    
    Returns counts by status, average processing time, and throughput.
    """
    repo = ArticleRepository(db)
    stats = await repo.get_stats(hours=hours)
    
    return {
        "period_hours": hours,
        **stats,
    }

