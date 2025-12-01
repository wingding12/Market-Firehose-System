"""
Article repository for Market Firehose System.

Provides data access methods for articles with optimized queries
for high-throughput operations.
"""

import hashlib
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Tuple
from uuid import UUID, uuid4

from sqlalchemy import text, and_, or_
from sqlalchemy.ext.asyncio import AsyncSession
import structlog

from src.models.article import (
    ArticleCreate,
    ArticleInDB,
    ArticleUpdate,
    ArticleResponse,
    ArticleSectorRelation,
    ProcessingStatus,
)

logger = structlog.get_logger(__name__)


class ArticleRepository:
    """
    Repository for article data access.
    
    Optimized for high-throughput ingestion and querying.
    """
    
    def __init__(self, session: AsyncSession):
        """Initialize with database session."""
        self.session = session
    
    @staticmethod
    def generate_fingerprint(content: str) -> str:
        """Generate content fingerprint for deduplication."""
        # Normalize content and generate SHA-256 hash
        normalized = content.lower().strip()
        return hashlib.sha256(normalized.encode()).hexdigest()[:64]
    
    async def create(self, article: ArticleCreate) -> ArticleInDB:
        """
        Create a new article.
        
        Args:
            article: Article creation data
        
        Returns:
            Created article with ID
        """
        article_id = uuid4()
        fingerprint = self.generate_fingerprint(article.raw_content)
        
        query = text("""
            INSERT INTO articles (
                id, source_id, external_id, external_url, fingerprint,
                title, body, publisher, author, published_date,
                raw_content, raw_html, raw_metadata,
                processing_status, ingested_at, created_at, updated_at
            ) VALUES (
                :id, :source_id, :external_id, :external_url, :fingerprint,
                :title, :body, :publisher, :author, :published_date,
                :raw_content, :raw_html, :raw_metadata::jsonb,
                :processing_status, NOW(), NOW(), NOW()
            )
            ON CONFLICT (fingerprint) DO NOTHING
            RETURNING *
        """)
        
        params = {
            "id": str(article_id),
            "source_id": str(article.source_id) if article.source_id else None,
            "external_id": article.external_id,
            "external_url": article.external_url,
            "fingerprint": fingerprint,
            "title": article.title or "Untitled",
            "body": article.raw_content,  # Will be replaced after processing
            "publisher": article.publisher,
            "author": article.author,
            "published_date": article.published_date,
            "raw_content": article.raw_content,
            "raw_html": article.raw_html,
            "raw_metadata": str(article.raw_metadata or {}),
            "processing_status": ProcessingStatus.PENDING.value,
        }
        
        result = await self.session.execute(query, params)
        row = result.fetchone()
        
        if row is None:
            # Duplicate detected, fetch existing
            logger.info("Duplicate article detected", fingerprint=fingerprint)
            return await self.get_by_fingerprint(fingerprint)
        
        return self._row_to_article(row)
    
    async def create_batch(
        self, 
        articles: List[ArticleCreate],
        skip_duplicates: bool = True
    ) -> Tuple[List[ArticleInDB], int]:
        """
        Create multiple articles in a single transaction.
        
        Args:
            articles: List of articles to create
            skip_duplicates: Skip duplicate articles instead of raising error
        
        Returns:
            Tuple of (created articles, duplicate count)
        """
        created = []
        duplicates = 0
        
        for article in articles:
            try:
                result = await self.create(article)
                if result:
                    created.append(result)
            except Exception as e:
                if "duplicate" in str(e).lower():
                    duplicates += 1
                else:
                    raise
        
        logger.info(
            "Batch insert completed",
            total=len(articles),
            created=len(created),
            duplicates=duplicates,
        )
        
        return created, duplicates
    
    async def get_by_id(self, article_id: UUID) -> Optional[ArticleInDB]:
        """Get article by ID."""
        query = text("SELECT * FROM articles WHERE id = :id")
        result = await self.session.execute(query, {"id": str(article_id)})
        row = result.fetchone()
        return self._row_to_article(row) if row else None
    
    async def get_by_fingerprint(self, fingerprint: str) -> Optional[ArticleInDB]:
        """Get article by content fingerprint."""
        query = text("SELECT * FROM articles WHERE fingerprint = :fingerprint")
        result = await self.session.execute(query, {"fingerprint": fingerprint})
        row = result.fetchone()
        return self._row_to_article(row) if row else None
    
    async def update(
        self, 
        article_id: UUID, 
        update: ArticleUpdate
    ) -> Optional[ArticleInDB]:
        """
        Update an article.
        
        Args:
            article_id: Article ID to update
            update: Fields to update
        
        Returns:
            Updated article or None if not found
        """
        # Build dynamic update query
        update_fields = []
        params = {"id": str(article_id)}
        
        update_data = update.model_dump(exclude_unset=True)
        for field, value in update_data.items():
            if value is not None:
                if field == "mentioned_tickers":
                    update_fields.append(f"{field} = :{field}::varchar[]")
                    params[field] = value
                elif field == "mentioned_companies" or field == "mentioned_people":
                    update_fields.append(f"{field} = :{field}::text[]")
                    params[field] = value
                elif field == "processing_status":
                    update_fields.append(f"{field} = :{field}")
                    params[field] = value.value if hasattr(value, 'value') else value
                elif field == "sentiment":
                    update_fields.append(f"{field} = :{field}")
                    params[field] = value.value if hasattr(value, 'value') else value
                else:
                    update_fields.append(f"{field} = :{field}")
                    params[field] = value
        
        if not update_fields:
            return await self.get_by_id(article_id)
        
        update_fields.append("updated_at = NOW()")
        
        if "processing_status" in update_data:
            if update_data["processing_status"] == ProcessingStatus.COMPLETED:
                update_fields.append("processed_at = NOW()")
        
        query = text(f"""
            UPDATE articles 
            SET {', '.join(update_fields)}
            WHERE id = :id
            RETURNING *
        """)
        
        result = await self.session.execute(query, params)
        row = result.fetchone()
        return self._row_to_article(row) if row else None
    
    async def get_pending(
        self, 
        limit: int = 100,
        max_attempts: int = 3
    ) -> List[ArticleInDB]:
        """
        Get articles pending processing.
        
        Args:
            limit: Maximum articles to return
            max_attempts: Max processing attempts
        
        Returns:
            List of pending articles
        """
        query = text("""
            SELECT * FROM articles
            WHERE processing_status IN ('pending', 'failed')
            AND processing_attempts < :max_attempts
            ORDER BY 
                CASE WHEN processing_status = 'pending' THEN 0 ELSE 1 END,
                ingested_at ASC
            LIMIT :limit
        """)
        
        result = await self.session.execute(query, {
            "limit": limit,
            "max_attempts": max_attempts,
        })
        
        return [self._row_to_article(row) for row in result.fetchall()]
    
    async def mark_processing(self, article_ids: List[UUID]) -> int:
        """
        Mark articles as processing (lock for processing).
        
        Args:
            article_ids: Article IDs to mark
        
        Returns:
            Number of articles marked
        """
        if not article_ids:
            return 0
        
        query = text("""
            UPDATE articles
            SET 
                processing_status = 'processing',
                processing_attempts = processing_attempts + 1,
                updated_at = NOW()
            WHERE id = ANY(:ids)
            AND processing_status IN ('pending', 'failed')
        """)
        
        result = await self.session.execute(query, {
            "ids": [str(id) for id in article_ids],
        })
        
        return result.rowcount
    
    async def list_articles(
        self,
        source_id: Optional[UUID] = None,
        sector_id: Optional[int] = None,
        status: Optional[ProcessingStatus] = None,
        sentiment: Optional[str] = None,
        ticker: Optional[str] = None,
        from_date: Optional[datetime] = None,
        to_date: Optional[datetime] = None,
        limit: int = 50,
        offset: int = 0,
        order_by: str = "ingested_at",
        order_desc: bool = True,
    ) -> Tuple[List[ArticleResponse], int]:
        """
        List articles with filtering and pagination.
        
        Returns:
            Tuple of (articles, total_count)
        """
        # Build WHERE conditions
        conditions = ["1=1"]
        params: Dict[str, Any] = {
            "limit": limit,
            "offset": offset,
        }
        
        if source_id:
            conditions.append("a.source_id = :source_id")
            params["source_id"] = str(source_id)
        
        if status:
            conditions.append("a.processing_status = :status")
            params["status"] = status.value
        
        if sentiment:
            conditions.append("a.sentiment = :sentiment")
            params["sentiment"] = sentiment
        
        if ticker:
            conditions.append(":ticker = ANY(a.mentioned_tickers)")
            params["ticker"] = ticker.upper()
        
        if from_date:
            conditions.append("a.published_date >= :from_date")
            params["from_date"] = from_date
        
        if to_date:
            conditions.append("a.published_date <= :to_date")
            params["to_date"] = to_date
        
        where_clause = " AND ".join(conditions)
        order_direction = "DESC" if order_desc else "ASC"
        
        # Get articles with sector info
        if sector_id:
            query = text(f"""
                SELECT a.*, 
                    array_agg(json_build_object(
                        'sector_id', s.id,
                        'sector_name', s.name,
                        'sector_slug', s.slug,
                        'confidence', asec.confidence,
                        'is_primary', asec.is_primary
                    )) FILTER (WHERE s.id IS NOT NULL) as sectors
                FROM articles a
                LEFT JOIN article_sectors asec ON a.id = asec.article_id
                LEFT JOIN sectors s ON asec.sector_id = s.id
                WHERE {where_clause}
                AND asec.sector_id = :sector_id
                GROUP BY a.id
                ORDER BY a.{order_by} {order_direction}
                LIMIT :limit OFFSET :offset
            """)
            params["sector_id"] = sector_id
        else:
            query = text(f"""
                SELECT a.*, 
                    array_agg(json_build_object(
                        'sector_id', s.id,
                        'sector_name', s.name,
                        'sector_slug', s.slug,
                        'confidence', asec.confidence,
                        'is_primary', asec.is_primary
                    )) FILTER (WHERE s.id IS NOT NULL) as sectors
                FROM articles a
                LEFT JOIN article_sectors asec ON a.id = asec.article_id
                LEFT JOIN sectors s ON asec.sector_id = s.id
                WHERE {where_clause}
                GROUP BY a.id
                ORDER BY a.{order_by} {order_direction}
                LIMIT :limit OFFSET :offset
            """)
        
        result = await self.session.execute(query, params)
        rows = result.fetchall()
        
        # Get total count
        count_query = text(f"""
            SELECT COUNT(DISTINCT a.id) 
            FROM articles a
            LEFT JOIN article_sectors asec ON a.id = asec.article_id
            WHERE {where_clause}
            {"AND asec.sector_id = :sector_id" if sector_id else ""}
        """)
        count_result = await self.session.execute(count_query, params)
        total_count = count_result.scalar() or 0
        
        articles = [self._row_to_response(row) for row in rows]
        return articles, total_count
    
    async def add_sectors(
        self,
        article_id: UUID,
        sectors: List[Tuple[int, float, bool]],  # (sector_id, confidence, is_primary)
    ) -> None:
        """
        Add sector classifications to an article.
        
        Args:
            article_id: Article ID
            sectors: List of (sector_id, confidence, is_primary) tuples
        """
        if not sectors:
            return
        
        # Clear existing sectors
        await self.session.execute(
            text("DELETE FROM article_sectors WHERE article_id = :article_id"),
            {"article_id": str(article_id)}
        )
        
        # Insert new sectors
        values = []
        for sector_id, confidence, is_primary in sectors:
            values.append(f"('{article_id}', {sector_id}, {confidence}, {is_primary})")
        
        query = text(f"""
            INSERT INTO article_sectors (article_id, sector_id, confidence, is_primary)
            VALUES {', '.join(values)}
        """)
        
        await self.session.execute(query)
    
    async def get_stats(
        self,
        hours: int = 24
    ) -> Dict[str, Any]:
        """Get article processing statistics."""
        cutoff = datetime.utcnow() - timedelta(hours=hours)
        
        query = text("""
            SELECT
                COUNT(*) as total,
                COUNT(*) FILTER (WHERE processing_status = 'completed') as completed,
                COUNT(*) FILTER (WHERE processing_status = 'failed') as failed,
                COUNT(*) FILTER (WHERE processing_status = 'pending') as pending,
                COUNT(*) FILTER (WHERE processing_status = 'processing') as processing,
                AVG(processing_duration_ms) FILTER (WHERE processing_status = 'completed') as avg_duration_ms,
                COUNT(*) FILTER (WHERE ingested_at >= :cutoff) as recent_count
            FROM articles
        """)
        
        result = await self.session.execute(query, {"cutoff": cutoff})
        row = result.fetchone()
        
        return {
            "total": row[0],
            "completed": row[1],
            "failed": row[2],
            "pending": row[3],
            "processing": row[4],
            "avg_duration_ms": float(row[5]) if row[5] else 0,
            "last_24h_count": row[6],
        }
    
    def _row_to_article(self, row) -> ArticleInDB:
        """Convert database row to ArticleInDB model."""
        return ArticleInDB(
            id=row.id,
            source_id=row.source_id,
            external_id=row.external_id,
            external_url=row.external_url,
            fingerprint=row.fingerprint,
            publisher=row.publisher,
            author=row.author,
            published_date=row.published_date,
            title=row.title,
            body=row.body,
            summary=row.summary,
            mentioned_tickers=row.mentioned_tickers or [],
            mentioned_companies=row.mentioned_companies or [],
            mentioned_people=row.mentioned_people or [],
            sentiment=row.sentiment,
            sentiment_score=row.sentiment_score,
            raw_content=row.raw_content,
            raw_html=row.raw_html,
            raw_metadata=row.raw_metadata or {},
            processing_status=ProcessingStatus(row.processing_status),
            processing_error=row.processing_error,
            processing_attempts=row.processing_attempts,
            processing_duration_ms=row.processing_duration_ms,
            processed_at=row.processed_at,
            llm_model_used=row.llm_model_used,
            llm_tokens_used=row.llm_tokens_used,
            ingested_at=row.ingested_at,
            created_at=row.created_at,
            updated_at=row.updated_at,
        )
    
    def _row_to_response(self, row) -> ArticleResponse:
        """Convert database row to ArticleResponse model."""
        sectors = []
        if hasattr(row, 'sectors') and row.sectors:
            for s in row.sectors:
                if s and s.get('sector_id'):
                    sectors.append(ArticleSectorRelation(
                        sector_id=s['sector_id'],
                        sector_name=s['sector_name'],
                        sector_slug=s['sector_slug'],
                        confidence=s['confidence'] or 1.0,
                        is_primary=s['is_primary'] or False,
                    ))
        
        return ArticleResponse(
            id=row.id,
            source_id=row.source_id,
            publisher=row.publisher,
            author=row.author,
            published_date=row.published_date,
            title=row.title,
            body=row.body,
            summary=row.summary,
            external_url=row.external_url,
            mentioned_tickers=row.mentioned_tickers or [],
            mentioned_companies=row.mentioned_companies or [],
            mentioned_people=row.mentioned_people or [],
            sectors=sectors,
            sentiment=row.sentiment,
            sentiment_score=row.sentiment_score,
            processing_status=ProcessingStatus(row.processing_status),
            ingested_at=row.ingested_at,
            processed_at=row.processed_at,
        )

