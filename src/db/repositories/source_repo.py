"""
Source repository for Market Firehose System.

Provides data access methods for article sources.
"""

from datetime import datetime
from typing import Any, Dict, List, Optional
from uuid import UUID, uuid4

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession
import structlog

from src.models.source import (
    SourceCreate,
    SourceUpdate,
    SourceInDB,
    SourceType,
    SourceStats,
)

logger = structlog.get_logger(__name__)


class SourceRepository:
    """Repository for source data access."""
    
    def __init__(self, session: AsyncSession):
        """Initialize with database session."""
        self.session = session
    
    async def create(self, source: SourceCreate) -> SourceInDB:
        """Create a new source."""
        source_id = uuid4()
        
        query = text("""
            INSERT INTO sources (
                id, name, source_type, url, config, 
                is_active, priority, created_at, updated_at
            ) VALUES (
                :id, :name, :source_type, :url, :config::jsonb,
                :is_active, :priority, NOW(), NOW()
            )
            RETURNING *
        """)
        
        import json
        result = await self.session.execute(query, {
            "id": str(source_id),
            "name": source.name,
            "source_type": source.source_type.value,
            "url": source.url,
            "config": json.dumps(source.config),
            "is_active": source.is_active,
            "priority": source.priority,
        })
        
        row = result.fetchone()
        return self._row_to_source(row)
    
    async def get_by_id(self, source_id: UUID) -> Optional[SourceInDB]:
        """Get source by ID."""
        query = text("SELECT * FROM sources WHERE id = :id")
        result = await self.session.execute(query, {"id": str(source_id)})
        row = result.fetchone()
        return self._row_to_source(row) if row else None
    
    async def get_by_name(self, name: str) -> Optional[SourceInDB]:
        """Get source by name."""
        query = text("SELECT * FROM sources WHERE name = :name")
        result = await self.session.execute(query, {"name": name})
        row = result.fetchone()
        return self._row_to_source(row) if row else None
    
    async def update(
        self, 
        source_id: UUID, 
        update: SourceUpdate
    ) -> Optional[SourceInDB]:
        """Update a source."""
        update_fields = []
        params = {"id": str(source_id)}
        
        update_data = update.model_dump(exclude_unset=True)
        
        import json
        for field, value in update_data.items():
            if value is not None:
                if field == "config":
                    update_fields.append(f"{field} = :{field}::jsonb")
                    params[field] = json.dumps(value)
                else:
                    update_fields.append(f"{field} = :{field}")
                    params[field] = value
        
        if not update_fields:
            return await self.get_by_id(source_id)
        
        update_fields.append("updated_at = NOW()")
        
        query = text(f"""
            UPDATE sources 
            SET {', '.join(update_fields)}
            WHERE id = :id
            RETURNING *
        """)
        
        result = await self.session.execute(query, params)
        row = result.fetchone()
        return self._row_to_source(row) if row else None
    
    async def delete(self, source_id: UUID) -> bool:
        """Delete a source."""
        query = text("DELETE FROM sources WHERE id = :id")
        result = await self.session.execute(query, {"id": str(source_id)})
        return result.rowcount > 0
    
    async def list_sources(
        self,
        source_type: Optional[SourceType] = None,
        is_active: Optional[bool] = None,
        limit: int = 100,
        offset: int = 0,
    ) -> List[SourceInDB]:
        """List sources with filtering."""
        conditions = ["1=1"]
        params: Dict[str, Any] = {"limit": limit, "offset": offset}
        
        if source_type:
            conditions.append("source_type = :source_type")
            params["source_type"] = source_type.value
        
        if is_active is not None:
            conditions.append("is_active = :is_active")
            params["is_active"] = is_active
        
        where_clause = " AND ".join(conditions)
        
        query = text(f"""
            SELECT * FROM sources
            WHERE {where_clause}
            ORDER BY priority DESC, name ASC
            LIMIT :limit OFFSET :offset
        """)
        
        result = await self.session.execute(query, params)
        return [self._row_to_source(row) for row in result.fetchall()]
    
    async def get_active_for_polling(self) -> List[SourceInDB]:
        """Get active sources that need polling."""
        query = text("""
            SELECT * FROM sources
            WHERE is_active = TRUE
            AND source_type IN ('rss', 'api', 'scraper')
            ORDER BY priority DESC, last_polled_at ASC NULLS FIRST
        """)
        
        result = await self.session.execute(query)
        return [self._row_to_source(row) for row in result.fetchall()]
    
    async def update_poll_status(
        self,
        source_id: UUID,
        success: bool,
        article_count: int = 0,
        error: Optional[str] = None,
    ) -> None:
        """Update source after polling."""
        if success:
            query = text("""
                UPDATE sources SET
                    last_polled_at = NOW(),
                    last_article_at = CASE WHEN :article_count > 0 THEN NOW() ELSE last_article_at END,
                    article_count = article_count + :article_count,
                    updated_at = NOW()
                WHERE id = :id
            """)
            params = {
                "id": str(source_id),
                "article_count": article_count,
            }
        else:
            query = text("""
                UPDATE sources SET
                    last_polled_at = NOW(),
                    error_count = error_count + 1,
                    last_error = :error,
                    updated_at = NOW()
                WHERE id = :id
            """)
            params = {
                "id": str(source_id),
                "error": error,
            }
        
        await self.session.execute(query, params)
    
    async def get_stats(self, source_id: UUID) -> Optional[SourceStats]:
        """Get source statistics."""
        query = text("""
            SELECT 
                s.*,
                COUNT(a.id) as total_articles,
                COUNT(a.id) FILTER (
                    WHERE a.ingested_at >= NOW() - INTERVAL '24 hours'
                ) as articles_today,
                COUNT(a.id) FILTER (
                    WHERE a.ingested_at >= NOW() - INTERVAL '1 hour'
                ) as articles_this_hour
            FROM sources s
            LEFT JOIN articles a ON s.id = a.source_id
            WHERE s.id = :id
            GROUP BY s.id
        """)
        
        result = await self.session.execute(query, {"id": str(source_id)})
        row = result.fetchone()
        
        if not row:
            return None
        
        error_rate = row.error_count / max(row.article_count, 1)
        
        return SourceStats(
            source_id=row.id,
            source_name=row.name,
            source_type=SourceType(row.source_type),
            is_active=row.is_active,
            total_articles=row.total_articles,
            articles_today=row.articles_today,
            articles_this_hour=row.articles_this_hour,
            error_count=row.error_count,
            error_rate=error_rate,
            last_error=row.last_error,
            last_polled_at=row.last_polled_at,
            last_article_at=row.last_article_at,
            avg_articles_per_hour=row.articles_today / 24 if row.articles_today else 0,
        )
    
    def _row_to_source(self, row) -> SourceInDB:
        """Convert database row to SourceInDB model."""
        return SourceInDB(
            id=row.id,
            name=row.name,
            source_type=SourceType(row.source_type),
            url=row.url,
            config=row.config or {},
            is_active=row.is_active,
            priority=row.priority,
            last_polled_at=row.last_polled_at,
            last_article_at=row.last_article_at,
            article_count=row.article_count,
            error_count=row.error_count,
            last_error=row.last_error,
            created_at=row.created_at,
            updated_at=row.updated_at,
        )

