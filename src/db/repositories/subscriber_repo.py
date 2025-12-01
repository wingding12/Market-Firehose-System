"""
Subscriber repository for Market Firehose System.

Provides data access methods for pub/sub subscribers.
"""

import hashlib
import secrets
from datetime import datetime
from typing import Any, Dict, List, Optional
from uuid import UUID, uuid4

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession
import structlog

from src.models.subscriber import (
    SubscriberCreate,
    SubscriberUpdate,
    SubscriberInDB,
    SubscriptionType,
    DeliveryLog,
    DeliveryStatus,
    SubscriberStats,
)

logger = structlog.get_logger(__name__)


class SubscriberRepository:
    """Repository for subscriber data access."""
    
    def __init__(self, session: AsyncSession):
        """Initialize with database session."""
        self.session = session
    
    @staticmethod
    def generate_api_key() -> tuple[str, str]:
        """Generate API key and its hash."""
        api_key = secrets.token_urlsafe(32)
        api_key_hash = hashlib.sha256(api_key.encode()).hexdigest()
        return api_key, api_key_hash
    
    async def create(
        self, 
        subscriber: SubscriberCreate,
        generate_key: bool = True
    ) -> tuple[SubscriberInDB, Optional[str]]:
        """
        Create a new subscriber.
        
        Returns:
            Tuple of (subscriber, api_key) - api_key only returned on creation
        """
        subscriber_id = uuid4()
        api_key = None
        api_key_hash = None
        
        if generate_key:
            api_key, api_key_hash = self.generate_api_key()
        
        import json
        query = text("""
            INSERT INTO subscribers (
                id, name, subscription_type, config,
                sector_filters, source_filters, sentiment_filter, min_confidence,
                is_active, api_key_hash, created_at, updated_at
            ) VALUES (
                :id, :name, :subscription_type, :config::jsonb,
                :sector_filters, :source_filters, :sentiment_filter, :min_confidence,
                :is_active, :api_key_hash, NOW(), NOW()
            )
            RETURNING *
        """)
        
        result = await self.session.execute(query, {
            "id": str(subscriber_id),
            "name": subscriber.name,
            "subscription_type": subscriber.subscription_type.value,
            "config": json.dumps(subscriber.config),
            "sector_filters": subscriber.filters.sector_filters or [],
            "source_filters": [str(s) for s in (subscriber.filters.source_filters or [])],
            "sentiment_filter": subscriber.filters.sentiment_filter,
            "min_confidence": subscriber.filters.min_confidence,
            "is_active": subscriber.is_active,
            "api_key_hash": api_key_hash,
        })
        
        row = result.fetchone()
        return self._row_to_subscriber(row), api_key
    
    async def get_by_id(self, subscriber_id: UUID) -> Optional[SubscriberInDB]:
        """Get subscriber by ID."""
        query = text("SELECT * FROM subscribers WHERE id = :id")
        result = await self.session.execute(query, {"id": str(subscriber_id)})
        row = result.fetchone()
        return self._row_to_subscriber(row) if row else None
    
    async def get_by_api_key(self, api_key: str) -> Optional[SubscriberInDB]:
        """Get subscriber by API key."""
        api_key_hash = hashlib.sha256(api_key.encode()).hexdigest()
        query = text("SELECT * FROM subscribers WHERE api_key_hash = :hash")
        result = await self.session.execute(query, {"hash": api_key_hash})
        row = result.fetchone()
        return self._row_to_subscriber(row) if row else None
    
    async def update(
        self,
        subscriber_id: UUID,
        update: SubscriberUpdate
    ) -> Optional[SubscriberInDB]:
        """Update a subscriber."""
        update_fields = []
        params = {"id": str(subscriber_id)}
        
        update_data = update.model_dump(exclude_unset=True)
        
        import json
        for field, value in update_data.items():
            if value is not None:
                if field == "config":
                    update_fields.append(f"{field} = :{field}::jsonb")
                    params[field] = json.dumps(value)
                elif field == "filters":
                    # Handle nested filters
                    if value.sector_filters is not None:
                        update_fields.append("sector_filters = :sector_filters")
                        params["sector_filters"] = value.sector_filters
                    if value.source_filters is not None:
                        update_fields.append("source_filters = :source_filters")
                        params["source_filters"] = [str(s) for s in value.source_filters]
                    if value.sentiment_filter is not None:
                        update_fields.append("sentiment_filter = :sentiment_filter")
                        params["sentiment_filter"] = value.sentiment_filter
                    if value.min_confidence is not None:
                        update_fields.append("min_confidence = :min_confidence")
                        params["min_confidence"] = value.min_confidence
                else:
                    update_fields.append(f"{field} = :{field}")
                    params[field] = value
        
        if not update_fields:
            return await self.get_by_id(subscriber_id)
        
        update_fields.append("updated_at = NOW()")
        
        query = text(f"""
            UPDATE subscribers 
            SET {', '.join(update_fields)}
            WHERE id = :id
            RETURNING *
        """)
        
        result = await self.session.execute(query, params)
        row = result.fetchone()
        return self._row_to_subscriber(row) if row else None
    
    async def delete(self, subscriber_id: UUID) -> bool:
        """Delete a subscriber."""
        query = text("DELETE FROM subscribers WHERE id = :id")
        result = await self.session.execute(query, {"id": str(subscriber_id)})
        return result.rowcount > 0
    
    async def list_subscribers(
        self,
        subscription_type: Optional[SubscriptionType] = None,
        is_active: Optional[bool] = None,
        limit: int = 100,
        offset: int = 0,
    ) -> List[SubscriberInDB]:
        """List subscribers with filtering."""
        conditions = ["1=1"]
        params: Dict[str, Any] = {"limit": limit, "offset": offset}
        
        if subscription_type:
            conditions.append("subscription_type = :subscription_type")
            params["subscription_type"] = subscription_type.value
        
        if is_active is not None:
            conditions.append("is_active = :is_active")
            params["is_active"] = is_active
        
        where_clause = " AND ".join(conditions)
        
        query = text(f"""
            SELECT * FROM subscribers
            WHERE {where_clause}
            ORDER BY name ASC
            LIMIT :limit OFFSET :offset
        """)
        
        result = await self.session.execute(query, params)
        return [self._row_to_subscriber(row) for row in result.fetchall()]
    
    async def get_active_for_article(
        self,
        article_sectors: List[int],
        source_id: Optional[UUID] = None,
        sentiment: Optional[str] = None,
    ) -> List[SubscriberInDB]:
        """Get active subscribers that should receive an article."""
        query = text("""
            SELECT * FROM subscribers
            WHERE is_active = TRUE
            AND (
                cardinality(sector_filters) = 0 
                OR sector_filters && :sectors
            )
            AND (
                cardinality(source_filters) = 0
                OR :source_id = ANY(source_filters)
            )
            AND (
                sentiment_filter IS NULL
                OR sentiment_filter = :sentiment
            )
        """)
        
        result = await self.session.execute(query, {
            "sectors": article_sectors,
            "source_id": str(source_id) if source_id else None,
            "sentiment": sentiment,
        })
        
        return [self._row_to_subscriber(row) for row in result.fetchall()]
    
    async def log_delivery(
        self,
        subscriber_id: UUID,
        article_id: UUID,
        status: DeliveryStatus,
        response_code: Optional[int] = None,
        error_message: Optional[str] = None,
    ) -> DeliveryLog:
        """Log an article delivery attempt."""
        log_id = uuid4()
        
        query = text("""
            INSERT INTO delivery_log (
                id, subscriber_id, article_id, status,
                response_code, error_message, queued_at,
                delivered_at, attempt_count
            ) VALUES (
                :id, :subscriber_id, :article_id, :status,
                :response_code, :error_message, NOW(),
                CASE WHEN :status = 'delivered' THEN NOW() ELSE NULL END,
                1
            )
            RETURNING *
        """)
        
        result = await self.session.execute(query, {
            "id": str(log_id),
            "subscriber_id": str(subscriber_id),
            "article_id": str(article_id),
            "status": status.value,
            "response_code": response_code,
            "error_message": error_message,
        })
        
        row = result.fetchone()
        
        # Update subscriber stats
        if status == DeliveryStatus.DELIVERED:
            await self.session.execute(text("""
                UPDATE subscribers SET
                    last_delivery_at = NOW(),
                    delivery_count = delivery_count + 1,
                    updated_at = NOW()
                WHERE id = :id
            """), {"id": str(subscriber_id)})
        elif status == DeliveryStatus.FAILED:
            await self.session.execute(text("""
                UPDATE subscribers SET
                    error_count = error_count + 1,
                    last_error = :error,
                    updated_at = NOW()
                WHERE id = :id
            """), {"id": str(subscriber_id), "error": error_message})
        
        return DeliveryLog(
            id=row.id,
            subscriber_id=row.subscriber_id,
            article_id=row.article_id,
            status=DeliveryStatus(row.status),
            queued_at=row.queued_at,
            delivered_at=row.delivered_at,
            response_code=row.response_code,
            error_message=row.error_message,
            attempt_count=row.attempt_count,
        )
    
    async def get_stats(self, subscriber_id: UUID) -> Optional[SubscriberStats]:
        """Get subscriber statistics."""
        query = text("""
            SELECT 
                s.*,
                COUNT(d.id) as total_deliveries,
                COUNT(d.id) FILTER (
                    WHERE d.queued_at >= NOW() - INTERVAL '24 hours'
                ) as deliveries_today,
                COUNT(d.id) FILTER (
                    WHERE d.queued_at >= NOW() - INTERVAL '1 hour'
                ) as deliveries_this_hour,
                AVG(EXTRACT(EPOCH FROM (d.delivered_at - d.queued_at)) * 1000) 
                    FILTER (WHERE d.status = 'delivered') as avg_latency_ms
            FROM subscribers s
            LEFT JOIN delivery_log d ON s.id = d.subscriber_id
            WHERE s.id = :id
            GROUP BY s.id
        """)
        
        result = await self.session.execute(query, {"id": str(subscriber_id)})
        row = result.fetchone()
        
        if not row:
            return None
        
        error_rate = row.error_count / max(row.delivery_count, 1)
        
        return SubscriberStats(
            subscriber_id=row.id,
            subscriber_name=row.name,
            subscription_type=SubscriptionType(row.subscription_type),
            is_active=row.is_active,
            total_deliveries=row.total_deliveries,
            deliveries_today=row.deliveries_today,
            deliveries_this_hour=row.deliveries_this_hour,
            error_count=row.error_count,
            error_rate=error_rate,
            last_error=row.last_error,
            last_delivery_at=row.last_delivery_at,
            avg_delivery_latency_ms=float(row.avg_latency_ms) if row.avg_latency_ms else 0,
        )
    
    def _row_to_subscriber(self, row) -> SubscriberInDB:
        """Convert database row to SubscriberInDB model."""
        return SubscriberInDB(
            id=row.id,
            name=row.name,
            subscription_type=SubscriptionType(row.subscription_type),
            config=row.config or {},
            is_active=row.is_active,
            sector_filters=row.sector_filters or [],
            source_filters=[UUID(s) for s in (row.source_filters or [])],
            sentiment_filter=row.sentiment_filter,
            min_confidence=row.min_confidence or 0.0,
            last_delivery_at=row.last_delivery_at,
            delivery_count=row.delivery_count,
            error_count=row.error_count,
            last_error=row.last_error,
            api_key_hash=row.api_key_hash,
            created_at=row.created_at,
            updated_at=row.updated_at,
        )

