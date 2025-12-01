"""
Pub/Sub Publisher for Market Firehose System.

Distributes processed articles to subscribers via:
- WebSocket connections
- Webhook callbacks
- Redis queues
"""

import asyncio
import json
from datetime import datetime
from typing import Any, Dict, List, Optional, Set
from uuid import UUID

import aiohttp
import redis.asyncio as redis
import structlog

from src.config import settings
from src.db.database import get_db_manager
from src.db.repositories.subscriber_repo import SubscriberRepository
from src.models.article import ArticleResponse
from src.models.subscriber import (
    SubscriberInDB,
    SubscriptionType,
    DeliveryStatus,
)
from src.utils.metrics import get_metrics, MetricNames

logger = structlog.get_logger(__name__)


class ArticlePublisher:
    """
    Publishes processed articles to subscribers.
    
    Features:
    - Async delivery to multiple subscribers
    - Webhook retry with exponential backoff
    - WebSocket broadcast
    - Redis queue for async consumers
    - Delivery logging
    """
    
    # Redis pub/sub channel
    PUBSUB_CHANNEL = "firehose:articles"
    
    def __init__(
        self,
        redis_url: Optional[str] = None,
    ):
        """
        Initialize the publisher.
        
        Args:
            redis_url: Redis connection URL
        """
        self.redis_url = redis_url or settings.redis.url
        
        self._redis: Optional[redis.Redis] = None
        self._http_session: Optional[aiohttp.ClientSession] = None
        self._websocket_connections: Dict[UUID, Set[Any]] = {}  # subscriber_id -> connections
        
        self.metrics = get_metrics()
    
    async def initialize(self) -> None:
        """Initialize connections."""
        self._redis = redis.from_url(self.redis_url, decode_responses=True)
        self._http_session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=30)
        )
        logger.info("Publisher initialized")
    
    async def close(self) -> None:
        """Close connections."""
        if self._redis:
            await self._redis.close()
        if self._http_session:
            await self._http_session.close()
        logger.info("Publisher closed")
    
    async def publish(
        self,
        article: ArticleResponse,
    ) -> Dict[str, int]:
        """
        Publish an article to all matching subscribers.
        
        Args:
            article: Processed article to publish
        
        Returns:
            Delivery stats (delivered, failed counts)
        """
        # Get matching subscribers
        db_manager = get_db_manager()
        async with db_manager.session() as session:
            repo = SubscriberRepository(session)
            
            # Get sector IDs from article
            sector_ids = [s.sector_id for s in article.sectors]
            
            subscribers = await repo.get_active_for_article(
                article_sectors=sector_ids,
                source_id=article.source_id,
                sentiment=article.sentiment.value if article.sentiment else None,
            )
        
        if not subscribers:
            logger.debug("No subscribers for article", article_id=str(article.id))
            return {"delivered": 0, "failed": 0}
        
        logger.debug(
            f"Publishing to {len(subscribers)} subscribers",
            article_id=str(article.id),
        )
        
        # Publish to Redis pub/sub for real-time subscribers
        await self._publish_to_redis(article)
        
        # Deliver to each subscriber
        results = await asyncio.gather(*[
            self._deliver_to_subscriber(subscriber, article)
            for subscriber in subscribers
        ], return_exceptions=True)
        
        delivered = sum(1 for r in results if r is True)
        failed = sum(1 for r in results if r is not True)
        
        await self.metrics.increment(MetricNames.DELIVERIES_SENT, delivered)
        await self.metrics.increment(MetricNames.DELIVERIES_FAILED, failed)
        
        return {"delivered": delivered, "failed": failed}
    
    async def _publish_to_redis(
        self,
        article: ArticleResponse,
    ) -> None:
        """Publish article to Redis pub/sub channel."""
        if not self._redis:
            return
        
        message = {
            "type": "article",
            "data": article.model_dump(mode="json"),
            "timestamp": datetime.utcnow().isoformat(),
        }
        
        await self._redis.publish(
            self.PUBSUB_CHANNEL,
            json.dumps(message),
        )
    
    async def _deliver_to_subscriber(
        self,
        subscriber: SubscriberInDB,
        article: ArticleResponse,
    ) -> bool:
        """
        Deliver article to a specific subscriber.
        
        Returns:
            True if successful, False otherwise
        """
        try:
            if subscriber.subscription_type == SubscriptionType.WEBHOOK:
                return await self._deliver_webhook(subscriber, article)
            elif subscriber.subscription_type == SubscriptionType.QUEUE:
                return await self._deliver_queue(subscriber, article)
            elif subscriber.subscription_type == SubscriptionType.WEBSOCKET:
                return await self._deliver_websocket(subscriber, article)
            else:
                # Polling subscribers fetch on their own
                return True
                
        except Exception as e:
            logger.error(
                "Delivery failed",
                subscriber_id=str(subscriber.id),
                error=str(e),
            )
            return False
    
    async def _deliver_webhook(
        self,
        subscriber: SubscriberInDB,
        article: ArticleResponse,
    ) -> bool:
        """Deliver article via webhook."""
        config = subscriber.config
        url = config.get("url")
        
        if not url:
            logger.error("Webhook URL not configured", subscriber_id=str(subscriber.id))
            return False
        
        headers = config.get("headers", {})
        headers["Content-Type"] = "application/json"
        
        # Build payload
        payload = {
            "event": "article.processed",
            "article": article.model_dump(mode="json"),
            "timestamp": datetime.utcnow().isoformat(),
        }
        
        if config.get("include_raw_content"):
            # Would need to fetch raw content if requested
            pass
        
        # Send with retries
        retry_count = config.get("retry_count", 3)
        retry_delay = config.get("retry_delay_seconds", 5)
        
        for attempt in range(retry_count + 1):
            try:
                async with self._http_session.post(
                    url,
                    json=payload,
                    headers=headers,
                    timeout=aiohttp.ClientTimeout(
                        total=config.get("timeout_seconds", 30)
                    ),
                ) as response:
                    if response.status < 300:
                        logger.debug(
                            "Webhook delivered",
                            subscriber_id=str(subscriber.id),
                            status=response.status,
                        )
                        return True
                    else:
                        logger.warning(
                            "Webhook returned error",
                            subscriber_id=str(subscriber.id),
                            status=response.status,
                            attempt=attempt + 1,
                        )
                        
            except asyncio.TimeoutError:
                logger.warning(
                    "Webhook timeout",
                    subscriber_id=str(subscriber.id),
                    attempt=attempt + 1,
                )
            except Exception as e:
                logger.warning(
                    "Webhook error",
                    subscriber_id=str(subscriber.id),
                    error=str(e),
                    attempt=attempt + 1,
                )
            
            if attempt < retry_count:
                await asyncio.sleep(retry_delay * (2 ** attempt))
        
        return False
    
    async def _deliver_queue(
        self,
        subscriber: SubscriberInDB,
        article: ArticleResponse,
    ) -> bool:
        """Deliver article to subscriber's Redis queue."""
        if not self._redis:
            return False
        
        config = subscriber.config
        queue_name = config.get("queue_name", f"subscriber:{subscriber.id}")
        ttl = config.get("ttl_seconds", 86400)
        max_size = config.get("max_queue_size", 10000)
        
        # Check queue size
        queue_size = await self._redis.llen(queue_name)
        if queue_size >= max_size:
            logger.warning(
                "Subscriber queue full",
                subscriber_id=str(subscriber.id),
                queue_size=queue_size,
            )
            # Remove oldest message to make room
            await self._redis.lpop(queue_name)
        
        # Add to queue
        message = {
            "article": article.model_dump(mode="json"),
            "timestamp": datetime.utcnow().isoformat(),
        }
        
        await self._redis.rpush(queue_name, json.dumps(message))
        await self._redis.expire(queue_name, ttl)
        
        return True
    
    async def _deliver_websocket(
        self,
        subscriber: SubscriberInDB,
        article: ArticleResponse,
    ) -> bool:
        """Deliver article to WebSocket connections."""
        connections = self._websocket_connections.get(subscriber.id, set())
        
        if not connections:
            return True  # No active connections is not an error
        
        message = json.dumps({
            "type": "article",
            "data": article.model_dump(mode="json"),
        })
        
        # Send to all connections
        dead_connections = set()
        for ws in connections:
            try:
                await ws.send_text(message)
            except Exception:
                dead_connections.add(ws)
        
        # Clean up dead connections
        if dead_connections:
            self._websocket_connections[subscriber.id] -= dead_connections
        
        return True
    
    def register_websocket(
        self,
        subscriber_id: UUID,
        websocket: Any,
    ) -> None:
        """Register a WebSocket connection for a subscriber."""
        if subscriber_id not in self._websocket_connections:
            self._websocket_connections[subscriber_id] = set()
        self._websocket_connections[subscriber_id].add(websocket)
        logger.debug("WebSocket registered", subscriber_id=str(subscriber_id))
    
    def unregister_websocket(
        self,
        subscriber_id: UUID,
        websocket: Any,
    ) -> None:
        """Unregister a WebSocket connection."""
        if subscriber_id in self._websocket_connections:
            self._websocket_connections[subscriber_id].discard(websocket)
            if not self._websocket_connections[subscriber_id]:
                del self._websocket_connections[subscriber_id]
        logger.debug("WebSocket unregistered", subscriber_id=str(subscriber_id))


# =============================================================================
# GLOBAL INSTANCE
# =============================================================================

_publisher_instance: Optional[ArticlePublisher] = None


async def get_publisher() -> ArticlePublisher:
    """Get or create the global publisher instance."""
    global _publisher_instance
    if _publisher_instance is None:
        _publisher_instance = ArticlePublisher()
        await _publisher_instance.initialize()
    return _publisher_instance


async def close_publisher() -> None:
    """Close the global publisher instance."""
    global _publisher_instance
    if _publisher_instance is not None:
        await _publisher_instance.close()
        _publisher_instance = None


async def publish_article(article: ArticleResponse) -> Dict[str, int]:
    """Convenience function to publish an article."""
    publisher = await get_publisher()
    return await publisher.publish(article)

