"""
Redis Queue Management for Market Firehose System.

Provides a high-performance message queue for article processing
using Redis Streams for reliable, ordered message delivery.
"""

import asyncio
import json
import time
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple
from uuid import UUID

import redis.asyncio as redis
import structlog

from src.config import settings
from src.utils.metrics import get_metrics, MetricNames

logger = structlog.get_logger(__name__)


@dataclass
class QueueMessage:
    """Message in the processing queue."""
    message_id: str
    article_id: UUID
    priority: int
    payload: Dict[str, Any]
    enqueued_at: datetime
    attempts: int = 0


@dataclass
class QueueStats:
    """Queue statistics."""
    pending: int
    processing: int
    completed: int
    failed: int
    messages_per_minute: float


class RedisQueue:
    """
    Redis-based message queue using Streams.
    
    Features:
    - Ordered message delivery
    - Consumer groups for parallel processing
    - Message acknowledgment
    - Dead letter queue for failed messages
    - Priority support via multiple streams
    """
    
    # Stream names
    STREAM_PREFIX = "firehose:queue"
    STREAM_HIGH = f"{STREAM_PREFIX}:high"
    STREAM_NORMAL = f"{STREAM_PREFIX}:normal"
    STREAM_LOW = f"{STREAM_PREFIX}:low"
    STREAM_DLQ = f"{STREAM_PREFIX}:dlq"
    
    # Consumer group
    CONSUMER_GROUP = "processors"
    
    def __init__(
        self,
        redis_url: Optional[str] = None,
        max_connections: int = 50,
    ):
        """
        Initialize the Redis queue.
        
        Args:
            redis_url: Redis connection URL
            max_connections: Maximum connections in pool
        """
        self.redis_url = redis_url or settings.redis.url
        self.max_connections = max_connections
        
        self._pool: Optional[redis.ConnectionPool] = None
        self._client: Optional[redis.Redis] = None
        self._initialized = False
        
        self.metrics = get_metrics()
    
    async def initialize(self) -> None:
        """Initialize Redis connection and create consumer groups."""
        if self._initialized:
            return
        
        logger.info("Initializing Redis queue", url=self.redis_url)
        
        # Create connection pool
        self._pool = redis.ConnectionPool.from_url(
            self.redis_url,
            max_connections=self.max_connections,
            decode_responses=True,
        )
        
        self._client = redis.Redis(connection_pool=self._pool)
        
        # Verify connection
        await self._client.ping()
        
        # Create consumer groups for each stream
        for stream in [self.STREAM_HIGH, self.STREAM_NORMAL, self.STREAM_LOW]:
            try:
                await self._client.xgroup_create(
                    stream,
                    self.CONSUMER_GROUP,
                    id="0",
                    mkstream=True,
                )
            except redis.ResponseError as e:
                if "BUSYGROUP" not in str(e):
                    raise
        
        self._initialized = True
        logger.info("Redis queue initialized")
    
    async def close(self) -> None:
        """Close Redis connections."""
        if self._client:
            await self._client.close()
        if self._pool:
            await self._pool.disconnect()
        self._initialized = False
        logger.info("Redis queue closed")
    
    def _get_stream_for_priority(self, priority: int) -> str:
        """Get stream name based on priority."""
        if priority > 5:
            return self.STREAM_HIGH
        elif priority < -5:
            return self.STREAM_LOW
        return self.STREAM_NORMAL
    
    async def enqueue(
        self,
        article_id: UUID,
        priority: int = 0,
        payload: Optional[Dict[str, Any]] = None,
    ) -> str:
        """
        Add an article to the processing queue.
        
        Args:
            article_id: Article UUID
            priority: Processing priority (-10 to 10)
            payload: Additional data to include
        
        Returns:
            Message ID
        """
        if not self._initialized:
            await self.initialize()
        
        stream = self._get_stream_for_priority(priority)
        
        message_data = {
            "article_id": str(article_id),
            "priority": str(priority),
            "payload": json.dumps(payload or {}),
            "enqueued_at": datetime.utcnow().isoformat(),
            "attempts": "0",
        }
        
        message_id = await self._client.xadd(stream, message_data)
        
        await self.metrics.increment("queue_enqueue")
        await self.metrics.gauge(MetricNames.QUEUE_DEPTH, await self.get_queue_depth())
        
        logger.debug(
            "Article enqueued",
            article_id=str(article_id),
            stream=stream,
            message_id=message_id,
        )
        
        return message_id
    
    async def enqueue_batch(
        self,
        articles: List[Tuple[UUID, int, Optional[Dict[str, Any]]]],
    ) -> List[str]:
        """
        Add multiple articles to the queue.
        
        Args:
            articles: List of (article_id, priority, payload) tuples
        
        Returns:
            List of message IDs
        """
        if not self._initialized:
            await self.initialize()
        
        message_ids = []
        
        # Use pipeline for efficiency
        async with self._client.pipeline() as pipe:
            for article_id, priority, payload in articles:
                stream = self._get_stream_for_priority(priority)
                message_data = {
                    "article_id": str(article_id),
                    "priority": str(priority),
                    "payload": json.dumps(payload or {}),
                    "enqueued_at": datetime.utcnow().isoformat(),
                    "attempts": "0",
                }
                pipe.xadd(stream, message_data)
            
            results = await pipe.execute()
            message_ids = list(results)
        
        await self.metrics.increment("queue_enqueue", len(articles))
        
        logger.info(f"Batch enqueued {len(articles)} articles")
        
        return message_ids
    
    async def dequeue(
        self,
        consumer_name: str,
        count: int = 10,
        block_ms: int = 1000,
    ) -> List[QueueMessage]:
        """
        Fetch messages from the queue for processing.
        
        Args:
            consumer_name: Unique consumer identifier
            count: Maximum messages to fetch
            block_ms: Block timeout in milliseconds
        
        Returns:
            List of QueueMessages
        """
        if not self._initialized:
            await self.initialize()
        
        messages = []
        
        # Read from streams in priority order
        for stream in [self.STREAM_HIGH, self.STREAM_NORMAL, self.STREAM_LOW]:
            if len(messages) >= count:
                break
            
            remaining = count - len(messages)
            
            try:
                results = await self._client.xreadgroup(
                    groupname=self.CONSUMER_GROUP,
                    consumername=consumer_name,
                    streams={stream: ">"},
                    count=remaining,
                    block=block_ms if not messages else 0,
                )
                
                for stream_name, stream_messages in results:
                    for message_id, data in stream_messages:
                        messages.append(QueueMessage(
                            message_id=message_id,
                            article_id=UUID(data["article_id"]),
                            priority=int(data["priority"]),
                            payload=json.loads(data["payload"]),
                            enqueued_at=datetime.fromisoformat(data["enqueued_at"]),
                            attempts=int(data["attempts"]),
                        ))
                        
            except redis.ResponseError as e:
                logger.error(f"Error reading from stream {stream}", error=str(e))
        
        if messages:
            await self.metrics.increment("queue_dequeue", len(messages))
        
        return messages
    
    async def acknowledge(
        self,
        message: QueueMessage,
    ) -> None:
        """
        Acknowledge successful processing of a message.
        
        Args:
            message: Message to acknowledge
        """
        if not self._initialized:
            await self.initialize()
        
        stream = self._get_stream_for_priority(message.priority)
        
        await self._client.xack(stream, self.CONSUMER_GROUP, message.message_id)
        await self._client.xdel(stream, message.message_id)
        
        # Calculate queue latency
        latency_ms = (datetime.utcnow() - message.enqueued_at).total_seconds() * 1000
        await self.metrics.histogram(MetricNames.QUEUE_LATENCY, latency_ms)
        
        logger.debug("Message acknowledged", message_id=message.message_id)
    
    async def reject(
        self,
        message: QueueMessage,
        error: str,
        requeue: bool = True,
    ) -> None:
        """
        Reject a message after failed processing.
        
        Args:
            message: Message to reject
            error: Error description
            requeue: Whether to requeue for retry
        """
        if not self._initialized:
            await self.initialize()
        
        stream = self._get_stream_for_priority(message.priority)
        
        # Acknowledge to remove from pending
        await self._client.xack(stream, self.CONSUMER_GROUP, message.message_id)
        
        if requeue and message.attempts < settings.processing.max_retries:
            # Requeue with incremented attempt count
            new_data = {
                "article_id": str(message.article_id),
                "priority": str(message.priority),
                "payload": json.dumps({**message.payload, "last_error": error}),
                "enqueued_at": datetime.utcnow().isoformat(),
                "attempts": str(message.attempts + 1),
            }
            await self._client.xadd(stream, new_data)
            logger.warning(
                "Message requeued for retry",
                message_id=message.message_id,
                attempt=message.attempts + 1,
            )
        else:
            # Move to dead letter queue
            dlq_data = {
                "article_id": str(message.article_id),
                "original_stream": stream,
                "error": error,
                "attempts": str(message.attempts),
                "failed_at": datetime.utcnow().isoformat(),
            }
            await self._client.xadd(self.STREAM_DLQ, dlq_data)
            logger.error(
                "Message moved to DLQ",
                message_id=message.message_id,
                error=error,
            )
        
        # Delete from original stream
        await self._client.xdel(stream, message.message_id)
    
    async def get_queue_depth(self) -> int:
        """Get total number of messages in all queues."""
        if not self._initialized:
            await self.initialize()
        
        total = 0
        for stream in [self.STREAM_HIGH, self.STREAM_NORMAL, self.STREAM_LOW]:
            try:
                length = await self._client.xlen(stream)
                total += length
            except redis.ResponseError:
                pass
        
        return total
    
    async def get_stats(self) -> QueueStats:
        """Get queue statistics."""
        if not self._initialized:
            await self.initialize()
        
        pending = await self.get_queue_depth()
        dlq_count = await self._client.xlen(self.STREAM_DLQ)
        
        # Get pending info for processing count
        processing = 0
        for stream in [self.STREAM_HIGH, self.STREAM_NORMAL, self.STREAM_LOW]:
            try:
                info = await self._client.xpending(stream, self.CONSUMER_GROUP)
                if info:
                    processing += info["pending"]
            except redis.ResponseError:
                pass
        
        # Calculate rate from metrics
        rate = await self.metrics.get_rate("queue_dequeue", minutes=1)
        
        return QueueStats(
            pending=pending,
            processing=processing,
            completed=0,  # Would need separate tracking
            failed=dlq_count,
            messages_per_minute=rate,
        )
    
    async def get_dlq_messages(
        self,
        count: int = 100,
    ) -> List[Dict[str, Any]]:
        """Get messages from the dead letter queue."""
        if not self._initialized:
            await self.initialize()
        
        messages = await self._client.xrange(self.STREAM_DLQ, count=count)
        
        return [
            {
                "message_id": msg_id,
                **data,
            }
            for msg_id, data in messages
        ]
    
    async def retry_dlq_message(
        self,
        message_id: str,
    ) -> bool:
        """Retry a message from the dead letter queue."""
        if not self._initialized:
            await self.initialize()
        
        # Get message from DLQ
        messages = await self._client.xrange(
            self.STREAM_DLQ,
            min=message_id,
            max=message_id,
        )
        
        if not messages:
            return False
        
        _, data = messages[0]
        
        # Requeue to normal stream
        await self.enqueue(
            article_id=UUID(data["article_id"]),
            priority=0,
            payload={"retried_from_dlq": True},
        )
        
        # Remove from DLQ
        await self._client.xdel(self.STREAM_DLQ, message_id)
        
        logger.info("DLQ message retried", message_id=message_id)
        
        return True


# =============================================================================
# GLOBAL INSTANCE
# =============================================================================

_queue_instance: Optional[RedisQueue] = None


async def get_queue() -> RedisQueue:
    """Get or create the global queue instance."""
    global _queue_instance
    if _queue_instance is None:
        _queue_instance = RedisQueue()
        await _queue_instance.initialize()
    return _queue_instance


async def close_queue() -> None:
    """Close the global queue instance."""
    global _queue_instance
    if _queue_instance is not None:
        await _queue_instance.close()
        _queue_instance = None

