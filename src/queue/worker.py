"""
Async Worker Pool for Market Firehose System.

Runs background workers that consume from the Redis queue
and process articles through the LLM pipeline.
"""

import asyncio
import os
import signal
import sys
from datetime import datetime
from typing import List, Optional
from uuid import uuid4

import structlog

from src.config import settings
from src.db.database import init_db, close_db
from src.queue.redis_queue import RedisQueue, QueueMessage, get_queue, close_queue
from src.services.article_processor import ArticleProcessor
from src.services.llm_parser import LLMArticleParser
from src.utils.logging import setup_logging
from src.utils.metrics import get_metrics, MetricNames

logger = structlog.get_logger(__name__)


class Worker:
    """
    Single worker that processes articles from the queue.
    
    Each worker:
    - Has a unique consumer ID
    - Fetches messages from Redis
    - Processes through LLM
    - Acknowledges or rejects messages
    """
    
    def __init__(
        self,
        worker_id: str,
        queue: RedisQueue,
        processor: ArticleProcessor,
        batch_size: int = 10,
    ):
        """
        Initialize a worker.
        
        Args:
            worker_id: Unique worker identifier
            queue: Redis queue instance
            processor: Article processor instance
            batch_size: Messages to fetch at once
        """
        self.worker_id = worker_id
        self.queue = queue
        self.processor = processor
        self.batch_size = batch_size
        
        self._running = False
        self._processed_count = 0
        self._error_count = 0
        self._start_time: Optional[datetime] = None
        
        self.metrics = get_metrics()
    
    @property
    def stats(self) -> dict:
        """Get worker statistics."""
        uptime = 0
        if self._start_time:
            uptime = (datetime.utcnow() - self._start_time).total_seconds()
        
        return {
            "worker_id": self.worker_id,
            "running": self._running,
            "processed": self._processed_count,
            "errors": self._error_count,
            "uptime_seconds": uptime,
            "rate_per_minute": self._processed_count / max(uptime / 60, 1),
        }
    
    async def start(self) -> None:
        """Start the worker loop."""
        self._running = True
        self._start_time = datetime.utcnow()
        
        logger.info(f"Worker {self.worker_id} started")
        
        while self._running:
            try:
                await self._process_batch()
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.exception(
                    f"Worker {self.worker_id} error",
                    error=str(e),
                )
                self._error_count += 1
                await asyncio.sleep(1)  # Brief pause on error
        
        logger.info(f"Worker {self.worker_id} stopped", **self.stats)
    
    async def stop(self) -> None:
        """Stop the worker gracefully."""
        self._running = False
    
    async def _process_batch(self) -> None:
        """Fetch and process a batch of messages."""
        # Fetch messages from queue
        messages = await self.queue.dequeue(
            consumer_name=self.worker_id,
            count=self.batch_size,
            block_ms=1000,
        )
        
        if not messages:
            return
        
        logger.debug(
            f"Worker {self.worker_id} processing batch",
            count=len(messages),
        )
        
        # Process each message
        for message in messages:
            await self._process_message(message)
    
    async def _process_message(self, message: QueueMessage) -> None:
        """Process a single queue message."""
        try:
            # Process the article
            success, error = await self.processor.process_by_id(
                message.article_id
            )
            
            if success:
                await self.queue.acknowledge(message)
                self._processed_count += 1
                await self.metrics.increment(MetricNames.ARTICLES_PROCESSED)
            else:
                await self.queue.reject(
                    message,
                    error=error or "Unknown error",
                    requeue=True,
                )
                self._error_count += 1
                await self.metrics.increment(MetricNames.ARTICLES_FAILED)
                
        except Exception as e:
            logger.exception(
                "Failed to process message",
                message_id=message.message_id,
                article_id=str(message.article_id),
                error=str(e),
            )
            await self.queue.reject(
                message,
                error=str(e),
                requeue=True,
            )
            self._error_count += 1


class WorkerPool:
    """
    Pool of workers for parallel article processing.
    
    Manages multiple worker instances for high throughput.
    """
    
    def __init__(
        self,
        num_workers: int = None,
        batch_size: int = None,
    ):
        """
        Initialize the worker pool.
        
        Args:
            num_workers: Number of workers to run
            batch_size: Messages per worker batch
        """
        self.num_workers = num_workers or settings.processing.worker_concurrency
        self.batch_size = batch_size or settings.processing.batch_size
        
        self._workers: List[Worker] = []
        self._tasks: List[asyncio.Task] = []
        self._running = False
        
        self._queue: Optional[RedisQueue] = None
        self._processor: Optional[ArticleProcessor] = None
        self._llm_parser: Optional[LLMArticleParser] = None
    
    async def start(self) -> None:
        """Start the worker pool."""
        if self._running:
            logger.warning("Worker pool already running")
            return
        
        logger.info(
            "Starting worker pool",
            num_workers=self.num_workers,
            batch_size=self.batch_size,
        )
        
        # Initialize shared resources
        self._queue = await get_queue()
        self._llm_parser = LLMArticleParser()
        self._processor = ArticleProcessor(llm_parser=self._llm_parser)
        
        self._running = True
        
        # Create and start workers
        for i in range(self.num_workers):
            worker_id = f"worker-{os.getpid()}-{i}"
            worker = Worker(
                worker_id=worker_id,
                queue=self._queue,
                processor=self._processor,
                batch_size=self.batch_size,
            )
            self._workers.append(worker)
            
            task = asyncio.create_task(worker.start())
            self._tasks.append(task)
        
        logger.info(f"Started {len(self._workers)} workers")
    
    async def stop(self) -> None:
        """Stop all workers gracefully."""
        if not self._running:
            return
        
        logger.info("Stopping worker pool...")
        
        # Signal workers to stop
        for worker in self._workers:
            await worker.stop()
        
        # Wait for tasks to complete
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        
        # Cleanup
        if self._llm_parser:
            await self._llm_parser.close()
        
        self._workers.clear()
        self._tasks.clear()
        self._running = False
        
        logger.info("Worker pool stopped")
    
    def get_stats(self) -> dict:
        """Get pool statistics."""
        worker_stats = [w.stats for w in self._workers]
        
        total_processed = sum(w["processed"] for w in worker_stats)
        total_errors = sum(w["errors"] for w in worker_stats)
        
        return {
            "running": self._running,
            "num_workers": len(self._workers),
            "total_processed": total_processed,
            "total_errors": total_errors,
            "workers": worker_stats,
        }


# =============================================================================
# MAIN ENTRY POINT
# =============================================================================

async def run_worker_pool():
    """Main entry point for running the worker pool."""
    # Setup logging
    setup_logging()
    
    logger.info("Initializing Market Firehose Worker")
    
    # Initialize database
    await init_db()
    
    # Create worker pool
    pool = WorkerPool()
    
    # Setup signal handlers for graceful shutdown
    shutdown_event = asyncio.Event()
    
    def signal_handler():
        logger.info("Received shutdown signal")
        shutdown_event.set()
    
    loop = asyncio.get_event_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, signal_handler)
    
    try:
        # Start workers
        await pool.start()
        
        # Wait for shutdown signal
        await shutdown_event.wait()
        
    finally:
        # Cleanup
        await pool.stop()
        await close_queue()
        await close_db()
        
        logger.info("Worker shutdown complete")


def main():
    """Entry point for command line."""
    try:
        asyncio.run(run_worker_pool())
    except KeyboardInterrupt:
        pass
    except Exception as e:
        logger.exception("Worker crashed", error=str(e))
        sys.exit(1)


if __name__ == "__main__":
    main()

