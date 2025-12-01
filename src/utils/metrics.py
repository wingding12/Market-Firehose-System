"""
Performance metrics for Market Firehose System.

Provides in-memory metrics collection for monitoring throughput,
latency, and error rates.
"""

import asyncio
import time
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional
from contextlib import asynccontextmanager

import structlog

logger = structlog.get_logger(__name__)


@dataclass
class MetricPoint:
    """Single metric data point."""
    timestamp: datetime
    value: float
    labels: Dict[str, str] = field(default_factory=dict)


@dataclass
class MetricSummary:
    """Summary statistics for a metric."""
    name: str
    count: int
    total: float
    min: float
    max: float
    avg: float
    p50: float
    p95: float
    p99: float


class MetricsCollector:
    """
    In-memory metrics collector for monitoring system performance.
    
    Tracks:
    - Article ingestion rate
    - Processing latency
    - Queue depth
    - Error rates
    """
    
    def __init__(self, retention_minutes: int = 60):
        """
        Initialize metrics collector.
        
        Args:
            retention_minutes: How long to retain metrics
        """
        self.retention = timedelta(minutes=retention_minutes)
        self._counters: Dict[str, int] = defaultdict(int)
        self._gauges: Dict[str, float] = {}
        self._histograms: Dict[str, List[MetricPoint]] = defaultdict(list)
        self._lock = asyncio.Lock()
    
    async def increment(
        self, 
        name: str, 
        value: int = 1,
        labels: Optional[Dict[str, str]] = None
    ) -> None:
        """Increment a counter metric."""
        async with self._lock:
            key = self._make_key(name, labels)
            self._counters[key] += value
    
    async def gauge(
        self,
        name: str,
        value: float,
        labels: Optional[Dict[str, str]] = None
    ) -> None:
        """Set a gauge metric."""
        async with self._lock:
            key = self._make_key(name, labels)
            self._gauges[key] = value
    
    async def histogram(
        self,
        name: str,
        value: float,
        labels: Optional[Dict[str, str]] = None
    ) -> None:
        """Record a histogram metric."""
        async with self._lock:
            key = self._make_key(name, labels)
            self._histograms[key].append(MetricPoint(
                timestamp=datetime.utcnow(),
                value=value,
                labels=labels or {},
            ))
            # Cleanup old data
            await self._cleanup(key)
    
    @asynccontextmanager
    async def timer(
        self,
        name: str,
        labels: Optional[Dict[str, str]] = None
    ):
        """
        Context manager for timing operations.
        
        Usage:
            async with metrics.timer("article_processing"):
                await process_article()
        """
        start = time.perf_counter()
        try:
            yield
        finally:
            duration_ms = (time.perf_counter() - start) * 1000
            await self.histogram(name, duration_ms, labels)
    
    async def get_counter(
        self,
        name: str,
        labels: Optional[Dict[str, str]] = None
    ) -> int:
        """Get counter value."""
        async with self._lock:
            key = self._make_key(name, labels)
            return self._counters.get(key, 0)
    
    async def get_gauge(
        self,
        name: str,
        labels: Optional[Dict[str, str]] = None
    ) -> Optional[float]:
        """Get gauge value."""
        async with self._lock:
            key = self._make_key(name, labels)
            return self._gauges.get(key)
    
    async def get_histogram_summary(
        self,
        name: str,
        labels: Optional[Dict[str, str]] = None,
        minutes: int = 5
    ) -> Optional[MetricSummary]:
        """Get histogram summary for recent data."""
        async with self._lock:
            key = self._make_key(name, labels)
            points = self._histograms.get(key, [])
            
            cutoff = datetime.utcnow() - timedelta(minutes=minutes)
            recent = [p.value for p in points if p.timestamp >= cutoff]
            
            if not recent:
                return None
            
            recent.sort()
            count = len(recent)
            
            return MetricSummary(
                name=name,
                count=count,
                total=sum(recent),
                min=recent[0],
                max=recent[-1],
                avg=sum(recent) / count,
                p50=recent[int(count * 0.5)],
                p95=recent[int(count * 0.95)] if count >= 20 else recent[-1],
                p99=recent[int(count * 0.99)] if count >= 100 else recent[-1],
            )
    
    async def get_rate(
        self,
        name: str,
        labels: Optional[Dict[str, str]] = None,
        minutes: int = 1
    ) -> float:
        """Get rate per minute for histogram metric."""
        async with self._lock:
            key = self._make_key(name, labels)
            points = self._histograms.get(key, [])
            
            cutoff = datetime.utcnow() - timedelta(minutes=minutes)
            recent = [p for p in points if p.timestamp >= cutoff]
            
            return len(recent) / minutes
    
    async def get_all_metrics(self) -> Dict[str, Any]:
        """Get all current metrics."""
        async with self._lock:
            # Get histogram summaries
            histogram_summaries = {}
            for key in self._histograms:
                summary = await self.get_histogram_summary(key.split(":")[0])
                if summary:
                    histogram_summaries[key] = {
                        "count": summary.count,
                        "avg": summary.avg,
                        "p95": summary.p95,
                        "min": summary.min,
                        "max": summary.max,
                    }
            
            return {
                "counters": dict(self._counters),
                "gauges": dict(self._gauges),
                "histograms": histogram_summaries,
                "timestamp": datetime.utcnow().isoformat(),
            }
    
    async def reset(self) -> None:
        """Reset all metrics."""
        async with self._lock:
            self._counters.clear()
            self._gauges.clear()
            self._histograms.clear()
    
    def _make_key(
        self, 
        name: str, 
        labels: Optional[Dict[str, str]] = None
    ) -> str:
        """Create a unique key for a metric."""
        if not labels:
            return name
        label_str = ",".join(f"{k}={v}" for k, v in sorted(labels.items()))
        return f"{name}:{label_str}"
    
    async def _cleanup(self, key: str) -> None:
        """Remove old histogram data."""
        cutoff = datetime.utcnow() - self.retention
        self._histograms[key] = [
            p for p in self._histograms[key]
            if p.timestamp >= cutoff
        ]


# Global metrics instance
_metrics: Optional[MetricsCollector] = None


def get_metrics() -> MetricsCollector:
    """Get the global metrics collector."""
    global _metrics
    if _metrics is None:
        _metrics = MetricsCollector()
    return _metrics


# Convenience metric names
class MetricNames:
    """Standard metric names."""
    
    # Ingestion
    ARTICLES_INGESTED = "articles_ingested"
    ARTICLES_DUPLICATES = "articles_duplicates"
    INGESTION_LATENCY = "ingestion_latency_ms"
    
    # Processing
    ARTICLES_PROCESSED = "articles_processed"
    ARTICLES_FAILED = "articles_failed"
    PROCESSING_LATENCY = "processing_latency_ms"
    LLM_TOKENS_USED = "llm_tokens_used"
    
    # Queue
    QUEUE_DEPTH = "queue_depth"
    QUEUE_LATENCY = "queue_latency_ms"
    
    # Delivery
    DELIVERIES_SENT = "deliveries_sent"
    DELIVERIES_FAILED = "deliveries_failed"
    DELIVERY_LATENCY = "delivery_latency_ms"
    
    # API
    API_REQUESTS = "api_requests"
    API_LATENCY = "api_latency_ms"
    API_ERRORS = "api_errors"

