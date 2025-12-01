"""
Metrics and monitoring endpoints for Market Firehose System.
"""

from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Depends, Query
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from src.db.database import get_db_session
from src.utils.metrics import get_metrics, MetricNames
from src.queue.redis_queue import get_queue

router = APIRouter(prefix="/metrics", tags=["Metrics"])


@router.get("/overview")
async def get_metrics_overview(
    db: AsyncSession = Depends(get_db_session),
) -> Dict[str, Any]:
    """
    Get system metrics overview.
    
    Returns key performance indicators for the system.
    """
    metrics = get_metrics()
    
    # Get processing metrics
    processing_summary = await metrics.get_histogram_summary(
        MetricNames.PROCESSING_LATENCY,
        minutes=5,
    )
    
    api_summary = await metrics.get_histogram_summary(
        MetricNames.API_LATENCY,
        minutes=5,
    )
    
    # Get queue stats
    try:
        queue = await get_queue()
        queue_stats = await queue.get_stats()
        queue_depth = queue_stats.pending
        queue_rate = queue_stats.messages_per_minute
    except Exception:
        queue_depth = 0
        queue_rate = 0
    
    # Get database stats
    result = await db.execute(text("""
        SELECT
            COUNT(*) FILTER (WHERE processing_status = 'completed') as completed,
            COUNT(*) FILTER (WHERE processing_status = 'pending') as pending,
            COUNT(*) FILTER (WHERE processing_status = 'processing') as processing,
            COUNT(*) FILTER (WHERE processing_status = 'failed') as failed,
            COUNT(*) FILTER (WHERE ingested_at >= NOW() - INTERVAL '1 hour') as last_hour,
            COUNT(*) FILTER (WHERE ingested_at >= NOW() - INTERVAL '24 hours') as last_24h,
            AVG(processing_duration_ms) FILTER (WHERE processing_status = 'completed') as avg_duration
        FROM articles
    """))
    row = result.fetchone()
    
    return {
        "timestamp": datetime.utcnow().isoformat(),
        "articles": {
            "completed": row[0],
            "pending": row[1],
            "processing": row[2],
            "failed": row[3],
            "last_hour": row[4],
            "last_24h": row[5],
            "avg_processing_ms": round(float(row[6] or 0), 2),
        },
        "queue": {
            "depth": queue_depth,
            "rate_per_minute": round(queue_rate, 2),
        },
        "processing": {
            "p50_ms": processing_summary.p50 if processing_summary else 0,
            "p95_ms": processing_summary.p95 if processing_summary else 0,
            "p99_ms": processing_summary.p99 if processing_summary else 0,
        } if processing_summary else None,
        "api": {
            "p50_ms": api_summary.p50 if api_summary else 0,
            "p95_ms": api_summary.p95 if api_summary else 0,
            "requests_5m": api_summary.count if api_summary else 0,
        } if api_summary else None,
    }


@router.get("/throughput")
async def get_throughput_metrics(
    hours: int = Query(24, ge=1, le=168),
    db: AsyncSession = Depends(get_db_session),
) -> Dict[str, Any]:
    """
    Get throughput metrics over time.
    
    Returns hourly article counts for the specified period.
    """
    result = await db.execute(text("""
        SELECT
            date_trunc('hour', ingested_at) as hour,
            COUNT(*) as total,
            COUNT(*) FILTER (WHERE processing_status = 'completed') as completed,
            COUNT(*) FILTER (WHERE processing_status = 'failed') as failed,
            AVG(processing_duration_ms) FILTER (WHERE processing_status = 'completed') as avg_duration
        FROM articles
        WHERE ingested_at >= NOW() - INTERVAL ':hours hours'
        GROUP BY date_trunc('hour', ingested_at)
        ORDER BY hour DESC
    """).bindparams(hours=hours))
    
    rows = result.fetchall()
    
    hourly_data = [
        {
            "hour": row[0].isoformat() if row[0] else None,
            "total": row[1],
            "completed": row[2],
            "failed": row[3],
            "avg_duration_ms": round(float(row[4] or 0), 2),
        }
        for row in rows
    ]
    
    # Calculate averages
    total_articles = sum(h["total"] for h in hourly_data)
    total_hours = len(hourly_data) or 1
    
    return {
        "period_hours": hours,
        "hourly": hourly_data,
        "summary": {
            "total_articles": total_articles,
            "avg_per_hour": round(total_articles / total_hours, 2),
            "avg_per_minute": round(total_articles / (total_hours * 60), 2),
            "peak_hour": max(hourly_data, key=lambda h: h["total"]) if hourly_data else None,
        },
    }


@router.get("/sources")
async def get_source_metrics(
    db: AsyncSession = Depends(get_db_session),
) -> Dict[str, Any]:
    """Get metrics by source."""
    result = await db.execute(text("""
        SELECT
            s.id,
            s.name,
            s.source_type,
            s.is_active,
            s.article_count,
            s.error_count,
            s.last_polled_at,
            s.last_article_at,
            COUNT(a.id) FILTER (WHERE a.ingested_at >= NOW() - INTERVAL '24 hours') as articles_24h
        FROM sources s
        LEFT JOIN articles a ON s.id = a.source_id
        GROUP BY s.id
        ORDER BY s.article_count DESC
    """))
    
    rows = result.fetchall()
    
    sources = [
        {
            "id": str(row[0]),
            "name": row[1],
            "type": row[2],
            "is_active": row[3],
            "total_articles": row[4],
            "error_count": row[5],
            "error_rate": round(row[5] / max(row[4], 1), 4),
            "last_polled": row[6].isoformat() if row[6] else None,
            "last_article": row[7].isoformat() if row[7] else None,
            "articles_24h": row[8],
        }
        for row in rows
    ]
    
    return {
        "sources": sources,
        "total_sources": len(sources),
        "active_sources": sum(1 for s in sources if s["is_active"]),
    }


@router.get("/sectors")
async def get_sector_metrics(
    hours: int = Query(24, ge=1, le=168),
    db: AsyncSession = Depends(get_db_session),
) -> Dict[str, Any]:
    """Get metrics by sector."""
    result = await db.execute(text("""
        SELECT
            s.id,
            s.name,
            s.slug,
            COUNT(asec.article_id) as article_count,
            COUNT(asec.article_id) FILTER (
                WHERE a.ingested_at >= NOW() - INTERVAL ':hours hours'
            ) as recent_count,
            AVG(asec.confidence) as avg_confidence
        FROM sectors s
        LEFT JOIN article_sectors asec ON s.id = asec.sector_id
        LEFT JOIN articles a ON asec.article_id = a.id
        WHERE s.is_active = TRUE
        GROUP BY s.id
        ORDER BY article_count DESC
    """).bindparams(hours=hours))
    
    rows = result.fetchall()
    
    sectors = [
        {
            "id": row[0],
            "name": row[1],
            "slug": row[2],
            "total_articles": row[3],
            "recent_articles": row[4],
            "avg_confidence": round(float(row[5] or 0), 3),
        }
        for row in rows
    ]
    
    return {
        "period_hours": hours,
        "sectors": sectors,
        "top_sectors": sectors[:10],
    }


@router.get("/sentiment")
async def get_sentiment_metrics(
    hours: int = Query(24, ge=1, le=168),
    db: AsyncSession = Depends(get_db_session),
) -> Dict[str, Any]:
    """Get sentiment distribution metrics."""
    result = await db.execute(text("""
        SELECT
            sentiment,
            COUNT(*) as count,
            AVG(sentiment_score) as avg_score
        FROM articles
        WHERE processing_status = 'completed'
        AND ingested_at >= NOW() - INTERVAL ':hours hours'
        GROUP BY sentiment
    """).bindparams(hours=hours))
    
    rows = result.fetchall()
    
    distribution = {
        row[0]: {
            "count": row[1],
            "avg_score": round(float(row[2] or 0), 3),
        }
        for row in rows if row[0]
    }
    
    total = sum(d["count"] for d in distribution.values())
    
    return {
        "period_hours": hours,
        "distribution": distribution,
        "percentages": {
            k: round(v["count"] / max(total, 1) * 100, 2)
            for k, v in distribution.items()
        },
        "overall_sentiment_score": round(
            sum(d["avg_score"] * d["count"] for d in distribution.values()) / max(total, 1),
            3
        ),
    }


@router.get("/subscribers")
async def get_subscriber_metrics(
    db: AsyncSession = Depends(get_db_session),
) -> Dict[str, Any]:
    """Get subscriber delivery metrics."""
    result = await db.execute(text("""
        SELECT
            sub.id,
            sub.name,
            sub.subscription_type,
            sub.is_active,
            sub.delivery_count,
            sub.error_count,
            sub.last_delivery_at,
            COUNT(dl.id) FILTER (
                WHERE dl.queued_at >= NOW() - INTERVAL '24 hours'
            ) as deliveries_24h,
            COUNT(dl.id) FILTER (
                WHERE dl.status = 'failed' 
                AND dl.queued_at >= NOW() - INTERVAL '24 hours'
            ) as failures_24h
        FROM subscribers sub
        LEFT JOIN delivery_log dl ON sub.id = dl.subscriber_id
        GROUP BY sub.id
        ORDER BY sub.delivery_count DESC
    """))
    
    rows = result.fetchall()
    
    subscribers = [
        {
            "id": str(row[0]),
            "name": row[1],
            "type": row[2],
            "is_active": row[3],
            "total_deliveries": row[4],
            "total_errors": row[5],
            "error_rate": round(row[5] / max(row[4], 1), 4),
            "last_delivery": row[6].isoformat() if row[6] else None,
            "deliveries_24h": row[7],
            "failures_24h": row[8],
        }
        for row in rows
    ]
    
    return {
        "subscribers": subscribers,
        "total": len(subscribers),
        "active": sum(1 for s in subscribers if s["is_active"]),
        "total_deliveries_24h": sum(s["deliveries_24h"] for s in subscribers),
    }


@router.get("/errors")
async def get_error_metrics(
    hours: int = Query(24, ge=1, le=168),
    limit: int = Query(50, ge=1, le=200),
    db: AsyncSession = Depends(get_db_session),
) -> Dict[str, Any]:
    """Get recent processing errors."""
    result = await db.execute(text("""
        SELECT
            id,
            title,
            processing_error,
            processing_attempts,
            updated_at
        FROM articles
        WHERE processing_status = 'failed'
        AND updated_at >= NOW() - INTERVAL ':hours hours'
        ORDER BY updated_at DESC
        LIMIT :limit
    """).bindparams(hours=hours, limit=limit))
    
    rows = result.fetchall()
    
    errors = [
        {
            "article_id": str(row[0]),
            "title": row[1][:100] if row[1] else None,
            "error": row[2],
            "attempts": row[3],
            "timestamp": row[4].isoformat() if row[4] else None,
        }
        for row in rows
    ]
    
    # Group by error type
    error_types: Dict[str, int] = {}
    for e in errors:
        error_type = (e["error"] or "Unknown")[:50]
        error_types[error_type] = error_types.get(error_type, 0) + 1
    
    return {
        "period_hours": hours,
        "total_errors": len(errors),
        "errors": errors,
        "by_type": dict(sorted(error_types.items(), key=lambda x: x[1], reverse=True)),
    }

