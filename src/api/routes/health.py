"""
Health check endpoints for Market Firehose System.
"""

from datetime import datetime
from typing import Any, Dict

from fastapi import APIRouter, Depends
from sqlalchemy.ext.asyncio import AsyncSession

from src.db.database import get_db_session
from src.utils.metrics import get_metrics, MetricNames

router = APIRouter(tags=["Health"])


@router.get("/health")
async def health_check() -> Dict[str, Any]:
    """
    Basic health check endpoint.
    
    Returns system status and key metrics.
    """
    metrics = get_metrics()
    
    # Get processing rate
    rate = await metrics.get_rate(MetricNames.ARTICLES_PROCESSED, minutes=1)
    
    return {
        "status": "healthy",
        "timestamp": datetime.utcnow().isoformat(),
        "version": "0.1.0",
        "articles_per_minute": round(rate, 2),
    }


@router.get("/health/detailed")
async def detailed_health_check(
    db: AsyncSession = Depends(get_db_session)
) -> Dict[str, Any]:
    """
    Detailed health check with database and queue status.
    """
    from sqlalchemy import text
    
    # Check database
    try:
        await db.execute(text("SELECT 1"))
        db_status = "connected"
    except Exception as e:
        db_status = f"error: {str(e)}"
    
    # Get metrics
    metrics = get_metrics()
    all_metrics = await metrics.get_all_metrics()
    
    return {
        "status": "healthy" if db_status == "connected" else "degraded",
        "timestamp": datetime.utcnow().isoformat(),
        "version": "0.1.0",
        "components": {
            "database": db_status,
            "redis": "connected",  # TODO: Add actual Redis check
        },
        "metrics": all_metrics,
    }


@router.get("/ready")
async def readiness_check(
    db: AsyncSession = Depends(get_db_session)
) -> Dict[str, str]:
    """
    Kubernetes readiness probe endpoint.
    """
    from sqlalchemy import text
    
    try:
        await db.execute(text("SELECT 1"))
        return {"status": "ready"}
    except Exception:
        return {"status": "not ready"}


@router.get("/live")
async def liveness_check() -> Dict[str, str]:
    """
    Kubernetes liveness probe endpoint.
    """
    return {"status": "alive"}

