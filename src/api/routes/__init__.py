"""
API route modules for Market Firehose System.
"""

from src.api.routes.articles import router as articles_router
from src.api.routes.sources import router as sources_router
from src.api.routes.subscribers import router as subscribers_router
from src.api.routes.health import router as health_router
from src.api.routes.sectors import router as sectors_router
from src.api.routes.metrics import router as metrics_router

__all__ = [
    "articles_router",
    "sources_router",
    "subscribers_router",
    "health_router",
    "sectors_router",
    "metrics_router",
]

