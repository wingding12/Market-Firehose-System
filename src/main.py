"""
Market Firehose System - Main Application Entry Point

A high-throughput, real-time financial article processing system
that leverages LLMs to parse unstructured text into structured data.
"""

from contextlib import asynccontextmanager
from typing import AsyncGenerator

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
import structlog

from src.config import settings
from src.db.database import init_db, close_db
from src.utils.logging import setup_logging
from src.utils.metrics import get_metrics
from src.api.routes import (
    articles_router,
    sources_router,
    subscribers_router,
    health_router,
    sectors_router,
    metrics_router,
)
from src.api.websocket.subscriptions import (
    router as websocket_router,
    init_websocket_manager,
    close_websocket_manager,
)
from src.ingestion.webhook_adapter import webhook_router
from src.queue.redis_queue import get_queue, close_queue
from src.services.publisher import get_publisher, close_publisher

# Setup logging
setup_logging()
logger = structlog.get_logger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator:
    """
    Application lifespan manager.
    
    Handles startup and shutdown events for:
    - Database connection pool
    - Redis connection
    - Background workers
    """
    # Startup
    logger.info(
        "Starting Market Firehose System",
        version=settings.app_version,
        environment=settings.environment,
    )
    
    # Initialize database
    await init_db()
    logger.info("Database connection initialized")
    
    # Initialize Redis queue
    await get_queue()
    logger.info("Redis queue initialized")
    
    # Initialize publisher
    await get_publisher()
    logger.info("Publisher initialized")
    
    # Initialize WebSocket manager
    await init_websocket_manager()
    logger.info("WebSocket manager initialized")
    
    yield
    
    # Shutdown
    logger.info("Shutting down Market Firehose System")
    
    # Close WebSocket manager
    await close_websocket_manager()
    
    # Close publisher
    await close_publisher()
    
    # Close Redis queue
    await close_queue()
    
    # Close database
    await close_db()
    logger.info("Shutdown complete")


# Create FastAPI application
app = FastAPI(
    title=settings.app_name,
    description="""
    🔥 **Market Firehose System**
    
    A high-throughput, real-time financial article processing system that leverages 
    LLMs to parse unstructured text into structured data at scale.
    
    ## Features
    
    * **Article Ingestion**: Process 100+ articles per minute from multiple sources
    * **LLM Parsing**: Extract publisher, author, date, title, body, and sectors
    * **Real-time Subscriptions**: WebSocket and webhook delivery
    * **Flexible Filtering**: Query by sector, sentiment, ticker, and more
    
    ## Authentication
    
    Most endpoints require an API key passed in the `X-API-Key` header.
    
    ## Rate Limits
    
    * Ingestion: 1000 articles/minute
    * Query: 100 requests/minute
    """,
    version=settings.app_version,
    docs_url="/docs",
    redoc_url="/redoc",
    openapi_url="/openapi.json",
    lifespan=lifespan,
)

# CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # Configure appropriately for production
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# Request logging middleware
@app.middleware("http")
async def log_requests(request: Request, call_next):
    """Log all incoming requests."""
    import time
    
    start_time = time.perf_counter()
    
    # Process request
    response = await call_next(request)
    
    # Calculate duration
    duration_ms = (time.perf_counter() - start_time) * 1000
    
    # Log request
    logger.info(
        "HTTP request",
        method=request.method,
        path=request.url.path,
        status_code=response.status_code,
        duration_ms=round(duration_ms, 2),
    )
    
    # Record metrics
    metrics = get_metrics()
    await metrics.increment("api_requests", labels={"path": request.url.path})
    await metrics.histogram("api_latency_ms", duration_ms)
    
    return response


# Global exception handler
@app.exception_handler(Exception)
async def global_exception_handler(request: Request, exc: Exception):
    """Handle uncaught exceptions."""
    logger.exception(
        "Unhandled exception",
        path=request.url.path,
        method=request.method,
        error=str(exc),
    )
    
    return JSONResponse(
        status_code=500,
        content={
            "detail": "Internal server error",
            "error_type": type(exc).__name__,
        },
    )


# Include routers
app.include_router(health_router)
app.include_router(articles_router, prefix="/api/v1")
app.include_router(sources_router, prefix="/api/v1")
app.include_router(subscribers_router, prefix="/api/v1")
app.include_router(websocket_router, prefix="/api/v1")
app.include_router(webhook_router, prefix="/api/v1")
app.include_router(sectors_router, prefix="/api/v1")
app.include_router(metrics_router, prefix="/api/v1")


# Root endpoint
@app.get("/", tags=["Root"])
async def root():
    """
    Root endpoint with API information.
    """
    return {
        "name": settings.app_name,
        "version": settings.app_version,
        "status": "operational",
        "docs": "/docs",
        "health": "/health",
    }


if __name__ == "__main__":
    import uvicorn
    
    uvicorn.run(
        "src.main:app",
        host=settings.api.host,
        port=settings.api.port,
        reload=settings.api.debug,
        workers=1 if settings.api.debug else settings.api.workers,
    )

