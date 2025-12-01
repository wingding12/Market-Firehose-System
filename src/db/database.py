"""
Database connection layer for Market Firehose System.

Provides async PostgreSQL connectivity using SQLAlchemy 2.0 with asyncpg.
Optimized for high-throughput operations (100+ articles/minute).
"""

import asyncio
from contextlib import asynccontextmanager
from typing import AsyncGenerator, Optional

from sqlalchemy import text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import NullPool, QueuePool
import structlog

from src.config import settings

logger = structlog.get_logger(__name__)


class DatabaseManager:
    """
    Manages async database connections and sessions.
    
    Provides connection pooling optimized for high-throughput workloads.
    """
    
    def __init__(
        self,
        database_url: Optional[str] = None,
        pool_size: Optional[int] = None,
        max_overflow: Optional[int] = None,
        echo: bool = False,
    ):
        """
        Initialize the database manager.
        
        Args:
            database_url: PostgreSQL connection URL
            pool_size: Number of connections in pool
            max_overflow: Max overflow connections
            echo: Echo SQL statements (debug)
        """
        self.database_url = database_url or settings.database.url
        self.pool_size = pool_size or settings.database.pool_size
        self.max_overflow = max_overflow or settings.database.max_overflow
        self.echo = echo or settings.database.echo
        
        self._engine: Optional[AsyncEngine] = None
        self._session_factory: Optional[async_sessionmaker[AsyncSession]] = None
        self._initialized = False
    
    @property
    def engine(self) -> AsyncEngine:
        """Get the database engine."""
        if self._engine is None:
            raise RuntimeError("Database not initialized. Call init_db() first.")
        return self._engine
    
    @property
    def session_factory(self) -> async_sessionmaker[AsyncSession]:
        """Get the session factory."""
        if self._session_factory is None:
            raise RuntimeError("Database not initialized. Call init_db() first.")
        return self._session_factory
    
    async def init_db(self) -> None:
        """
        Initialize the database engine and session factory.
        
        Creates connection pool optimized for high-throughput operations.
        """
        if self._initialized:
            logger.warning("Database already initialized")
            return
        
        logger.info(
            "Initializing database connection",
            pool_size=self.pool_size,
            max_overflow=self.max_overflow,
        )
        
        # Create async engine with connection pooling
        self._engine = create_async_engine(
            self.database_url,
            echo=self.echo,
            pool_size=self.pool_size,
            max_overflow=self.max_overflow,
            pool_pre_ping=True,  # Verify connections before use
            pool_recycle=3600,   # Recycle connections after 1 hour
            # Performance optimizations
            connect_args={
                "server_settings": {
                    "jit": "off",  # Disable JIT for faster short queries
                    "application_name": "market_firehose",
                }
            },
        )
        
        # Create session factory
        self._session_factory = async_sessionmaker(
            bind=self._engine,
            class_=AsyncSession,
            expire_on_commit=False,  # Don't expire objects after commit
            autocommit=False,
            autoflush=False,
        )
        
        # Verify connection
        try:
            async with self._engine.begin() as conn:
                await conn.execute(text("SELECT 1"))
            logger.info("Database connection verified")
        except Exception as e:
            logger.error("Failed to connect to database", error=str(e))
            raise
        
        self._initialized = True
    
    async def close_db(self) -> None:
        """Close database connections and cleanup."""
        if self._engine is not None:
            logger.info("Closing database connections")
            await self._engine.dispose()
            self._engine = None
            self._session_factory = None
            self._initialized = False
    
    @asynccontextmanager
    async def session(self) -> AsyncGenerator[AsyncSession, None]:
        """
        Get a database session as a context manager.
        
        Usage:
            async with db_manager.session() as session:
                result = await session.execute(query)
        """
        async with self.session_factory() as session:
            try:
                yield session
                await session.commit()
            except Exception:
                await session.rollback()
                raise
    
    async def execute(self, query, params: Optional[dict] = None):
        """
        Execute a raw SQL query.
        
        Args:
            query: SQL query (string or SQLAlchemy text)
            params: Query parameters
        
        Returns:
            Query result
        """
        if isinstance(query, str):
            query = text(query)
        
        async with self.session() as session:
            result = await session.execute(query, params or {})
            return result
    
    async def health_check(self) -> bool:
        """Check database health."""
        try:
            async with self.session() as session:
                await session.execute(text("SELECT 1"))
            return True
        except Exception as e:
            logger.error("Database health check failed", error=str(e))
            return False


# Global database manager instance
_db_manager: Optional[DatabaseManager] = None


def get_db_manager() -> DatabaseManager:
    """Get the global database manager instance."""
    global _db_manager
    if _db_manager is None:
        _db_manager = DatabaseManager()
    return _db_manager


async def init_db() -> None:
    """Initialize the global database connection."""
    db_manager = get_db_manager()
    await db_manager.init_db()


async def close_db() -> None:
    """Close the global database connection."""
    global _db_manager
    if _db_manager is not None:
        await _db_manager.close_db()
        _db_manager = None


async def get_db_session() -> AsyncGenerator[AsyncSession, None]:
    """
    FastAPI dependency for database sessions.
    
    Usage:
        @app.get("/articles")
        async def get_articles(db: AsyncSession = Depends(get_db_session)):
            ...
    """
    db_manager = get_db_manager()
    async with db_manager.session() as session:
        yield session


# Convenience function for scripts
async def execute_sql(query: str, params: Optional[dict] = None):
    """Execute SQL query using global connection."""
    db_manager = get_db_manager()
    return await db_manager.execute(query, params)

