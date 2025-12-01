#!/usr/bin/env python3
"""
Database Initialization Script for Market Firehose System.

Sets up the database schema and seeds initial data.
"""

import asyncio
import sys
from pathlib import Path

# Add project root to path
sys.path.insert(0, str(Path(__file__).parent.parent))

import asyncpg
import structlog

from src.config import settings
from src.utils.logging import setup_logging

setup_logging()
logger = structlog.get_logger(__name__)


async def create_database():
    """Create the database if it doesn't exist."""
    # Parse connection URL
    url = settings.database.url
    
    # Connect to postgres database to create our database
    # Extract database name from URL
    db_name = url.split("/")[-1].split("?")[0]
    admin_url = url.rsplit("/", 1)[0] + "/postgres"
    
    # Remove asyncpg prefix if present
    admin_url = admin_url.replace("postgresql+asyncpg://", "postgresql://")
    
    try:
        conn = await asyncpg.connect(admin_url)
        
        # Check if database exists
        exists = await conn.fetchval(
            "SELECT 1 FROM pg_database WHERE datname = $1",
            db_name
        )
        
        if not exists:
            await conn.execute(f'CREATE DATABASE "{db_name}"')
            logger.info(f"Created database: {db_name}")
        else:
            logger.info(f"Database already exists: {db_name}")
        
        await conn.close()
        
    except Exception as e:
        logger.error(f"Error creating database: {e}")
        raise


async def run_schema():
    """Run the schema SQL file."""
    schema_path = Path(__file__).parent.parent / "src" / "db" / "schema.sql"
    
    if not schema_path.exists():
        logger.error(f"Schema file not found: {schema_path}")
        return False
    
    schema_sql = schema_path.read_text()
    
    # Connect to database
    url = settings.database.url.replace("postgresql+asyncpg://", "postgresql://")
    
    try:
        conn = await asyncpg.connect(url)
        
        # Run schema
        await conn.execute(schema_sql)
        logger.info("Schema applied successfully")
        
        await conn.close()
        return True
        
    except Exception as e:
        logger.error(f"Error applying schema: {e}")
        return False


async def seed_sectors():
    """Run the sector seed SQL file."""
    seed_path = Path(__file__).parent / "seed_sectors.sql"
    
    if not seed_path.exists():
        logger.warning(f"Seed file not found: {seed_path}")
        return False
    
    seed_sql = seed_path.read_text()
    
    # Connect to database
    url = settings.database.url.replace("postgresql+asyncpg://", "postgresql://")
    
    try:
        conn = await asyncpg.connect(url)
        
        # Run seed
        await conn.execute(seed_sql)
        logger.info("Sectors seeded successfully")
        
        await conn.close()
        return True
        
    except Exception as e:
        logger.error(f"Error seeding sectors: {e}")
        return False


async def create_sample_sources():
    """Create sample feed sources for testing."""
    url = settings.database.url.replace("postgresql+asyncpg://", "postgresql://")
    
    sources = [
        {
            "name": "Reuters Business News",
            "source_type": "rss",
            "url": "https://feeds.reuters.com/reuters/businessNews",
            "config": {
                "feed_url": "https://feeds.reuters.com/reuters/businessNews",
                "polling_interval_seconds": 60,
                "max_articles_per_poll": 50,
            },
        },
        {
            "name": "Yahoo Finance",
            "source_type": "rss",
            "url": "https://finance.yahoo.com/news/rssindex",
            "config": {
                "feed_url": "https://finance.yahoo.com/news/rssindex",
                "polling_interval_seconds": 120,
                "max_articles_per_poll": 30,
            },
        },
        {
            "name": "MarketWatch Headlines",
            "source_type": "rss",
            "url": "https://feeds.marketwatch.com/marketwatch/topstories",
            "config": {
                "feed_url": "https://feeds.marketwatch.com/marketwatch/topstories",
                "polling_interval_seconds": 90,
                "max_articles_per_poll": 40,
            },
        },
    ]
    
    try:
        conn = await asyncpg.connect(url)
        
        for source in sources:
            import json
            import uuid
            
            await conn.execute("""
                INSERT INTO sources (id, name, source_type, url, config, is_active, priority)
                VALUES ($1, $2, $3, $4, $5::jsonb, TRUE, 0)
                ON CONFLICT (name) DO NOTHING
            """, 
                str(uuid.uuid4()),
                source["name"],
                source["source_type"],
                source["url"],
                json.dumps(source["config"]),
            )
        
        logger.info(f"Created {len(sources)} sample sources")
        
        await conn.close()
        return True
        
    except Exception as e:
        logger.error(f"Error creating sample sources: {e}")
        return False


async def verify_setup():
    """Verify the database setup."""
    url = settings.database.url.replace("postgresql+asyncpg://", "postgresql://")
    
    try:
        conn = await asyncpg.connect(url)
        
        # Count tables
        tables = await conn.fetch("""
            SELECT table_name 
            FROM information_schema.tables 
            WHERE table_schema = 'public'
        """)
        
        # Count sectors
        sector_count = await conn.fetchval("SELECT COUNT(*) FROM sectors")
        
        # Count sources
        source_count = await conn.fetchval("SELECT COUNT(*) FROM sources")
        
        logger.info(f"Database setup verified:")
        logger.info(f"  - Tables: {len(tables)}")
        logger.info(f"  - Sectors: {sector_count}")
        logger.info(f"  - Sources: {source_count}")
        
        await conn.close()
        
        return len(tables) >= 7
        
    except Exception as e:
        logger.error(f"Verification failed: {e}")
        return False


async def main():
    """Run database initialization."""
    logger.info("=" * 60)
    logger.info("Market Firehose System - Database Initialization")
    logger.info("=" * 60)
    
    # Step 1: Create database
    logger.info("\n[1/5] Creating database...")
    try:
        await create_database()
    except Exception as e:
        logger.warning(f"Could not create database (may already exist): {e}")
    
    # Step 2: Run schema
    logger.info("\n[2/5] Applying schema...")
    if not await run_schema():
        logger.error("Failed to apply schema")
        return 1
    
    # Step 3: Seed sectors
    logger.info("\n[3/5] Seeding sectors...")
    if not await seed_sectors():
        logger.warning("Failed to seed sectors (may already exist)")
    
    # Step 4: Create sample sources
    logger.info("\n[4/5] Creating sample sources...")
    if not await create_sample_sources():
        logger.warning("Failed to create sample sources")
    
    # Step 5: Verify
    logger.info("\n[5/5] Verifying setup...")
    if not await verify_setup():
        logger.error("Verification failed")
        return 1
    
    logger.info("\n" + "=" * 60)
    logger.info("Database initialization complete!")
    logger.info("=" * 60)
    
    return 0


if __name__ == "__main__":
    exit_code = asyncio.run(main())
    sys.exit(exit_code)

