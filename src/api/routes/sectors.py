"""
Sector endpoints for Market Firehose System.
"""

from typing import Any, Dict, List

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from src.db.database import get_db_session
from src.models.sector import Sector, SectorInDB, SectorStats
from src.services.sector_service import get_sector_service

router = APIRouter(prefix="/sectors", tags=["Sectors"])


@router.get("", response_model=List[Sector])
async def list_sectors(
    include_children: bool = Query(False, description="Include child sectors"),
    db: AsyncSession = Depends(get_db_session),
) -> List[Sector]:
    """
    List all sectors.
    
    Returns hierarchical structure if include_children is True.
    """
    service = get_sector_service()
    
    if include_children:
        return await service.get_tree()
    else:
        sectors = await service.get_all()
        return [Sector(**s.model_dump(), children=[]) for s in sectors]


@router.get("/top-level", response_model=List[Sector])
async def list_top_level_sectors(
    db: AsyncSession = Depends(get_db_session),
) -> List[Sector]:
    """List top-level sectors only (no parent)."""
    service = get_sector_service()
    sectors = await service.get_top_level()
    return [Sector(**s.model_dump(), children=[]) for s in sectors]


@router.get("/tree", response_model=List[Sector])
async def get_sector_tree(
    db: AsyncSession = Depends(get_db_session),
) -> List[Sector]:
    """Get hierarchical sector tree."""
    service = get_sector_service()
    return await service.get_tree()


@router.get("/{sector_id}", response_model=Sector)
async def get_sector(
    sector_id: int,
    include_children: bool = Query(True),
    db: AsyncSession = Depends(get_db_session),
) -> Sector:
    """Get a sector by ID."""
    service = get_sector_service()
    sector = await service.get_by_id(sector_id)
    
    if not sector:
        raise HTTPException(status_code=404, detail="Sector not found")
    
    children = []
    if include_children:
        child_sectors = await service.get_children(sector_id)
        children = [Sector(**c.model_dump(), children=[]) for c in child_sectors]
    
    return Sector(**sector.model_dump(), children=children)


@router.get("/slug/{slug}", response_model=Sector)
async def get_sector_by_slug(
    slug: str,
    db: AsyncSession = Depends(get_db_session),
) -> Sector:
    """Get a sector by slug."""
    service = get_sector_service()
    sector = await service.get_by_slug(slug)
    
    if not sector:
        raise HTTPException(status_code=404, detail="Sector not found")
    
    return Sector(**sector.model_dump(), children=[])


@router.get("/{sector_id}/stats", response_model=SectorStats)
async def get_sector_stats(
    sector_id: int,
    db: AsyncSession = Depends(get_db_session),
) -> SectorStats:
    """Get statistics for a sector."""
    # Verify sector exists
    service = get_sector_service()
    sector = await service.get_by_id(sector_id)
    
    if not sector:
        raise HTTPException(status_code=404, detail="Sector not found")
    
    # Get stats from database
    result = await db.execute(text("""
        SELECT
            COUNT(asec.article_id) as total_articles,
            COUNT(asec.article_id) FILTER (
                WHERE a.ingested_at >= NOW() - INTERVAL '24 hours'
            ) as articles_today,
            COUNT(asec.article_id) FILTER (
                WHERE a.ingested_at >= NOW() - INTERVAL '7 days'
            ) as articles_this_week,
            COUNT(asec.article_id) FILTER (WHERE a.sentiment = 'positive') as positive_count,
            COUNT(asec.article_id) FILTER (WHERE a.sentiment = 'negative') as negative_count,
            COUNT(asec.article_id) FILTER (WHERE a.sentiment = 'neutral') as neutral_count
        FROM article_sectors asec
        JOIN articles a ON asec.article_id = a.id
        WHERE asec.sector_id = :sector_id
    """), {"sector_id": sector_id})
    
    row = result.fetchone()
    
    # Calculate trend
    avg_per_day = row[2] / 7 if row[2] else 0
    today_vs_avg = row[1] - avg_per_day if avg_per_day else 0
    
    if avg_per_day > 0:
        trend_pct = (today_vs_avg / avg_per_day) * 100
        trend_dir = "up" if trend_pct > 10 else ("down" if trend_pct < -10 else "stable")
    else:
        trend_pct = 0
        trend_dir = "stable"
    
    return SectorStats(
        sector_id=sector_id,
        sector_name=sector.name,
        sector_slug=sector.slug,
        parent_name=None,  # Would need to look up
        total_articles=row[0],
        articles_today=row[1],
        articles_this_week=row[2],
        positive_count=row[3],
        negative_count=row[4],
        neutral_count=row[5],
        avg_articles_per_day=round(avg_per_day, 2),
        trend_direction=trend_dir,
        trend_percentage=round(trend_pct, 2),
    )

