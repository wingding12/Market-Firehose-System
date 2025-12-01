"""
Source management endpoints for Market Firehose System.
"""

from typing import Any, Dict, List, Optional
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy.ext.asyncio import AsyncSession

from src.db.database import get_db_session
from src.db.repositories.source_repo import SourceRepository
from src.models.source import (
    Source,
    SourceCreate,
    SourceUpdate,
    SourceType,
    SourceStats,
)

router = APIRouter(prefix="/sources", tags=["Sources"])


@router.post("", status_code=201, response_model=Source)
async def create_source(
    source: SourceCreate,
    db: AsyncSession = Depends(get_db_session),
) -> Source:
    """
    Create a new article source.
    
    Supports source types:
    - **rss**: RSS/Atom feed polling
    - **api**: REST API polling
    - **webhook**: Incoming webhook receiver
    - **scraper**: Web scraper
    - **manual**: Manual article submission
    """
    repo = SourceRepository(db)
    
    # Check for duplicate name
    existing = await repo.get_by_name(source.name)
    if existing:
        raise HTTPException(
            status_code=409,
            detail=f"Source with name '{source.name}' already exists"
        )
    
    created = await repo.create(source)
    return Source.model_validate(created)


@router.get("", response_model=List[Source])
async def list_sources(
    source_type: Optional[SourceType] = Query(None, description="Filter by type"),
    is_active: Optional[bool] = Query(None, description="Filter by active status"),
    limit: int = Query(100, ge=1, le=500),
    offset: int = Query(0, ge=0),
    db: AsyncSession = Depends(get_db_session),
) -> List[Source]:
    """
    List all configured sources.
    """
    repo = SourceRepository(db)
    sources = await repo.list_sources(
        source_type=source_type,
        is_active=is_active,
        limit=limit,
        offset=offset,
    )
    return [Source.model_validate(s) for s in sources]


@router.get("/{source_id}", response_model=Source)
async def get_source(
    source_id: UUID,
    db: AsyncSession = Depends(get_db_session),
) -> Source:
    """
    Get a source by ID.
    """
    repo = SourceRepository(db)
    source = await repo.get_by_id(source_id)
    
    if not source:
        raise HTTPException(status_code=404, detail="Source not found")
    
    return Source.model_validate(source)


@router.patch("/{source_id}", response_model=Source)
async def update_source(
    source_id: UUID,
    update: SourceUpdate,
    db: AsyncSession = Depends(get_db_session),
) -> Source:
    """
    Update a source configuration.
    """
    repo = SourceRepository(db)
    updated = await repo.update(source_id, update)
    
    if not updated:
        raise HTTPException(status_code=404, detail="Source not found")
    
    return Source.model_validate(updated)


@router.delete("/{source_id}", status_code=204)
async def delete_source(
    source_id: UUID,
    db: AsyncSession = Depends(get_db_session),
) -> None:
    """
    Delete a source.
    
    Note: This will not delete associated articles.
    """
    repo = SourceRepository(db)
    deleted = await repo.delete(source_id)
    
    if not deleted:
        raise HTTPException(status_code=404, detail="Source not found")


@router.get("/{source_id}/stats", response_model=SourceStats)
async def get_source_stats(
    source_id: UUID,
    db: AsyncSession = Depends(get_db_session),
) -> SourceStats:
    """
    Get statistics for a source.
    
    Returns article counts, error rates, and timing information.
    """
    repo = SourceRepository(db)
    stats = await repo.get_stats(source_id)
    
    if not stats:
        raise HTTPException(status_code=404, detail="Source not found")
    
    return stats

