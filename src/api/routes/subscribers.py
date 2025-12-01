"""
Subscriber management endpoints for Market Firehose System.
"""

from typing import Any, Dict, List, Optional
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy.ext.asyncio import AsyncSession

from src.db.database import get_db_session
from src.db.repositories.subscriber_repo import SubscriberRepository
from src.models.subscriber import (
    Subscriber,
    SubscriberCreate,
    SubscriberUpdate,
    SubscriptionType,
    SubscriberStats,
)

router = APIRouter(prefix="/subscribers", tags=["Subscribers"])


@router.post("", status_code=201)
async def create_subscriber(
    subscriber: SubscriberCreate,
    db: AsyncSession = Depends(get_db_session),
) -> Dict[str, Any]:
    """
    Create a new subscriber.
    
    Returns the subscriber details and API key (shown only once).
    
    Subscription types:
    - **websocket**: Real-time WebSocket streaming
    - **webhook**: HTTP POST callbacks
    - **queue**: Redis queue for async consumption
    - **polling**: REST API polling
    """
    repo = SubscriberRepository(db)
    created, api_key = await repo.create(subscriber, generate_key=True)
    
    return {
        "subscriber": Subscriber.model_validate(created).model_dump(),
        "api_key": api_key,  # Only shown once!
        "warning": "Save this API key - it will not be shown again",
    }


@router.get("", response_model=List[Subscriber])
async def list_subscribers(
    subscription_type: Optional[SubscriptionType] = Query(None),
    is_active: Optional[bool] = Query(None),
    limit: int = Query(100, ge=1, le=500),
    offset: int = Query(0, ge=0),
    db: AsyncSession = Depends(get_db_session),
) -> List[Subscriber]:
    """
    List all subscribers.
    """
    repo = SubscriberRepository(db)
    subscribers = await repo.list_subscribers(
        subscription_type=subscription_type,
        is_active=is_active,
        limit=limit,
        offset=offset,
    )
    return [Subscriber.model_validate(s) for s in subscribers]


@router.get("/{subscriber_id}", response_model=Subscriber)
async def get_subscriber(
    subscriber_id: UUID,
    db: AsyncSession = Depends(get_db_session),
) -> Subscriber:
    """
    Get a subscriber by ID.
    """
    repo = SubscriberRepository(db)
    subscriber = await repo.get_by_id(subscriber_id)
    
    if not subscriber:
        raise HTTPException(status_code=404, detail="Subscriber not found")
    
    return Subscriber.model_validate(subscriber)


@router.patch("/{subscriber_id}", response_model=Subscriber)
async def update_subscriber(
    subscriber_id: UUID,
    update: SubscriberUpdate,
    db: AsyncSession = Depends(get_db_session),
) -> Subscriber:
    """
    Update a subscriber configuration.
    """
    repo = SubscriberRepository(db)
    updated = await repo.update(subscriber_id, update)
    
    if not updated:
        raise HTTPException(status_code=404, detail="Subscriber not found")
    
    return Subscriber.model_validate(updated)


@router.delete("/{subscriber_id}", status_code=204)
async def delete_subscriber(
    subscriber_id: UUID,
    db: AsyncSession = Depends(get_db_session),
) -> None:
    """
    Delete a subscriber.
    """
    repo = SubscriberRepository(db)
    deleted = await repo.delete(subscriber_id)
    
    if not deleted:
        raise HTTPException(status_code=404, detail="Subscriber not found")


@router.get("/{subscriber_id}/stats", response_model=SubscriberStats)
async def get_subscriber_stats(
    subscriber_id: UUID,
    db: AsyncSession = Depends(get_db_session),
) -> SubscriberStats:
    """
    Get delivery statistics for a subscriber.
    """
    repo = SubscriberRepository(db)
    stats = await repo.get_stats(subscriber_id)
    
    if not stats:
        raise HTTPException(status_code=404, detail="Subscriber not found")
    
    return stats


@router.post("/{subscriber_id}/regenerate-key")
async def regenerate_api_key(
    subscriber_id: UUID,
    db: AsyncSession = Depends(get_db_session),
) -> Dict[str, Any]:
    """
    Regenerate API key for a subscriber.
    
    The old key will be immediately invalidated.
    """
    repo = SubscriberRepository(db)
    subscriber = await repo.get_by_id(subscriber_id)
    
    if not subscriber:
        raise HTTPException(status_code=404, detail="Subscriber not found")
    
    # Generate new key
    new_key, new_hash = repo.generate_api_key()
    
    # Update in database
    from sqlalchemy import text
    await db.execute(
        text("UPDATE subscribers SET api_key_hash = :hash WHERE id = :id"),
        {"hash": new_hash, "id": str(subscriber_id)}
    )
    await db.commit()
    
    return {
        "api_key": new_key,
        "warning": "Save this API key - it will not be shown again",
    }

