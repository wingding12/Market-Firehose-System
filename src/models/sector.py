"""
Sector models for Market Firehose System.

Defines market sector classifications for articles.
"""

from datetime import datetime
from typing import List, Optional
from uuid import UUID

from pydantic import BaseModel, Field, field_validator


class SectorBase(BaseModel):
    """Base sector model with common fields."""
    
    name: str = Field(
        ..., 
        min_length=1, 
        max_length=100,
        description="Sector display name"
    )
    slug: str = Field(
        ..., 
        min_length=1, 
        max_length=100,
        description="URL-friendly slug"
    )
    description: Optional[str] = Field(None, description="Sector description")
    keywords: List[str] = Field(
        default_factory=list,
        description="Keywords for LLM classification"
    )
    
    @field_validator('slug')
    @classmethod
    def validate_slug(cls, v: str) -> str:
        """Ensure slug is lowercase and URL-friendly."""
        import re
        slug = v.lower().strip()
        if not re.match(r'^[a-z0-9-]+$', slug):
            raise ValueError("Slug must contain only lowercase letters, numbers, and hyphens")
        return slug


class SectorCreate(SectorBase):
    """Model for creating a new sector."""
    
    parent_sector_id: Optional[int] = Field(
        None,
        description="Parent sector ID for hierarchy"
    )
    is_active: bool = Field(default=True)
    display_order: int = Field(default=0)


class SectorInDB(SectorBase):
    """Full sector model as stored in database."""
    
    id: int = Field(..., description="Unique sector ID")
    parent_sector_id: Optional[int] = None
    is_active: bool = True
    display_order: int = 0
    
    # Timestamps
    created_at: datetime = Field(default_factory=datetime.utcnow)
    updated_at: datetime = Field(default_factory=datetime.utcnow)
    
    class Config:
        from_attributes = True


class Sector(SectorInDB):
    """
    Sector model for API responses.
    
    Extends SectorInDB with optional nested children.
    """
    
    children: List["Sector"] = Field(
        default_factory=list,
        description="Child sectors"
    )
    article_count: int = Field(
        default=0,
        description="Number of articles in this sector"
    )


# Update forward reference
Sector.model_rebuild()


class SectorTree(BaseModel):
    """Hierarchical sector tree for display."""
    
    sectors: List[Sector] = Field(
        default_factory=list,
        description="Top-level sectors with children"
    )


class ArticleSector(BaseModel):
    """
    Article-sector relationship model.
    
    Represents the many-to-many relationship between articles and sectors
    with confidence scoring from LLM classification.
    """
    
    article_id: UUID = Field(..., description="Article ID")
    sector_id: int = Field(..., description="Sector ID")
    confidence: float = Field(
        default=1.0,
        ge=0.0,
        le=1.0,
        description="LLM classification confidence"
    )
    is_primary: bool = Field(
        default=False,
        description="Whether this is the primary sector"
    )
    
    # Optional denormalized fields for convenience
    sector_name: Optional[str] = None
    sector_slug: Optional[str] = None
    
    class Config:
        from_attributes = True


class SectorClassification(BaseModel):
    """
    Sector classification result from LLM.
    
    Used as output from the LLM classification step.
    """
    
    sector_slug: str = Field(..., description="Sector slug")
    confidence: float = Field(
        ...,
        ge=0.0,
        le=1.0,
        description="Classification confidence"
    )
    reasoning: Optional[str] = Field(
        None,
        description="LLM reasoning for classification"
    )


class SectorStats(BaseModel):
    """Sector statistics for analytics."""
    
    sector_id: int
    sector_name: str
    sector_slug: str
    parent_name: Optional[str] = None
    
    # Counts
    total_articles: int
    articles_today: int
    articles_this_week: int
    
    # Sentiment breakdown
    positive_count: int
    negative_count: int
    neutral_count: int
    
    # Trends
    avg_articles_per_day: float
    trend_direction: str  # "up", "down", "stable"
    trend_percentage: float

