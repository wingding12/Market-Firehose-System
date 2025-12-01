"""
Article models for Market Firehose System.

Defines the core data structures for articles at different stages:
- Raw ingestion (ArticleCreate)
- Processing (ArticleUpdate) 
- Database storage (ArticleInDB)
- API responses (ArticleResponse)
"""

from datetime import datetime
from enum import Enum
from typing import Any, Dict, List, Optional
from uuid import UUID, uuid4

from pydantic import BaseModel, Field, field_validator, computed_field


class ProcessingStatus(str, Enum):
    """Article processing status."""
    PENDING = "pending"
    QUEUED = "queued"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"
    SKIPPED = "skipped"


class Sentiment(str, Enum):
    """Article sentiment classification."""
    POSITIVE = "positive"
    NEGATIVE = "negative"
    NEUTRAL = "neutral"
    MIXED = "mixed"


class ArticleBase(BaseModel):
    """Base article model with common fields."""
    
    title: str = Field(..., min_length=1, max_length=2000, description="Article title")
    body: str = Field(..., min_length=1, description="Article body content")
    
    class Config:
        from_attributes = True


class ArticleCreate(BaseModel):
    """
    Model for creating a new article (ingestion).
    
    This is the input model when raw articles are submitted to the system.
    The raw_content will be processed by the LLM to extract structured fields.
    """
    
    # Source reference
    source_id: Optional[UUID] = Field(None, description="Source feed ID")
    external_id: Optional[str] = Field(None, max_length=512, description="External article ID")
    external_url: Optional[str] = Field(None, max_length=2048, description="Original article URL")
    
    # Raw content (to be processed)
    raw_content: str = Field(..., min_length=10, description="Raw article text to process")
    raw_html: Optional[str] = Field(None, description="Original HTML if available")
    raw_metadata: Optional[Dict[str, Any]] = Field(default_factory=dict, description="Additional metadata")
    
    # Pre-extracted fields (optional, if already known)
    title: Optional[str] = Field(None, max_length=2000, description="Article title if known")
    publisher: Optional[str] = Field(None, max_length=255, description="Publisher name if known")
    author: Optional[str] = Field(None, max_length=255, description="Author name if known")
    published_date: Optional[datetime] = Field(None, description="Publication date if known")
    
    @field_validator('raw_content')
    @classmethod
    def validate_content_length(cls, v: str) -> str:
        """Ensure content is not too short to be meaningful."""
        if len(v.strip()) < 10:
            raise ValueError("Article content must be at least 10 characters")
        return v.strip()


class ArticleBatchCreate(BaseModel):
    """Model for batch article ingestion."""
    
    articles: List[ArticleCreate] = Field(
        ..., 
        min_length=1, 
        max_length=100,
        description="List of articles to ingest"
    )
    priority: int = Field(default=0, ge=-10, le=10, description="Processing priority")
    
    @computed_field
    @property
    def count(self) -> int:
        """Number of articles in batch."""
        return len(self.articles)


class ArticleLLMExtraction(BaseModel):
    """
    Model for LLM-extracted fields.
    
    This represents the structured output from the LLM parsing step.
    """
    
    # Core extracted fields
    publisher: Optional[str] = Field(None, max_length=255, description="Extracted publisher name")
    author: Optional[str] = Field(None, max_length=255, description="Extracted author name")
    published_date: Optional[datetime] = Field(None, description="Extracted publication date")
    title: str = Field(..., max_length=2000, description="Extracted or cleaned title")
    body: str = Field(..., description="Cleaned article body")
    summary: Optional[str] = Field(None, max_length=1000, description="Generated summary")
    
    # Entity extraction
    mentioned_tickers: List[str] = Field(default_factory=list, description="Stock tickers mentioned")
    mentioned_companies: List[str] = Field(default_factory=list, description="Companies mentioned")
    mentioned_people: List[str] = Field(default_factory=list, description="People mentioned")
    
    # Classification
    sectors: List[str] = Field(default_factory=list, description="Relevant sector slugs")
    sector_confidences: Dict[str, float] = Field(
        default_factory=dict, 
        description="Confidence scores per sector"
    )
    
    # Sentiment
    sentiment: Sentiment = Field(default=Sentiment.NEUTRAL, description="Overall sentiment")
    sentiment_score: float = Field(
        default=0.0, 
        ge=-1.0, 
        le=1.0, 
        description="Sentiment score (-1 to 1)"
    )
    
    @field_validator('mentioned_tickers')
    @classmethod
    def validate_tickers(cls, v: List[str]) -> List[str]:
        """Normalize ticker symbols to uppercase."""
        return [ticker.upper().strip() for ticker in v if ticker.strip()]


class ArticleUpdate(BaseModel):
    """Model for updating an article after processing."""
    
    # LLM-extracted fields
    publisher: Optional[str] = None
    author: Optional[str] = None
    published_date: Optional[datetime] = None
    title: Optional[str] = None
    body: Optional[str] = None
    summary: Optional[str] = None
    
    # Entity extraction
    mentioned_tickers: Optional[List[str]] = None
    mentioned_companies: Optional[List[str]] = None
    mentioned_people: Optional[List[str]] = None
    
    # Sentiment
    sentiment: Optional[Sentiment] = None
    sentiment_score: Optional[float] = None
    
    # Processing metadata
    processing_status: Optional[ProcessingStatus] = None
    processing_error: Optional[str] = None
    processing_duration_ms: Optional[int] = None
    llm_model_used: Optional[str] = None
    llm_tokens_used: Optional[int] = None


class ArticleInDB(BaseModel):
    """Full article model as stored in database."""
    
    id: UUID = Field(default_factory=uuid4, description="Unique article ID")
    source_id: Optional[UUID] = None
    
    # External references
    external_id: Optional[str] = None
    external_url: Optional[str] = None
    fingerprint: Optional[str] = None
    
    # Core content
    publisher: Optional[str] = None
    author: Optional[str] = None
    published_date: Optional[datetime] = None
    title: str
    body: str
    summary: Optional[str] = None
    
    # Entity extraction
    mentioned_tickers: List[str] = Field(default_factory=list)
    mentioned_companies: List[str] = Field(default_factory=list)
    mentioned_people: List[str] = Field(default_factory=list)
    
    # Sentiment
    sentiment: Optional[Sentiment] = None
    sentiment_score: Optional[float] = None
    
    # Raw data
    raw_content: Optional[str] = None
    raw_html: Optional[str] = None
    raw_metadata: Dict[str, Any] = Field(default_factory=dict)
    
    # Processing metadata
    processing_status: ProcessingStatus = ProcessingStatus.PENDING
    processing_error: Optional[str] = None
    processing_attempts: int = 0
    processing_duration_ms: Optional[int] = None
    processed_at: Optional[datetime] = None
    llm_model_used: Optional[str] = None
    llm_tokens_used: Optional[int] = None
    
    # Timestamps
    ingested_at: datetime = Field(default_factory=datetime.utcnow)
    created_at: datetime = Field(default_factory=datetime.utcnow)
    updated_at: datetime = Field(default_factory=datetime.utcnow)
    
    class Config:
        from_attributes = True


class ArticleSectorRelation(BaseModel):
    """Article-sector relationship with confidence."""
    
    sector_id: int
    sector_name: str
    sector_slug: str
    confidence: float = Field(ge=0.0, le=1.0)
    is_primary: bool = False


class ArticleResponse(BaseModel):
    """
    Article response model for API output.
    
    Excludes internal fields like raw_content and processing metadata
    unless specifically requested.
    """
    
    id: UUID
    source_id: Optional[UUID] = None
    
    # Core content
    publisher: Optional[str] = None
    author: Optional[str] = None
    published_date: Optional[datetime] = None
    title: str
    body: str
    summary: Optional[str] = None
    
    # External reference
    external_url: Optional[str] = None
    
    # Entity extraction
    mentioned_tickers: List[str] = Field(default_factory=list)
    mentioned_companies: List[str] = Field(default_factory=list)
    mentioned_people: List[str] = Field(default_factory=list)
    
    # Classification
    sectors: List[ArticleSectorRelation] = Field(default_factory=list)
    
    # Sentiment
    sentiment: Optional[Sentiment] = None
    sentiment_score: Optional[float] = None
    
    # Status
    processing_status: ProcessingStatus
    
    # Timestamps
    published_date: Optional[datetime] = None
    ingested_at: datetime
    processed_at: Optional[datetime] = None
    
    class Config:
        from_attributes = True


class Article(ArticleResponse):
    """
    Full article model for internal use.
    
    Extends ArticleResponse with additional fields for internal operations.
    """
    
    raw_content: Optional[str] = None
    raw_metadata: Dict[str, Any] = Field(default_factory=dict)
    processing_error: Optional[str] = None
    processing_attempts: int = 0
    processing_duration_ms: Optional[int] = None
    llm_model_used: Optional[str] = None
    llm_tokens_used: Optional[int] = None

