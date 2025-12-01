"""
Pydantic models for Market Firehose System.

Provides type-safe data validation and serialization for all entities.
"""

from src.models.article import (
    Article,
    ArticleCreate,
    ArticleUpdate,
    ArticleInDB,
    ArticleResponse,
    ArticleBatchCreate,
    ProcessingStatus,
    Sentiment,
)
from src.models.source import (
    Source,
    SourceCreate,
    SourceUpdate,
    SourceInDB,
    SourceType,
)
from src.models.sector import (
    Sector,
    SectorCreate,
    SectorInDB,
    ArticleSector,
)
from src.models.subscriber import (
    Subscriber,
    SubscriberCreate,
    SubscriberUpdate,
    SubscriberInDB,
    SubscriptionType,
    DeliveryLog,
)

__all__ = [
    # Article models
    "Article",
    "ArticleCreate",
    "ArticleUpdate",
    "ArticleInDB",
    "ArticleResponse",
    "ArticleBatchCreate",
    "ProcessingStatus",
    "Sentiment",
    # Source models
    "Source",
    "SourceCreate",
    "SourceUpdate",
    "SourceInDB",
    "SourceType",
    # Sector models
    "Sector",
    "SectorCreate",
    "SectorInDB",
    "ArticleSector",
    # Subscriber models
    "Subscriber",
    "SubscriberCreate",
    "SubscriberUpdate",
    "SubscriberInDB",
    "SubscriptionType",
    "DeliveryLog",
]

