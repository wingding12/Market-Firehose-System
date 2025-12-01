"""
Webhook Adapter for Market Firehose System.

Receives articles via HTTP POST webhooks from external systems.
"""

import hashlib
import hmac
import json
from datetime import datetime
from typing import Any, AsyncIterator, Dict, List, Optional

from fastapi import Request, HTTPException
import structlog

from src.ingestion.base_adapter import StreamingFeedAdapter, FetchResult
from src.models.article import ArticleCreate
from src.models.source import SourceInDB

logger = structlog.get_logger(__name__)


class WebhookAdapter(StreamingFeedAdapter):
    """
    Adapter for receiving articles via webhooks.
    
    Features:
    - Signature validation (HMAC)
    - Multiple payload formats
    - Request validation
    """
    
    def __init__(self, source: SourceInDB):
        super().__init__(source)
        
        self.secret_key = self.config.get("secret_key")
        self.signature_header = self.config.get("signature_header", "X-Signature")
        self.expected_content_type = self.config.get(
            "expected_content_type",
            "application/json"
        )
    
    def validate_config(self) -> tuple[bool, Optional[str]]:
        """Validate webhook configuration."""
        # Webhooks don't require much config
        return True, None
    
    async def stream(self) -> AsyncIterator[ArticleCreate]:
        """
        Webhooks don't stream - articles come via HTTP requests.
        
        This is a placeholder for the streaming interface.
        """
        # Never yields - articles are pushed via receive_webhook
        return
        yield  # Makes this a generator
    
    async def receive_webhook(
        self,
        request: Request,
    ) -> List[ArticleCreate]:
        """
        Process an incoming webhook request.
        
        Args:
            request: FastAPI request object
        
        Returns:
            List of ArticleCreate instances
        
        Raises:
            HTTPException: If validation fails
        """
        # Validate content type
        content_type = request.headers.get("content-type", "")
        if self.expected_content_type not in content_type:
            raise HTTPException(
                status_code=415,
                detail=f"Expected {self.expected_content_type}",
            )
        
        # Get body
        body = await request.body()
        
        # Validate signature if configured
        if self.secret_key:
            signature = request.headers.get(self.signature_header)
            if not self._validate_signature(body, signature):
                raise HTTPException(
                    status_code=401,
                    detail="Invalid signature",
                )
        
        # Parse payload
        try:
            payload = json.loads(body)
        except json.JSONDecodeError:
            raise HTTPException(
                status_code=400,
                detail="Invalid JSON",
            )
        
        # Convert to articles
        articles = self._parse_payload(payload)
        
        self.logger.info(
            "Webhook received",
            articles_count=len(articles),
        )
        
        return articles
    
    def _validate_signature(
        self,
        body: bytes,
        signature: Optional[str],
    ) -> bool:
        """
        Validate HMAC signature.
        
        Args:
            body: Request body
            signature: Provided signature
        
        Returns:
            True if valid
        """
        if not signature:
            return False
        
        expected = hmac.new(
            self.secret_key.encode(),
            body,
            hashlib.sha256,
        ).hexdigest()
        
        # Handle different signature formats
        if signature.startswith("sha256="):
            signature = signature[7:]
        
        return hmac.compare_digest(expected, signature)
    
    def _parse_payload(
        self,
        payload: Any,
    ) -> List[ArticleCreate]:
        """
        Parse webhook payload into articles.
        
        Supports multiple formats:
        - Single article object
        - Array of articles
        - Wrapped in "data" or "articles" key
        
        Args:
            payload: Parsed JSON payload
        
        Returns:
            List of ArticleCreate
        """
        articles = []
        
        # Unwrap if nested
        if isinstance(payload, dict):
            if "articles" in payload:
                items = payload["articles"]
            elif "data" in payload:
                items = payload["data"]
            else:
                items = [payload]
        elif isinstance(payload, list):
            items = payload
        else:
            return articles
        
        # Ensure items is a list
        if not isinstance(items, list):
            items = [items]
        
        # Parse each item
        for item in items:
            article = self._parse_article_item(item)
            if article:
                articles.append(article)
        
        return articles
    
    def _parse_article_item(
        self,
        item: Dict[str, Any],
    ) -> Optional[ArticleCreate]:
        """
        Parse a single article item from the payload.
        
        Args:
            item: Article data
        
        Returns:
            ArticleCreate or None
        """
        # Get content (required)
        content = (
            item.get("content") or
            item.get("body") or
            item.get("text") or
            item.get("raw_content")
        )
        
        if not content or len(content.strip()) < 10:
            return None
        
        # Parse date if present
        published_date = None
        date_str = item.get("published_date") or item.get("date") or item.get("published")
        if date_str:
            try:
                if isinstance(date_str, str):
                    published_date = datetime.fromisoformat(
                        date_str.replace("Z", "+00:00")
                    )
                elif isinstance(date_str, (int, float)):
                    published_date = datetime.fromtimestamp(date_str)
            except Exception:
                pass
        
        return self._create_article(
            raw_content=content,
            external_id=item.get("id") or item.get("external_id"),
            external_url=item.get("url") or item.get("link") or item.get("external_url"),
            title=item.get("title") or item.get("headline"),
            publisher=item.get("publisher") or item.get("source"),
            author=item.get("author") or item.get("byline"),
            published_date=published_date,
            raw_html=item.get("html") or item.get("raw_html"),
            raw_metadata=item.get("metadata") or {},
        )


# =============================================================================
# FASTAPI ROUTE HELPER
# =============================================================================

from fastapi import APIRouter, Depends
from uuid import UUID

from src.db.database import get_db_session
from src.db.repositories.source_repo import SourceRepository
from src.db.repositories.article_repo import ArticleRepository

webhook_router = APIRouter(prefix="/webhooks", tags=["Webhooks"])


@webhook_router.post("/{source_id}")
async def receive_webhook(
    source_id: UUID,
    request: Request,
    db = Depends(get_db_session),
):
    """
    Receive articles via webhook for a specific source.
    
    The source must be configured with type 'webhook'.
    """
    # Get source
    source_repo = SourceRepository(db)
    source = await source_repo.get_by_id(source_id)
    
    if not source:
        raise HTTPException(status_code=404, detail="Source not found")
    
    if source.source_type.value != "webhook":
        raise HTTPException(
            status_code=400,
            detail="Source is not a webhook type",
        )
    
    # Create adapter and process
    adapter = WebhookAdapter(source)
    articles = await adapter.receive_webhook(request)
    
    # Save articles
    article_repo = ArticleRepository(db)
    created, duplicates = await article_repo.create_batch(articles)
    
    # Update source stats
    await source_repo.update_poll_status(
        source_id=source_id,
        success=True,
        article_count=len(created),
    )
    
    return {
        "received": len(articles),
        "created": len(created),
        "duplicates": duplicates,
    }

