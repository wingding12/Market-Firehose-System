"""
API Polling Adapter for Market Firehose System.

Fetches articles from REST APIs.
"""

import asyncio
import time
from datetime import datetime
from typing import Any, Dict, List, Optional

import aiohttp
import structlog

from src.ingestion.base_adapter import PollingFeedAdapter, FetchResult
from src.models.article import ArticleCreate
from src.models.source import SourceInDB

logger = structlog.get_logger(__name__)


class APIFeedAdapter(PollingFeedAdapter):
    """
    Adapter for REST API sources.
    
    Features:
    - Multiple authentication methods
    - Pagination support
    - Custom header/parameter configuration
    - Response path navigation
    """
    
    def __init__(self, source: SourceInDB):
        super().__init__(source)
        
        self.base_url = self.config.get("base_url", source.url)
        self.endpoint = self.config.get("endpoint", "")
        self.auth_type = self.config.get("auth_type")  # api_key, bearer, basic
        self.auth_header = self.config.get("auth_header", "Authorization")
        self.auth_value = self.config.get("auth_value", "")
        self.headers = self.config.get("headers", {})
        self.params = self.config.get("params", {})
        self.max_articles = self.config.get("max_articles_per_poll", 100)
        
        # Response parsing
        self.articles_path = self.config.get("articles_path", "articles")  # JSON path
        self.pagination_type = self.config.get("pagination_type")  # cursor, offset, page
        self.pagination_param = self.config.get("pagination_param", "page")
        self.max_pages = self.config.get("max_pages", 5)
        
        # Field mapping
        self.field_mapping = self.config.get("field_mapping", {})
        
        self._http_session: Optional[aiohttp.ClientSession] = None
        self._last_cursor: Optional[str] = None
    
    def validate_config(self) -> tuple[bool, Optional[str]]:
        """Validate API configuration."""
        if not self.base_url:
            return False, "base_url is required"
        
        if not self.base_url.startswith(("http://", "https://")):
            return False, "base_url must be a valid HTTP(S) URL"
        
        return True, None
    
    async def setup(self) -> None:
        """Initialize HTTP session with authentication."""
        headers = {"User-Agent": "MarketFirehose/1.0"}
        headers.update(self.headers)
        
        # Add authentication
        if self.auth_type == "api_key":
            headers[self.auth_header] = self.auth_value
        elif self.auth_type == "bearer":
            headers["Authorization"] = f"Bearer {self.auth_value}"
        
        self._http_session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=60),
            headers=headers,
        )
    
    async def cleanup(self) -> None:
        """Close HTTP session."""
        if self._http_session:
            await self._http_session.close()
            self._http_session = None
    
    async def fetch(self) -> FetchResult:
        """
        Fetch articles from the API.
        
        Returns:
            FetchResult with parsed articles
        """
        start_time = time.perf_counter()
        
        try:
            # Ensure session is initialized
            await self.setup()
            
            all_articles = []
            page = 1
            cursor = self._last_cursor
            
            while len(all_articles) < self.max_articles and page <= self.max_pages:
                # Build URL and params
                url = f"{self.base_url.rstrip('/')}/{self.endpoint.lstrip('/')}"
                params = dict(self.params)
                
                # Add pagination
                if self.pagination_type == "cursor" and cursor:
                    params[self.pagination_param] = cursor
                elif self.pagination_type == "offset":
                    params[self.pagination_param] = len(all_articles)
                elif self.pagination_type == "page":
                    params[self.pagination_param] = page
                
                # Make request
                async with self._http_session.get(url, params=params) as response:
                    if response.status != 200:
                        if page == 1:
                            return FetchResult(
                                success=False,
                                articles=[],
                                error=f"HTTP {response.status}",
                                fetch_duration_ms=(time.perf_counter() - start_time) * 1000,
                            )
                        break
                    
                    data = await response.json()
                
                # Extract articles from response
                articles_data = self._navigate_path(data, self.articles_path)
                
                if not articles_data:
                    break
                
                if not isinstance(articles_data, list):
                    articles_data = [articles_data]
                
                # Parse articles
                for item in articles_data:
                    article = self._parse_article(item)
                    if article:
                        all_articles.append(article)
                
                # Check for more pages
                if len(articles_data) == 0:
                    break
                
                # Get next cursor if applicable
                if self.pagination_type == "cursor":
                    cursor = self._extract_cursor(data)
                    if not cursor:
                        break
                
                page += 1
            
            # Save cursor for next poll
            if self.pagination_type == "cursor" and cursor:
                self._last_cursor = cursor
            
            duration_ms = (time.perf_counter() - start_time) * 1000
            
            self.logger.info(
                "API fetch completed",
                articles_count=len(all_articles),
                pages_fetched=page,
                duration_ms=round(duration_ms, 2),
            )
            
            return FetchResult(
                success=True,
                articles=all_articles[:self.max_articles],
                fetch_duration_ms=duration_ms,
            )
            
        except asyncio.TimeoutError:
            return FetchResult(
                success=False,
                articles=[],
                error="Request timeout",
                fetch_duration_ms=(time.perf_counter() - start_time) * 1000,
            )
        except Exception as e:
            self.logger.error("API fetch failed", error=str(e))
            return FetchResult(
                success=False,
                articles=[],
                error=str(e),
                fetch_duration_ms=(time.perf_counter() - start_time) * 1000,
            )
    
    def _navigate_path(
        self,
        data: Any,
        path: str,
    ) -> Any:
        """
        Navigate a dot-separated path in JSON data.
        
        Args:
            data: JSON data
            path: Dot-separated path (e.g., "response.articles")
        
        Returns:
            Value at path or None
        """
        if not path:
            return data
        
        current = data
        for key in path.split("."):
            if isinstance(current, dict):
                current = current.get(key)
            elif isinstance(current, list) and key.isdigit():
                idx = int(key)
                current = current[idx] if idx < len(current) else None
            else:
                return None
            
            if current is None:
                return None
        
        return current
    
    def _extract_cursor(self, data: Dict[str, Any]) -> Optional[str]:
        """Extract pagination cursor from response."""
        cursor_path = self.config.get("cursor_path", "next_cursor")
        cursor = self._navigate_path(data, cursor_path)
        return str(cursor) if cursor else None
    
    def _parse_article(
        self,
        item: Dict[str, Any],
    ) -> Optional[ArticleCreate]:
        """
        Parse an article from API response.
        
        Uses field_mapping config to map API fields to ArticleCreate fields.
        """
        # Apply field mapping
        mapping = {
            "content": ["content", "body", "text", "description"],
            "title": ["title", "headline", "name"],
            "external_id": ["id", "article_id", "guid"],
            "external_url": ["url", "link", "web_url"],
            "author": ["author", "byline", "author_name"],
            "publisher": ["source", "publisher", "source_name"],
            "published_date": ["published_at", "publish_date", "date", "created_at"],
        }
        mapping.update(self.field_mapping)
        
        def get_field(field_name: str) -> Any:
            paths = mapping.get(field_name, [field_name])
            if isinstance(paths, str):
                paths = [paths]
            for path in paths:
                value = self._navigate_path(item, path)
                if value is not None:
                    return value
            return None
        
        # Get content (required)
        content = get_field("content")
        if not content or len(str(content).strip()) < 10:
            return None
        
        # Parse date
        published_date = None
        date_value = get_field("published_date")
        if date_value:
            try:
                if isinstance(date_value, str):
                    published_date = datetime.fromisoformat(
                        date_value.replace("Z", "+00:00")
                    )
                elif isinstance(date_value, (int, float)):
                    published_date = datetime.fromtimestamp(date_value)
            except Exception:
                pass
        
        return self._create_article(
            raw_content=str(content),
            external_id=str(get_field("external_id")) if get_field("external_id") else None,
            external_url=get_field("external_url"),
            title=get_field("title"),
            publisher=get_field("publisher"),
            author=get_field("author"),
            published_date=published_date,
            raw_metadata={"api_response": item},
        )

