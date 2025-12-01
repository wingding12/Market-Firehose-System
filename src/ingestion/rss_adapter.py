"""
RSS Feed Adapter for Market Firehose System.

Fetches articles from RSS/Atom feeds.
"""

import asyncio
import time
from datetime import datetime
from typing import Any, Dict, List, Optional
from email.utils import parsedate_to_datetime

import aiohttp
import feedparser
import structlog

from src.ingestion.base_adapter import PollingFeedAdapter, FetchResult
from src.models.article import ArticleCreate
from src.models.source import SourceInDB

logger = structlog.get_logger(__name__)


class RSSFeedAdapter(PollingFeedAdapter):
    """
    Adapter for RSS and Atom feeds.
    
    Features:
    - Async HTTP fetching
    - Entry deduplication by ID/link
    - Full content extraction when available
    - Date parsing with fallbacks
    """
    
    def __init__(self, source: SourceInDB):
        super().__init__(source)
        
        self.feed_url = self.config.get("feed_url", source.url)
        self.max_articles = self.config.get("max_articles_per_poll", 50)
        self.parse_full_content = self.config.get("parse_full_content", True)
        
        self._seen_ids: set = set()
        self._http_session: Optional[aiohttp.ClientSession] = None
    
    def validate_config(self) -> tuple[bool, Optional[str]]:
        """Validate RSS configuration."""
        if not self.feed_url:
            return False, "feed_url is required"
        
        if not self.feed_url.startswith(("http://", "https://")):
            return False, "feed_url must be a valid HTTP(S) URL"
        
        return True, None
    
    async def setup(self) -> None:
        """Initialize HTTP session."""
        if self._http_session is None:
            self._http_session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=30),
                headers={"User-Agent": "MarketFirehose/1.0"},
            )
    
    async def cleanup(self) -> None:
        """Close HTTP session."""
        if self._http_session:
            await self._http_session.close()
            self._http_session = None
    
    async def fetch(self) -> FetchResult:
        """
        Fetch articles from the RSS feed.
        
        Returns:
            FetchResult with parsed articles
        """
        start_time = time.perf_counter()
        
        try:
            # Ensure session is initialized
            await self.setup()
            
            # Fetch feed content
            async with self._http_session.get(self.feed_url) as response:
                if response.status != 200:
                    return FetchResult(
                        success=False,
                        articles=[],
                        error=f"HTTP {response.status}",
                        fetch_duration_ms=(time.perf_counter() - start_time) * 1000,
                    )
                
                content = await response.text()
            
            # Parse feed
            feed = feedparser.parse(content)
            
            if feed.bozo and feed.bozo_exception:
                self.logger.warning(
                    "Feed parsing warning",
                    error=str(feed.bozo_exception),
                )
            
            # Extract articles
            articles = []
            for entry in feed.entries[:self.max_articles]:
                article = self._parse_entry(entry, feed.feed)
                if article:
                    articles.append(article)
            
            duration_ms = (time.perf_counter() - start_time) * 1000
            
            self.logger.info(
                "RSS feed fetched",
                articles_count=len(articles),
                duration_ms=round(duration_ms, 2),
            )
            
            return FetchResult(
                success=True,
                articles=articles,
                fetch_duration_ms=duration_ms,
                source_metadata={
                    "feed_title": feed.feed.get("title"),
                    "feed_link": feed.feed.get("link"),
                    "entries_total": len(feed.entries),
                },
            )
            
        except asyncio.TimeoutError:
            return FetchResult(
                success=False,
                articles=[],
                error="Request timeout",
                fetch_duration_ms=(time.perf_counter() - start_time) * 1000,
            )
        except Exception as e:
            self.logger.error("RSS fetch failed", error=str(e))
            return FetchResult(
                success=False,
                articles=[],
                error=str(e),
                fetch_duration_ms=(time.perf_counter() - start_time) * 1000,
            )
    
    def _parse_entry(
        self,
        entry: Dict[str, Any],
        feed_info: Dict[str, Any],
    ) -> Optional[ArticleCreate]:
        """
        Parse a single feed entry into an ArticleCreate.
        
        Args:
            entry: Feed entry from feedparser
            feed_info: Feed-level metadata
        
        Returns:
            ArticleCreate or None if invalid/duplicate
        """
        # Get entry ID for deduplication
        entry_id = entry.get("id") or entry.get("link") or entry.get("title")
        
        if not entry_id:
            return None
        
        # Skip if already seen
        if entry_id in self._seen_ids:
            return None
        
        self._seen_ids.add(entry_id)
        
        # Limit seen IDs to prevent memory growth
        if len(self._seen_ids) > 10000:
            # Remove oldest half
            self._seen_ids = set(list(self._seen_ids)[-5000:])
        
        # Extract content
        content = self._extract_content(entry)
        
        if not content or len(content.strip()) < 50:
            return None
        
        # Extract metadata
        title = entry.get("title", "").strip()
        link = entry.get("link", "")
        author = self._extract_author(entry)
        published = self._extract_date(entry)
        publisher = feed_info.get("title", self.source.name)
        
        return self._create_article(
            raw_content=content,
            external_id=entry_id,
            external_url=link,
            title=title,
            publisher=publisher,
            author=author,
            published_date=published,
            raw_metadata={
                "feed_entry": {
                    "id": entry.get("id"),
                    "link": link,
                    "tags": [t.get("term") for t in entry.get("tags", [])],
                },
            },
        )
    
    def _extract_content(self, entry: Dict[str, Any]) -> str:
        """Extract the best available content from an entry."""
        # Try content first (usually full article)
        if entry.get("content"):
            for content in entry["content"]:
                if content.get("value"):
                    return self._clean_html(content["value"])
        
        # Fall back to summary
        if entry.get("summary"):
            return self._clean_html(entry["summary"])
        
        # Last resort: title + description
        parts = []
        if entry.get("title"):
            parts.append(entry["title"])
        if entry.get("description"):
            parts.append(self._clean_html(entry["description"]))
        
        return "\n\n".join(parts)
    
    def _extract_author(self, entry: Dict[str, Any]) -> Optional[str]:
        """Extract author name from entry."""
        if entry.get("author"):
            return entry["author"]
        
        if entry.get("author_detail", {}).get("name"):
            return entry["author_detail"]["name"]
        
        if entry.get("authors"):
            names = [a.get("name") for a in entry["authors"] if a.get("name")]
            if names:
                return ", ".join(names)
        
        return None
    
    def _extract_date(self, entry: Dict[str, Any]) -> Optional[datetime]:
        """Extract publication date from entry."""
        # Try parsed dates first
        for field in ["published_parsed", "updated_parsed", "created_parsed"]:
            if entry.get(field):
                try:
                    return datetime(*entry[field][:6])
                except Exception:
                    pass
        
        # Try string dates
        for field in ["published", "updated", "created"]:
            if entry.get(field):
                try:
                    return parsedate_to_datetime(entry[field])
                except Exception:
                    pass
        
        return None
    
    def _clean_html(self, html: str) -> str:
        """
        Clean HTML content to plain text.
        
        Basic implementation - production should use proper HTML parser.
        """
        import re
        
        # Remove script and style tags
        text = re.sub(r"<script[^>]*>.*?</script>", "", html, flags=re.DOTALL | re.IGNORECASE)
        text = re.sub(r"<style[^>]*>.*?</style>", "", text, flags=re.DOTALL | re.IGNORECASE)
        
        # Remove HTML tags
        text = re.sub(r"<[^>]+>", " ", text)
        
        # Decode HTML entities
        import html
        text = html.unescape(text)
        
        # Normalize whitespace
        text = re.sub(r"\s+", " ", text).strip()
        
        return text

