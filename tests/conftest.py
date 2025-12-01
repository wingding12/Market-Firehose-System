"""
Pytest configuration and fixtures for Market Firehose System tests.
"""

import asyncio
import pytest
from typing import AsyncGenerator, Generator
from unittest.mock import MagicMock, AsyncMock


@pytest.fixture(scope="session")
def event_loop() -> Generator:
    """Create event loop for async tests."""
    loop = asyncio.get_event_loop_policy().new_event_loop()
    yield loop
    loop.close()


@pytest.fixture
def mock_openai_client():
    """Mock OpenAI client for testing."""
    client = MagicMock()
    client.chat = MagicMock()
    client.chat.completions = MagicMock()
    client.chat.completions.create = AsyncMock()
    return client


@pytest.fixture
def mock_redis():
    """Mock Redis client for testing."""
    redis = MagicMock()
    redis.ping = AsyncMock(return_value=True)
    redis.get = AsyncMock(return_value=None)
    redis.set = AsyncMock(return_value=True)
    redis.xadd = AsyncMock(return_value="1234-0")
    redis.xread = AsyncMock(return_value=[])
    redis.publish = AsyncMock(return_value=1)
    return redis


@pytest.fixture
def sample_article_data():
    """Sample article data for testing."""
    return {
        "raw_content": """
        Apple Inc. (AAPL) reported quarterly earnings that exceeded Wall Street 
        expectations. The tech giant posted revenue of $89.5 billion, beating 
        analyst estimates of $87.1 billion. CEO Tim Cook attributed the strong 
        performance to robust iPhone sales and growing services revenue.
        
        The company's stock rose 3% in after-hours trading following the announcement.
        Analysts from Goldman Sachs and Morgan Stanley have raised their price targets.
        """,
        "external_id": "article-12345",
        "external_url": "https://example.com/apple-earnings",
        "title": "Apple Reports Record Q4 Earnings",
        "publisher": "Financial Times",
        "author": "Jane Smith",
    }


@pytest.fixture
def sample_llm_response():
    """Sample LLM extraction response."""
    return {
        "publisher": "Financial Times",
        "author": "Jane Smith",
        "published_date": "2024-01-15T16:30:00Z",
        "title": "Apple Reports Record Q4 Earnings",
        "summary": "Apple exceeded Q4 earnings expectations with $89.5B revenue, driven by strong iPhone sales and services growth.",
        "mentioned_tickers": ["AAPL"],
        "mentioned_companies": ["Apple Inc.", "Goldman Sachs", "Morgan Stanley"],
        "mentioned_people": ["Tim Cook"],
        "sectors": ["technology", "earnings-reports"],
        "sentiment": "positive",
        "sentiment_score": 0.78,
        "sentiment_reasoning": "Strong earnings beat, stock price increase, analyst upgrades indicate bullish sentiment.",
    }


@pytest.fixture
def sample_rss_feed():
    """Sample RSS feed content."""
    return """<?xml version="1.0" encoding="UTF-8"?>
    <rss version="2.0">
        <channel>
            <title>Financial News</title>
            <link>https://example.com</link>
            <description>Latest financial news</description>
            <item>
                <title>Apple Stock Rises on Earnings Beat</title>
                <link>https://example.com/article/1</link>
                <description>Apple reported better than expected earnings...</description>
                <pubDate>Mon, 15 Jan 2024 10:30:00 GMT</pubDate>
                <author>john@example.com (John Doe)</author>
                <guid>article-1</guid>
            </item>
            <item>
                <title>Fed Signals Rate Cut Possible</title>
                <link>https://example.com/article/2</link>
                <description>Federal Reserve officials hinted at potential rate cuts...</description>
                <pubDate>Mon, 15 Jan 2024 09:00:00 GMT</pubDate>
                <author>jane@example.com (Jane Smith)</author>
                <guid>article-2</guid>
            </item>
        </channel>
    </rss>
    """


@pytest.fixture
def sample_webhook_payload():
    """Sample webhook payload."""
    return {
        "articles": [
            {
                "id": "ext-123",
                "title": "NVIDIA Announces New AI Chip",
                "content": "NVIDIA Corporation unveiled its latest AI processor...",
                "url": "https://example.com/nvidia",
                "published_date": "2024-01-15T14:00:00Z",
                "source": "Tech News",
            }
        ]
    }

