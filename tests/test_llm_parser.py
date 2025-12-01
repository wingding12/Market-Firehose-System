"""
Tests for LLM Article Parser.
"""

import pytest
from unittest.mock import AsyncMock, MagicMock, patch
from datetime import datetime

from src.services.llm_parser import LLMArticleParser, ParseResult
from src.services.prompts import build_extraction_prompt, get_sector_slugs_for_prompt
from src.models.article import Sentiment


class TestPrompts:
    """Tests for prompt building."""
    
    def test_build_extraction_prompt_basic(self):
        """Test basic prompt building."""
        prompt = build_extraction_prompt("This is a test article about Apple stock.")
        
        assert "This is a test article" in prompt
        assert "ALLOWED SECTOR SLUGS" in prompt
        assert "technology" in prompt
    
    def test_build_extraction_prompt_with_metadata(self):
        """Test prompt with known metadata."""
        prompt = build_extraction_prompt(
            "Article content here",
            known_metadata={
                "title": "Apple Reports Record Earnings",
                "publisher": "Reuters",
            }
        )
        
        assert "Apple Reports Record Earnings" in prompt
        assert "Reuters" in prompt
        assert "KNOWN METADATA" in prompt
    
    def test_get_sector_slugs(self):
        """Test sector slugs list."""
        slugs = get_sector_slugs_for_prompt()
        
        assert "technology" in slugs
        assert "healthcare" in slugs
        assert "semiconductors" in slugs
        assert "fintech" in slugs


class TestLLMParser:
    """Tests for LLM parser."""
    
    @pytest.fixture
    def parser(self):
        """Create a parser instance with mocked client."""
        with patch("src.services.llm_parser.AsyncOpenAI"):
            parser = LLMArticleParser(api_key="test-key")
            return parser
    
    def test_parse_extraction_response_valid(self, parser):
        """Test parsing a valid LLM response."""
        response_data = {
            "publisher": "Reuters",
            "author": "John Doe",
            "published_date": "2024-01-15T10:30:00Z",
            "title": "Apple Reports Q4 Earnings Beat",
            "summary": "Apple exceeded analyst expectations.",
            "mentioned_tickers": ["AAPL", "MSFT"],
            "mentioned_companies": ["Apple Inc.", "Microsoft"],
            "mentioned_people": ["Tim Cook"],
            "sectors": ["technology", "earnings-reports"],
            "sentiment": "positive",
            "sentiment_score": 0.75,
            "sentiment_reasoning": "Strong earnings beat."
        }
        
        extraction = parser._parse_extraction_response(response_data)
        
        assert extraction.publisher == "Reuters"
        assert extraction.author == "John Doe"
        assert extraction.title == "Apple Reports Q4 Earnings Beat"
        assert extraction.mentioned_tickers == ["AAPL", "MSFT"]
        assert extraction.sentiment == Sentiment.POSITIVE
        assert extraction.sentiment_score == 0.75
        assert "technology" in extraction.sectors
    
    def test_parse_extraction_response_missing_fields(self, parser):
        """Test parsing with missing optional fields."""
        response_data = {
            "title": "Test Article",
            "summary": "A summary",
            "sectors": ["technology"],
            "sentiment": "neutral",
            "sentiment_score": 0.0,
        }
        
        extraction = parser._parse_extraction_response(response_data)
        
        assert extraction.title == "Test Article"
        assert extraction.publisher is None
        assert extraction.author is None
        assert extraction.sentiment == Sentiment.NEUTRAL
    
    def test_parse_extraction_response_invalid_sentiment(self, parser):
        """Test handling invalid sentiment value."""
        response_data = {
            "title": "Test",
            "summary": "Summary",
            "sectors": [],
            "sentiment": "invalid_sentiment",
            "sentiment_score": 0.5,
        }
        
        extraction = parser._parse_extraction_response(response_data)
        
        # Should default to neutral
        assert extraction.sentiment == Sentiment.NEUTRAL
    
    def test_parse_extraction_response_ticker_validation(self, parser):
        """Test ticker symbol validation."""
        response_data = {
            "title": "Test",
            "summary": "Summary",
            "sectors": [],
            "sentiment": "neutral",
            "sentiment_score": 0,
            "mentioned_tickers": ["AAPL", "TOOLONG", "123", "MSFT", "valid"],
        }
        
        extraction = parser._parse_extraction_response(response_data)
        
        # Should only include valid tickers (uppercase, 1-5 alpha chars)
        assert "AAPL" in extraction.mentioned_tickers
        assert "MSFT" in extraction.mentioned_tickers
        assert "VALID" in extraction.mentioned_tickers  # Uppercased
        assert "TOOLONG" not in extraction.mentioned_tickers
        assert "123" not in extraction.mentioned_tickers
    
    def test_parse_extraction_response_date_parsing(self, parser):
        """Test date parsing from various formats."""
        # ISO format with Z
        response_data = {
            "title": "Test",
            "summary": "Summary",
            "sectors": [],
            "sentiment": "neutral",
            "sentiment_score": 0,
            "published_date": "2024-01-15T10:30:00Z",
        }
        
        extraction = parser._parse_extraction_response(response_data)
        
        assert extraction.published_date is not None
        assert extraction.published_date.year == 2024
        assert extraction.published_date.month == 1
        assert extraction.published_date.day == 15
    
    @pytest.mark.asyncio
    async def test_parse_article_success(self, parser):
        """Test successful article parsing."""
        mock_response = MagicMock()
        mock_response.choices = [MagicMock()]
        mock_response.choices[0].message.content = '''{
            "title": "Test Article",
            "summary": "This is a test",
            "sectors": ["technology"],
            "sentiment": "positive",
            "sentiment_score": 0.5
        }'''
        mock_response.usage = MagicMock()
        mock_response.usage.total_tokens = 100
        
        parser.client.chat.completions.create = AsyncMock(return_value=mock_response)
        
        result = await parser.parse_article("This is test content for parsing.")
        
        assert result.success
        assert result.extraction is not None
        assert result.extraction.title == "Test Article"
        assert result.tokens_used == 100
    
    @pytest.mark.asyncio
    async def test_parse_article_json_error(self, parser):
        """Test handling of invalid JSON response."""
        mock_response = MagicMock()
        mock_response.choices = [MagicMock()]
        mock_response.choices[0].message.content = "Invalid JSON response"
        mock_response.usage = MagicMock()
        mock_response.usage.total_tokens = 50
        
        parser.client.chat.completions.create = AsyncMock(return_value=mock_response)
        
        result = await parser.parse_article("Test content")
        
        assert not result.success
        assert result.extraction is None
        assert "JSON parse error" in result.error


class TestParseResult:
    """Tests for ParseResult dataclass."""
    
    def test_success_result(self):
        """Test successful parse result."""
        result = ParseResult(
            success=True,
            extraction=MagicMock(),
            error=None,
            tokens_used=150,
            duration_ms=1234.5,
            model_used="gpt-4o-mini",
        )
        
        assert result.success
        assert result.tokens_used == 150
        assert result.model_used == "gpt-4o-mini"
    
    def test_failure_result(self):
        """Test failed parse result."""
        result = ParseResult(
            success=False,
            extraction=None,
            error="API timeout",
            tokens_used=0,
            duration_ms=5000.0,
            model_used="gpt-4o-mini",
        )
        
        assert not result.success
        assert result.error == "API timeout"
        assert result.extraction is None

