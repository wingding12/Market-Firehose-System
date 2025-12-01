"""
LLM-powered Article Parser for Market Firehose System.

Uses OpenAI GPT-4o-mini to extract structured data from unstructured
financial news articles. Optimized for high throughput and accuracy.
"""

import asyncio
import json
import time
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

import structlog
from openai import AsyncOpenAI
from tenacity import (
    retry,
    stop_after_attempt,
    wait_exponential,
    retry_if_exception_type,
)

from src.config import settings
from src.models.article import (
    ArticleLLMExtraction,
    Sentiment,
)
from src.services.prompts import (
    ARTICLE_PARSER_SYSTEM_PROMPT,
    build_extraction_prompt,
    ARTICLE_EXTRACTION_SCHEMA,
)
from src.utils.metrics import get_metrics, MetricNames

logger = structlog.get_logger(__name__)


@dataclass
class ParseResult:
    """Result of parsing an article."""
    success: bool
    extraction: Optional[ArticleLLMExtraction]
    error: Optional[str]
    tokens_used: int
    duration_ms: float
    model_used: str


class LLMArticleParser:
    """
    LLM-powered article parser using OpenAI GPT-4o-mini.
    
    Features:
    - Async operation for high throughput
    - Automatic retry with exponential backoff
    - Token tracking for cost management
    - Structured JSON output parsing
    """
    
    def __init__(
        self,
        api_key: Optional[str] = None,
        model: Optional[str] = None,
        max_tokens: Optional[int] = None,
        temperature: Optional[float] = None,
    ):
        """
        Initialize the LLM parser.
        
        Args:
            api_key: OpenAI API key (defaults to settings)
            model: Model to use (defaults to gpt-4o-mini)
            max_tokens: Max tokens per request
            temperature: Generation temperature (lower = more deterministic)
        """
        self.api_key = api_key or settings.openai.api_key
        self.model = model or settings.openai.model
        self.max_tokens = max_tokens or settings.openai.max_tokens
        self.temperature = temperature or settings.openai.temperature
        
        # Initialize async client
        self.client = AsyncOpenAI(api_key=self.api_key)
        
        # Metrics
        self.metrics = get_metrics()
        
        logger.info(
            "LLM parser initialized",
            model=self.model,
            max_tokens=self.max_tokens,
        )
    
    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=2, max=30),
        retry=retry_if_exception_type((Exception,)),
        before_sleep=lambda retry_state: logger.warning(
            "Retrying LLM call",
            attempt=retry_state.attempt_number,
            error=str(retry_state.outcome.exception()) if retry_state.outcome else None,
        ),
    )
    async def _call_llm(
        self,
        system_prompt: str,
        user_prompt: str,
    ) -> Tuple[str, int]:
        """
        Make an LLM API call with retry logic.
        
        Args:
            system_prompt: System message
            user_prompt: User message
        
        Returns:
            Tuple of (response_text, tokens_used)
        """
        response = await self.client.chat.completions.create(
            model=self.model,
            messages=[
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
            max_tokens=self.max_tokens,
            temperature=self.temperature,
            response_format={"type": "json_object"},
        )
        
        content = response.choices[0].message.content
        tokens = response.usage.total_tokens if response.usage else 0
        
        return content, tokens
    
    async def parse_article(
        self,
        raw_content: str,
        known_metadata: Optional[Dict[str, Any]] = None,
    ) -> ParseResult:
        """
        Parse a single article and extract structured data.
        
        Args:
            raw_content: Raw article text
            known_metadata: Any pre-extracted metadata (title, author, etc.)
        
        Returns:
            ParseResult with extraction or error
        """
        start_time = time.perf_counter()
        
        try:
            # Build prompt
            user_prompt = build_extraction_prompt(
                article_text=raw_content,
                known_metadata=known_metadata,
            )
            
            # Call LLM
            response_text, tokens_used = await self._call_llm(
                system_prompt=ARTICLE_PARSER_SYSTEM_PROMPT,
                user_prompt=user_prompt,
            )
            
            # Parse JSON response
            data = json.loads(response_text)
            
            # Validate and create extraction model
            extraction = self._parse_extraction_response(data)
            
            duration_ms = (time.perf_counter() - start_time) * 1000
            
            # Record metrics
            await self.metrics.histogram(
                MetricNames.PROCESSING_LATENCY,
                duration_ms,
            )
            await self.metrics.increment(MetricNames.LLM_TOKENS_USED, tokens_used)
            
            logger.debug(
                "Article parsed successfully",
                tokens=tokens_used,
                duration_ms=round(duration_ms, 2),
                sectors=extraction.sectors,
                sentiment=extraction.sentiment.value,
            )
            
            return ParseResult(
                success=True,
                extraction=extraction,
                error=None,
                tokens_used=tokens_used,
                duration_ms=duration_ms,
                model_used=self.model,
            )
            
        except json.JSONDecodeError as e:
            duration_ms = (time.perf_counter() - start_time) * 1000
            logger.error("Failed to parse LLM JSON response", error=str(e))
            return ParseResult(
                success=False,
                extraction=None,
                error=f"JSON parse error: {str(e)}",
                tokens_used=0,
                duration_ms=duration_ms,
                model_used=self.model,
            )
            
        except Exception as e:
            duration_ms = (time.perf_counter() - start_time) * 1000
            logger.error("LLM parsing failed", error=str(e))
            return ParseResult(
                success=False,
                extraction=None,
                error=str(e),
                tokens_used=0,
                duration_ms=duration_ms,
                model_used=self.model,
            )
    
    async def parse_batch(
        self,
        articles: List[Tuple[str, Optional[Dict[str, Any]]]],
        concurrency: int = 10,
    ) -> List[ParseResult]:
        """
        Parse multiple articles in parallel.
        
        Args:
            articles: List of (raw_content, known_metadata) tuples
            concurrency: Max concurrent LLM calls
        
        Returns:
            List of ParseResults in same order as input
        """
        semaphore = asyncio.Semaphore(concurrency)
        
        async def parse_with_limit(
            raw_content: str,
            metadata: Optional[Dict[str, Any]],
        ) -> ParseResult:
            async with semaphore:
                return await self.parse_article(raw_content, metadata)
        
        tasks = [
            parse_with_limit(content, metadata)
            for content, metadata in articles
        ]
        
        results = await asyncio.gather(*tasks, return_exceptions=True)
        
        # Convert exceptions to ParseResults
        processed_results = []
        for result in results:
            if isinstance(result, Exception):
                processed_results.append(ParseResult(
                    success=False,
                    extraction=None,
                    error=str(result),
                    tokens_used=0,
                    duration_ms=0,
                    model_used=self.model,
                ))
            else:
                processed_results.append(result)
        
        # Log batch summary
        successful = sum(1 for r in processed_results if r.success)
        total_tokens = sum(r.tokens_used for r in processed_results)
        
        logger.info(
            "Batch parsing completed",
            total=len(articles),
            successful=successful,
            failed=len(articles) - successful,
            total_tokens=total_tokens,
        )
        
        return processed_results
    
    def _parse_extraction_response(
        self,
        data: Dict[str, Any],
    ) -> ArticleLLMExtraction:
        """
        Parse and validate LLM response into ArticleLLMExtraction.
        
        Args:
            data: Parsed JSON from LLM
        
        Returns:
            Validated ArticleLLMExtraction
        """
        # Parse sentiment
        sentiment_str = data.get("sentiment", "neutral").lower()
        try:
            sentiment = Sentiment(sentiment_str)
        except ValueError:
            sentiment = Sentiment.NEUTRAL
        
        # Parse sentiment score
        sentiment_score = data.get("sentiment_score", 0.0)
        if not isinstance(sentiment_score, (int, float)):
            sentiment_score = 0.0
        sentiment_score = max(-1.0, min(1.0, float(sentiment_score)))
        
        # Parse date
        published_date = None
        if data.get("published_date"):
            try:
                published_date = datetime.fromisoformat(
                    data["published_date"].replace("Z", "+00:00")
                )
            except (ValueError, AttributeError):
                pass
        
        # Validate tickers (uppercase, 1-5 chars)
        tickers = []
        for ticker in data.get("mentioned_tickers", []):
            if isinstance(ticker, str):
                ticker = ticker.upper().strip()
                if 1 <= len(ticker) <= 5 and ticker.isalpha():
                    tickers.append(ticker)
        
        # Build sector confidences (default to 0.9 for now)
        sectors = data.get("sectors", [])
        sector_confidences = {s: 0.9 for s in sectors}
        
        return ArticleLLMExtraction(
            publisher=data.get("publisher"),
            author=data.get("author"),
            published_date=published_date,
            title=data.get("title", "Untitled"),
            body=data.get("body", ""),  # Usually we keep original body
            summary=data.get("summary"),
            mentioned_tickers=tickers,
            mentioned_companies=data.get("mentioned_companies", []),
            mentioned_people=data.get("mentioned_people", []),
            sectors=sectors,
            sector_confidences=sector_confidences,
            sentiment=sentiment,
            sentiment_score=sentiment_score,
        )
    
    async def close(self):
        """Close the async client."""
        await self.client.close()


# =============================================================================
# CONVENIENCE FUNCTIONS
# =============================================================================

_parser_instance: Optional[LLMArticleParser] = None


def get_parser() -> LLMArticleParser:
    """Get or create the global parser instance."""
    global _parser_instance
    if _parser_instance is None:
        _parser_instance = LLMArticleParser()
    return _parser_instance


async def parse_article(
    raw_content: str,
    known_metadata: Optional[Dict[str, Any]] = None,
) -> ParseResult:
    """Convenience function to parse a single article."""
    parser = get_parser()
    return await parser.parse_article(raw_content, known_metadata)


async def parse_articles_batch(
    articles: List[Tuple[str, Optional[Dict[str, Any]]]],
    concurrency: int = 10,
) -> List[ParseResult]:
    """Convenience function to parse multiple articles."""
    parser = get_parser()
    return await parser.parse_batch(articles, concurrency)

