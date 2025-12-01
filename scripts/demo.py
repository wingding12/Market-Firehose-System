#!/usr/bin/env python3
"""
Demo Script for Market Firehose System.

Demonstrates the system's capabilities by:
1. Ingesting sample articles
2. Processing them through the LLM
3. Showing the extracted data
"""

import asyncio
import sys
from pathlib import Path
from datetime import datetime
from uuid import uuid4

# Add project root to path
sys.path.insert(0, str(Path(__file__).parent.parent))

import structlog

from src.config import settings
from src.utils.logging import setup_logging
from src.db.database import init_db, close_db, get_db_manager
from src.db.repositories.article_repo import ArticleRepository
from src.models.article import ArticleCreate, ProcessingStatus
from src.services.llm_parser import LLMArticleParser

setup_logging()
logger = structlog.get_logger(__name__)


# Sample financial articles for testing
SAMPLE_ARTICLES = [
    {
        "title": "Apple Reports Record Q4 Earnings, Stock Jumps 5%",
        "content": """
        Apple Inc. (NASDAQ: AAPL) reported its fourth-quarter earnings on Thursday, 
        exceeding Wall Street expectations and sending shares up 5% in after-hours trading.
        
        The tech giant posted revenue of $89.5 billion, beating analyst estimates of 
        $87.1 billion. Earnings per share came in at $1.46, above the consensus estimate 
        of $1.39.
        
        CEO Tim Cook attributed the strong performance to robust iPhone 15 sales and 
        continued growth in the company's services division, which now generates over 
        $22 billion in quarterly revenue.
        
        "We're thrilled with our results this quarter," Cook said in a statement. 
        "The iPhone 15 lineup has been incredibly well-received, and our services 
        business continues to reach new heights."
        
        Analysts from Goldman Sachs and Morgan Stanley have raised their price targets 
        following the earnings beat, with Goldman setting a new target of $220.
        
        The company also announced a $90 billion share buyback program, demonstrating 
        confidence in its future growth prospects.
        """,
        "publisher": "Financial Times",
        "author": "Sarah Johnson",
    },
    {
        "title": "Federal Reserve Signals Potential Rate Cuts in 2024",
        "content": """
        The Federal Reserve held interest rates steady on Wednesday but signaled that 
        rate cuts could be on the horizon as inflation continues to cool.
        
        Fed Chair Jerome Powell indicated that the central bank sees "good progress" 
        on bringing inflation back to its 2% target, suggesting that the aggressive 
        rate hiking cycle may have reached its peak.
        
        "The economy has proven to be remarkably resilient," Powell said at the 
        post-meeting press conference. "We believe we are well-positioned to respond 
        to changing economic conditions."
        
        Markets rallied on the news, with the S&P 500 gaining 1.2% and the Nasdaq 
        Composite rising 1.5%. Treasury yields fell sharply, with the 10-year yield 
        dropping to 4.2%.
        
        Economists at JPMorgan now expect the Fed to begin cutting rates in the 
        second quarter of 2024, with a total of 100 basis points of cuts expected 
        by year-end.
        
        The housing market could be a major beneficiary of lower rates, with mortgage 
        rates potentially falling below 6% by mid-2024.
        """,
        "publisher": "Reuters",
        "author": "Michael Chen",
    },
    {
        "title": "NVIDIA Unveils Next-Generation AI Chip, Shares Surge",
        "content": """
        NVIDIA Corporation (NASDAQ: NVDA) announced its next-generation H200 AI 
        accelerator chip on Tuesday, promising significant performance improvements 
        for artificial intelligence workloads.
        
        The new chip delivers up to 2x the performance of the current H100 for large 
        language model inference, according to the company. Major cloud providers 
        including Amazon Web Services, Microsoft Azure, and Google Cloud have already 
        committed to deploying the new hardware.
        
        CEO Jensen Huang unveiled the chip at the company's GTC conference, calling it 
        "the most advanced AI processor ever created."
        
        "The demand for AI computing is accelerating faster than anyone anticipated," 
        Huang said. "Every company is now racing to deploy generative AI, and they 
        need the most powerful infrastructure available."
        
        NVIDIA shares jumped 8% following the announcement, pushing the company's 
        market capitalization above $1.5 trillion. The stock has gained over 200% 
        year-to-date amid the AI boom.
        
        Analysts at Bank of America raised their price target to $700, citing the 
        company's dominant position in the AI chip market.
        """,
        "publisher": "Bloomberg",
        "author": "Lisa Park",
    },
]


async def ingest_sample_articles():
    """Ingest sample articles into the database."""
    logger.info("Ingesting sample articles...")
    
    db_manager = get_db_manager()
    
    async with db_manager.session() as session:
        repo = ArticleRepository(session)
        
        articles_to_create = []
        for sample in SAMPLE_ARTICLES:
            article = ArticleCreate(
                raw_content=sample["content"],
                title=sample["title"],
                publisher=sample["publisher"],
                author=sample["author"],
                external_id=f"demo-{uuid4().hex[:8]}",
                external_url=f"https://example.com/article/{uuid4().hex[:8]}",
            )
            articles_to_create.append(article)
        
        created, duplicates = await repo.create_batch(articles_to_create)
        
        logger.info(
            f"Ingested {len(created)} articles ({duplicates} duplicates skipped)"
        )
        
        return created


async def process_articles(articles):
    """Process articles through the LLM parser."""
    logger.info("Processing articles through LLM...")
    
    if not settings.openai.api_key or settings.openai.api_key == "your-openai-api-key-here":
        logger.warning("OpenAI API key not configured - skipping LLM processing")
        logger.info("Set OPENAI_API_KEY in .env to enable LLM processing")
        return []
    
    parser = LLMArticleParser()
    
    results = []
    for article in articles:
        logger.info(f"Processing: {article.title[:50]}...")
        
        result = await parser.parse_article(
            article.raw_content or article.body,
            known_metadata={
                "title": article.title,
                "publisher": article.publisher,
                "author": article.author,
            }
        )
        
        if result.success:
            results.append((article, result))
            logger.info(f"  ✓ Parsed successfully ({result.tokens_used} tokens)")
        else:
            logger.error(f"  ✗ Failed: {result.error}")
    
    await parser.close()
    return results


def display_results(results):
    """Display extraction results."""
    logger.info("\n" + "=" * 70)
    logger.info("EXTRACTION RESULTS")
    logger.info("=" * 70)
    
    for article, result in results:
        extraction = result.extraction
        
        print(f"\n{'─' * 70}")
        print(f"📰 {extraction.title}")
        print(f"{'─' * 70}")
        print(f"Publisher: {extraction.publisher}")
        print(f"Author: {extraction.author}")
        print(f"Date: {extraction.published_date}")
        print()
        print(f"📝 Summary:")
        print(f"   {extraction.summary}")
        print()
        print(f"🏷️  Sectors: {', '.join(extraction.sectors)}")
        print(f"📈 Tickers: {', '.join(extraction.mentioned_tickers) or 'None'}")
        print(f"🏢 Companies: {', '.join(extraction.mentioned_companies[:5])}")
        print(f"👤 People: {', '.join(extraction.mentioned_people[:5])}")
        print()
        print(f"💭 Sentiment: {extraction.sentiment.value} ({extraction.sentiment_score:+.2f})")
        print()
        print(f"⚡ Processing: {result.duration_ms:.0f}ms, {result.tokens_used} tokens")


async def show_database_stats():
    """Show database statistics."""
    db_manager = get_db_manager()
    
    async with db_manager.session() as session:
        repo = ArticleRepository(session)
        stats = await repo.get_stats(hours=24)
    
    print("\n" + "=" * 70)
    print("DATABASE STATISTICS")
    print("=" * 70)
    print(f"Total articles: {stats['total']}")
    print(f"Completed: {stats['completed']}")
    print(f"Pending: {stats['pending']}")
    print(f"Processing: {stats['processing']}")
    print(f"Failed: {stats['failed']}")
    print(f"Avg processing time: {stats['avg_duration_ms']:.0f}ms")
    print(f"Last 24 hours: {stats['last_24h_count']}")


async def main():
    """Run the demo."""
    print("\n" + "=" * 70)
    print("🔥 MARKET FIREHOSE SYSTEM - DEMO")
    print("=" * 70)
    print()
    
    # Initialize database
    logger.info("Initializing database connection...")
    await init_db()
    
    try:
        # Step 1: Ingest articles
        articles = await ingest_sample_articles()
        
        if not articles:
            logger.warning("No new articles to process")
            await show_database_stats()
            return
        
        # Step 2: Process through LLM
        results = await process_articles(articles)
        
        # Step 3: Display results
        if results:
            display_results(results)
        
        # Step 4: Show stats
        await show_database_stats()
        
        print("\n" + "=" * 70)
        print("✅ Demo completed successfully!")
        print("=" * 70)
        print()
        print("Next steps:")
        print("  1. Start the API: uvicorn src.main:app --reload")
        print("  2. View docs at: http://localhost:8000/docs")
        print("  3. Query articles: GET /api/v1/articles")
        print()
        
    finally:
        await close_db()


if __name__ == "__main__":
    asyncio.run(main())

