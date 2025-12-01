"""
LLM Prompt Templates for Market Firehose System.

Structured prompts for extracting financial article metadata using GPT-4o-mini.
Optimized for accuracy, consistency, and token efficiency.
"""

from typing import List

# =============================================================================
# SYSTEM PROMPTS
# =============================================================================

ARTICLE_PARSER_SYSTEM_PROMPT = """You are a financial news analyst AI specializing in parsing and classifying market-related articles. Your task is to extract structured information from raw article text.

You must respond ONLY with valid JSON. No explanations, no markdown, just pure JSON.

Be precise and conservative:
- Only extract information that is explicitly stated
- Use null for missing fields, don't guess
- Stock tickers must be valid symbols (1-5 uppercase letters)
- Dates must be in ISO 8601 format (YYYY-MM-DDTHH:MM:SSZ)
- Sentiment must be based on market impact, not general tone"""

# =============================================================================
# EXTRACTION PROMPT
# =============================================================================

ARTICLE_EXTRACTION_PROMPT = """Extract structured data from this financial article.

ARTICLE TEXT:
{article_text}

{metadata_context}

Extract and return a JSON object with these fields:

{{
  "publisher": "string or null - News source/publication name",
  "author": "string or null - Article author name(s)",
  "published_date": "ISO 8601 datetime or null",
  "title": "string - Clean article headline (remove any prefixes like 'BREAKING:')",
  "summary": "string - 2-3 sentence summary of key points",
  "mentioned_tickers": ["array of stock ticker symbols mentioned (e.g., AAPL, MSFT)"],
  "mentioned_companies": ["array of company names mentioned"],
  "mentioned_people": ["array of notable people mentioned (executives, analysts, etc.)"],
  "sectors": ["array of relevant sector slugs from the allowed list"],
  "sentiment": "positive | negative | neutral | mixed",
  "sentiment_score": "float from -1.0 (very negative) to 1.0 (very positive)",
  "sentiment_reasoning": "brief explanation of sentiment classification"
}}

ALLOWED SECTOR SLUGS:
{sector_slugs}

GUIDELINES:
1. Tickers: Only include if explicitly mentioned or clearly implied (e.g., "Apple" → AAPL)
2. Sectors: Choose 1-3 most relevant sectors. Use sub-sectors when applicable.
3. Sentiment: Base on likely market impact, not article tone
   - positive: bullish news, beats expectations, growth, upgrades
   - negative: bearish news, misses, downgrades, risks
   - neutral: factual reporting, mixed signals
   - mixed: contains both positive and negative elements
4. Summary: Focus on actionable information for investors

Respond with ONLY the JSON object, no other text."""

# =============================================================================
# SECTOR CLASSIFICATION PROMPT
# =============================================================================

SECTOR_CLASSIFICATION_PROMPT = """Classify this financial article into market sectors.

ARTICLE TITLE: {title}
ARTICLE SUMMARY: {summary}
MENTIONED COMPANIES: {companies}

AVAILABLE SECTORS:
{sector_list}

Return a JSON array of sector classifications with confidence scores:

[
  {{"sector_slug": "technology", "confidence": 0.95, "reasoning": "Article discusses tech earnings"}},
  {{"sector_slug": "semiconductors", "confidence": 0.85, "reasoning": "Specific focus on chip industry"}}
]

Rules:
- Return 1-3 sectors maximum
- Confidence must be between 0.5 and 1.0
- Use sub-sectors when they apply more specifically
- The first sector should be the primary classification

Respond with ONLY the JSON array."""

# =============================================================================
# ENTITY EXTRACTION PROMPT
# =============================================================================

ENTITY_EXTRACTION_PROMPT = """Extract financial entities from this text.

TEXT:
{text}

Return a JSON object:

{{
  "tickers": ["AAPL", "MSFT"],
  "companies": ["Apple Inc.", "Microsoft Corporation"],
  "people": ["Tim Cook", "Satya Nadella"],
  "amounts": ["$1.5 billion", "15%"],
  "dates": ["Q4 2024", "January 15, 2025"]
}}

Rules:
- Tickers: 1-5 uppercase letters, must be real stock symbols
- Companies: Full official names when possible
- People: Full names of executives, analysts, officials
- Amounts: Monetary values, percentages, quantities
- Dates: Relative or absolute date references

Respond with ONLY the JSON object."""

# =============================================================================
# SENTIMENT ANALYSIS PROMPT
# =============================================================================

SENTIMENT_ANALYSIS_PROMPT = """Analyze the market sentiment of this financial article.

ARTICLE:
{article_text}

Consider:
1. Impact on stock prices
2. Industry implications
3. Economic indicators
4. Analyst/investor reactions

Return a JSON object:

{{
  "sentiment": "positive | negative | neutral | mixed",
  "score": 0.0,
  "confidence": 0.0,
  "bullish_factors": ["list of positive signals"],
  "bearish_factors": ["list of negative signals"],
  "key_quote": "most impactful quote from article"
}}

Score guide:
- -1.0 to -0.6: Very bearish (major negative news)
- -0.6 to -0.2: Bearish (concerning developments)
- -0.2 to 0.2: Neutral (factual, balanced)
- 0.2 to 0.6: Bullish (positive developments)
- 0.6 to 1.0: Very bullish (major positive news)

Respond with ONLY the JSON object."""

# =============================================================================
# HELPER FUNCTIONS
# =============================================================================

def get_sector_slugs_for_prompt() -> str:
    """Get formatted sector list for prompts."""
    sectors = [
        # Top-level
        "technology", "healthcare", "financials", "consumer-discretionary",
        "consumer-staples", "energy", "industrials", "materials",
        "real-estate", "utilities", "communication-services", "cryptocurrency",
        # Technology sub-sectors
        "software-saas", "semiconductors", "artificial-intelligence",
        "cybersecurity", "hardware-devices",
        # Healthcare sub-sectors
        "biotechnology", "pharmaceuticals", "medical-devices",
        # Financials sub-sectors
        "banking", "insurance", "fintech", "asset-management",
        # Energy sub-sectors
        "oil-gas", "renewable-energy",
        # Special categories
        "macroeconomics", "mergers-acquisitions", "earnings-reports",
        "regulation-policy", "esg"
    ]
    return ", ".join(sectors)


def build_extraction_prompt(
    article_text: str,
    known_metadata: dict = None,
) -> str:
    """
    Build the full extraction prompt with article text and context.
    
    Args:
        article_text: Raw article content
        known_metadata: Any pre-extracted metadata (title, author, etc.)
    
    Returns:
        Formatted prompt string
    """
    # Build metadata context if we have any known info
    metadata_context = ""
    if known_metadata:
        context_parts = []
        if known_metadata.get("title"):
            context_parts.append(f"Known title: {known_metadata['title']}")
        if known_metadata.get("publisher"):
            context_parts.append(f"Known publisher: {known_metadata['publisher']}")
        if known_metadata.get("author"):
            context_parts.append(f"Known author: {known_metadata['author']}")
        if known_metadata.get("published_date"):
            context_parts.append(f"Known date: {known_metadata['published_date']}")
        
        if context_parts:
            metadata_context = "KNOWN METADATA:\n" + "\n".join(context_parts)
    
    return ARTICLE_EXTRACTION_PROMPT.format(
        article_text=article_text[:8000],  # Limit to ~8k chars for token efficiency
        metadata_context=metadata_context,
        sector_slugs=get_sector_slugs_for_prompt(),
    )


def build_sector_prompt(
    title: str,
    summary: str,
    companies: List[str],
    sector_list: str = None,
) -> str:
    """Build sector classification prompt."""
    return SECTOR_CLASSIFICATION_PROMPT.format(
        title=title,
        summary=summary or "No summary available",
        companies=", ".join(companies) if companies else "None mentioned",
        sector_list=sector_list or get_sector_slugs_for_prompt(),
    )


# =============================================================================
# JSON SCHEMA FOR STRUCTURED OUTPUTS
# =============================================================================

ARTICLE_EXTRACTION_SCHEMA = {
    "type": "object",
    "properties": {
        "publisher": {"type": ["string", "null"]},
        "author": {"type": ["string", "null"]},
        "published_date": {"type": ["string", "null"]},
        "title": {"type": "string"},
        "summary": {"type": "string"},
        "mentioned_tickers": {
            "type": "array",
            "items": {"type": "string", "pattern": "^[A-Z]{1,5}$"}
        },
        "mentioned_companies": {
            "type": "array",
            "items": {"type": "string"}
        },
        "mentioned_people": {
            "type": "array",
            "items": {"type": "string"}
        },
        "sectors": {
            "type": "array",
            "items": {"type": "string"}
        },
        "sentiment": {
            "type": "string",
            "enum": ["positive", "negative", "neutral", "mixed"]
        },
        "sentiment_score": {
            "type": "number",
            "minimum": -1.0,
            "maximum": 1.0
        },
        "sentiment_reasoning": {"type": "string"}
    },
    "required": ["title", "summary", "sectors", "sentiment", "sentiment_score"]
}

