-- =============================================================================
-- Market Firehose System - Database Schema
-- =============================================================================
-- High-performance schema for real-time article processing and distribution
-- Optimized for 100+ articles/minute throughput
-- =============================================================================

-- Enable UUID extension
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- =============================================================================
-- SOURCES TABLE
-- Tracks different article feed sources (RSS, API, webhooks, scrapers)
-- =============================================================================
CREATE TABLE IF NOT EXISTS sources (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    name VARCHAR(255) NOT NULL,
    source_type VARCHAR(50) NOT NULL CHECK (source_type IN ('rss', 'api', 'webhook', 'scraper', 'manual')),
    url VARCHAR(2048),
    
    -- Source-specific configuration (polling interval, auth, etc.)
    config JSONB DEFAULT '{}',
    
    -- Metadata
    is_active BOOLEAN DEFAULT TRUE,
    priority INTEGER DEFAULT 0,
    last_polled_at TIMESTAMP WITH TIME ZONE,
    last_article_at TIMESTAMP WITH TIME ZONE,
    article_count INTEGER DEFAULT 0,
    error_count INTEGER DEFAULT 0,
    last_error TEXT,
    
    -- Timestamps
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    
    -- Constraints
    UNIQUE(name)
);

-- =============================================================================
-- SECTORS TABLE
-- Market sectors for article classification (hierarchical)
-- =============================================================================
CREATE TABLE IF NOT EXISTS sectors (
    id SERIAL PRIMARY KEY,
    name VARCHAR(100) NOT NULL,
    slug VARCHAR(100) NOT NULL,
    parent_sector_id INTEGER REFERENCES sectors(id) ON DELETE SET NULL,
    description TEXT,
    
    -- Keywords for LLM classification hints
    keywords TEXT[],
    
    -- Metadata
    is_active BOOLEAN DEFAULT TRUE,
    display_order INTEGER DEFAULT 0,
    
    -- Timestamps
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    
    -- Constraints
    UNIQUE(slug)
);

-- =============================================================================
-- ARTICLES TABLE
-- Core table for storing processed articles
-- =============================================================================
CREATE TABLE IF NOT EXISTS articles (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    source_id UUID REFERENCES sources(id) ON DELETE SET NULL,
    
    -- External reference (deduplication)
    external_id VARCHAR(512),
    external_url VARCHAR(2048),
    fingerprint VARCHAR(64), -- Content hash for deduplication
    
    -- ==========================================================================
    -- LLM-Extracted Fields (structured output from unstructured text)
    -- ==========================================================================
    publisher VARCHAR(255),
    author VARCHAR(255),
    published_date TIMESTAMP WITH TIME ZONE,
    title TEXT NOT NULL,
    body TEXT NOT NULL,
    summary TEXT,                       -- LLM-generated summary
    
    -- Extracted entities
    mentioned_tickers VARCHAR(20)[],    -- Stock tickers mentioned
    mentioned_companies TEXT[],          -- Company names mentioned
    mentioned_people TEXT[],             -- People mentioned
    sentiment VARCHAR(20),               -- positive, negative, neutral
    sentiment_score FLOAT,               -- -1.0 to 1.0
    
    -- ==========================================================================
    -- Raw Data (preserved for reprocessing)
    -- ==========================================================================
    raw_content TEXT,
    raw_html TEXT,
    raw_metadata JSONB DEFAULT '{}',
    
    -- ==========================================================================
    -- Processing Metadata
    -- ==========================================================================
    processing_status VARCHAR(50) DEFAULT 'pending' 
        CHECK (processing_status IN ('pending', 'queued', 'processing', 'completed', 'failed', 'skipped')),
    processing_error TEXT,
    processing_attempts INTEGER DEFAULT 0,
    processing_duration_ms INTEGER,
    processed_at TIMESTAMP WITH TIME ZONE,
    llm_model_used VARCHAR(100),
    llm_tokens_used INTEGER,
    
    -- ==========================================================================
    -- Timestamps
    -- ==========================================================================
    ingested_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    
    -- ==========================================================================
    -- Constraints
    -- ==========================================================================
    UNIQUE(source_id, external_id),
    UNIQUE(fingerprint)
);

-- =============================================================================
-- ARTICLE_SECTORS TABLE
-- Many-to-many relationship between articles and sectors
-- =============================================================================
CREATE TABLE IF NOT EXISTS article_sectors (
    article_id UUID REFERENCES articles(id) ON DELETE CASCADE,
    sector_id INTEGER REFERENCES sectors(id) ON DELETE CASCADE,
    
    -- LLM confidence score (0.0 to 1.0)
    confidence FLOAT DEFAULT 1.0,
    
    -- Is this the primary sector?
    is_primary BOOLEAN DEFAULT FALSE,
    
    -- Timestamps
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    
    PRIMARY KEY (article_id, sector_id)
);

-- =============================================================================
-- SUBSCRIBERS TABLE
-- Clients subscribing to receive processed articles
-- =============================================================================
CREATE TABLE IF NOT EXISTS subscribers (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    name VARCHAR(255) NOT NULL,
    
    -- Subscription type
    subscription_type VARCHAR(50) NOT NULL 
        CHECK (subscription_type IN ('websocket', 'webhook', 'queue', 'polling')),
    
    -- Configuration based on type
    -- webhook: { "url": "https://...", "headers": {...}, "retry_count": 3 }
    -- websocket: { "channels": ["all", "tech", "finance"] }
    -- queue: { "queue_name": "client_x_articles" }
    config JSONB DEFAULT '{}',
    
    -- Filters (what articles to receive)
    sector_filters INTEGER[],            -- Only these sectors (empty = all)
    source_filters UUID[],               -- Only from these sources
    sentiment_filter VARCHAR(20),        -- Only this sentiment
    min_confidence FLOAT DEFAULT 0.0,    -- Minimum sector confidence
    
    -- Metadata
    is_active BOOLEAN DEFAULT TRUE,
    last_delivery_at TIMESTAMP WITH TIME ZONE,
    delivery_count INTEGER DEFAULT 0,
    error_count INTEGER DEFAULT 0,
    last_error TEXT,
    
    -- Authentication
    api_key VARCHAR(255),
    api_key_hash VARCHAR(255),
    
    -- Timestamps
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    
    -- Constraints
    UNIQUE(name)
);

-- =============================================================================
-- PROCESSING_QUEUE TABLE
-- Tracks articles in the processing queue (for persistence/recovery)
-- =============================================================================
CREATE TABLE IF NOT EXISTS processing_queue (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    article_id UUID REFERENCES articles(id) ON DELETE CASCADE,
    
    -- Queue management
    priority INTEGER DEFAULT 0,          -- Higher = more urgent
    attempts INTEGER DEFAULT 0,
    max_attempts INTEGER DEFAULT 3,
    
    -- Scheduling
    scheduled_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    started_at TIMESTAMP WITH TIME ZONE,
    completed_at TIMESTAMP WITH TIME ZONE,
    
    -- Worker tracking
    locked_by VARCHAR(255),              -- Worker ID that picked this up
    locked_at TIMESTAMP WITH TIME ZONE,
    lock_expires_at TIMESTAMP WITH TIME ZONE,
    
    -- Error tracking
    last_error TEXT,
    
    -- Constraints
    UNIQUE(article_id)
);

-- =============================================================================
-- DELIVERY_LOG TABLE
-- Tracks article deliveries to subscribers
-- =============================================================================
CREATE TABLE IF NOT EXISTS delivery_log (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    subscriber_id UUID REFERENCES subscribers(id) ON DELETE CASCADE,
    article_id UUID REFERENCES articles(id) ON DELETE CASCADE,
    
    -- Delivery status
    status VARCHAR(50) DEFAULT 'pending'
        CHECK (status IN ('pending', 'delivered', 'failed', 'retrying')),
    
    -- Timing
    queued_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    delivered_at TIMESTAMP WITH TIME ZONE,
    
    -- Response tracking (for webhooks)
    response_code INTEGER,
    response_body TEXT,
    error_message TEXT,
    
    -- Retry tracking
    attempt_count INTEGER DEFAULT 0,
    next_retry_at TIMESTAMP WITH TIME ZONE
);

-- =============================================================================
-- INDEXES
-- Optimized for high-throughput read/write patterns
-- =============================================================================

-- Articles indexes
CREATE INDEX IF NOT EXISTS idx_articles_status ON articles(processing_status);
CREATE INDEX IF NOT EXISTS idx_articles_published ON articles(published_date DESC NULLS LAST);
CREATE INDEX IF NOT EXISTS idx_articles_ingested ON articles(ingested_at DESC);
CREATE INDEX IF NOT EXISTS idx_articles_source ON articles(source_id);
CREATE INDEX IF NOT EXISTS idx_articles_sentiment ON articles(sentiment);
CREATE INDEX IF NOT EXISTS idx_articles_fingerprint ON articles(fingerprint);

-- GIN indexes for array fields (fast array containment queries)
CREATE INDEX IF NOT EXISTS idx_articles_tickers ON articles USING GIN(mentioned_tickers);
CREATE INDEX IF NOT EXISTS idx_articles_companies ON articles USING GIN(mentioned_companies);

-- Full-text search on title and body
CREATE INDEX IF NOT EXISTS idx_articles_title_search ON articles USING GIN(to_tsvector('english', title));
CREATE INDEX IF NOT EXISTS idx_articles_body_search ON articles USING GIN(to_tsvector('english', body));

-- Processing queue indexes
CREATE INDEX IF NOT EXISTS idx_queue_scheduled ON processing_queue(scheduled_at) 
    WHERE completed_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_queue_locked ON processing_queue(locked_by, lock_expires_at) 
    WHERE completed_at IS NULL;

-- Article sectors indexes
CREATE INDEX IF NOT EXISTS idx_article_sectors_sector ON article_sectors(sector_id);
CREATE INDEX IF NOT EXISTS idx_article_sectors_primary ON article_sectors(article_id) 
    WHERE is_primary = TRUE;

-- Subscribers indexes
CREATE INDEX IF NOT EXISTS idx_subscribers_active ON subscribers(is_active) 
    WHERE is_active = TRUE;
CREATE INDEX IF NOT EXISTS idx_subscribers_type ON subscribers(subscription_type);

-- Delivery log indexes
CREATE INDEX IF NOT EXISTS idx_delivery_status ON delivery_log(status) 
    WHERE status != 'delivered';
CREATE INDEX IF NOT EXISTS idx_delivery_subscriber ON delivery_log(subscriber_id, queued_at DESC);

-- =============================================================================
-- FUNCTIONS
-- =============================================================================

-- Function to update updated_at timestamp
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ language 'plpgsql';

-- =============================================================================
-- TRIGGERS
-- =============================================================================

-- Auto-update updated_at on sources
DROP TRIGGER IF EXISTS update_sources_updated_at ON sources;
CREATE TRIGGER update_sources_updated_at
    BEFORE UPDATE ON sources
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();

-- Auto-update updated_at on articles
DROP TRIGGER IF EXISTS update_articles_updated_at ON articles;
CREATE TRIGGER update_articles_updated_at
    BEFORE UPDATE ON articles
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();

-- Auto-update updated_at on sectors
DROP TRIGGER IF EXISTS update_sectors_updated_at ON sectors;
CREATE TRIGGER update_sectors_updated_at
    BEFORE UPDATE ON sectors
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();

-- Auto-update updated_at on subscribers
DROP TRIGGER IF EXISTS update_subscribers_updated_at ON subscribers;
CREATE TRIGGER update_subscribers_updated_at
    BEFORE UPDATE ON subscribers
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();

-- =============================================================================
-- COMMENTS
-- =============================================================================

COMMENT ON TABLE sources IS 'Article feed sources (RSS, API, webhooks, etc.)';
COMMENT ON TABLE sectors IS 'Market sectors for article classification';
COMMENT ON TABLE articles IS 'Processed articles with LLM-extracted structured data';
COMMENT ON TABLE article_sectors IS 'Many-to-many mapping of articles to sectors';
COMMENT ON TABLE subscribers IS 'Clients subscribed to receive article updates';
COMMENT ON TABLE processing_queue IS 'Persistent queue for article processing recovery';
COMMENT ON TABLE delivery_log IS 'Audit log of article deliveries to subscribers';

