-- =============================================================================
-- Market Firehose System - Sector Seed Data
-- =============================================================================
-- Standard market sectors based on GICS (Global Industry Classification Standard)
-- with additional granular sub-sectors for financial news classification
-- =============================================================================

-- Clear existing data (for fresh seeding)
TRUNCATE TABLE article_sectors CASCADE;
TRUNCATE TABLE sectors CASCADE;

-- =============================================================================
-- TOP-LEVEL SECTORS
-- =============================================================================

INSERT INTO sectors (id, name, slug, parent_sector_id, description, keywords, display_order) VALUES

-- Technology
(1, 'Technology', 'technology', NULL, 
 'Information technology, software, hardware, and tech services',
 ARRAY['tech', 'software', 'hardware', 'SaaS', 'cloud', 'AI', 'artificial intelligence', 'machine learning', 'semiconductor', 'chip'],
 1),

-- Healthcare
(2, 'Healthcare', 'healthcare', NULL,
 'Healthcare providers, pharmaceuticals, biotechnology, and medical devices',
 ARRAY['health', 'medical', 'pharma', 'biotech', 'drug', 'FDA', 'clinical trial', 'hospital', 'vaccine'],
 2),

-- Financials
(3, 'Financials', 'financials', NULL,
 'Banks, insurance, asset management, and financial services',
 ARRAY['bank', 'finance', 'insurance', 'investment', 'loan', 'credit', 'mortgage', 'Fed', 'interest rate'],
 3),

-- Consumer Discretionary
(4, 'Consumer Discretionary', 'consumer-discretionary', NULL,
 'Retail, automobiles, leisure, and consumer services',
 ARRAY['retail', 'consumer', 'auto', 'car', 'restaurant', 'hotel', 'travel', 'luxury', 'e-commerce'],
 4),

-- Consumer Staples
(5, 'Consumer Staples', 'consumer-staples', NULL,
 'Food, beverages, household products, and personal care',
 ARRAY['food', 'beverage', 'grocery', 'household', 'tobacco', 'supermarket'],
 5),

-- Energy
(6, 'Energy', 'energy', NULL,
 'Oil, gas, renewable energy, and energy equipment',
 ARRAY['oil', 'gas', 'petroleum', 'renewable', 'solar', 'wind', 'energy', 'OPEC', 'drilling', 'refinery'],
 6),

-- Industrials
(7, 'Industrials', 'industrials', NULL,
 'Aerospace, defense, machinery, and industrial services',
 ARRAY['industrial', 'manufacturing', 'aerospace', 'defense', 'construction', 'machinery', 'logistics'],
 7),

-- Materials
(8, 'Materials', 'materials', NULL,
 'Chemicals, metals, mining, and construction materials',
 ARRAY['material', 'chemical', 'metal', 'mining', 'steel', 'aluminum', 'copper', 'gold', 'lithium'],
 8),

-- Real Estate
(9, 'Real Estate', 'real-estate', NULL,
 'REITs, real estate development, and property management',
 ARRAY['real estate', 'REIT', 'property', 'housing', 'commercial real estate', 'residential'],
 9),

-- Utilities
(10, 'Utilities', 'utilities', NULL,
 'Electric, gas, and water utilities',
 ARRAY['utility', 'electric', 'power', 'water', 'gas utility', 'grid'],
 10),

-- Communication Services
(11, 'Communication Services', 'communication-services', NULL,
 'Telecom, media, and entertainment',
 ARRAY['telecom', 'media', 'entertainment', 'streaming', 'advertising', 'social media', 'broadcast'],
 11),

-- Cryptocurrency
(12, 'Cryptocurrency', 'cryptocurrency', NULL,
 'Digital currencies, blockchain, and crypto assets',
 ARRAY['crypto', 'bitcoin', 'ethereum', 'blockchain', 'DeFi', 'NFT', 'token', 'altcoin', 'stablecoin'],
 12);

-- =============================================================================
-- TECHNOLOGY SUB-SECTORS
-- =============================================================================

INSERT INTO sectors (id, name, slug, parent_sector_id, description, keywords, display_order) VALUES
(101, 'Software & SaaS', 'software-saas', 1,
 'Enterprise and consumer software, cloud services',
 ARRAY['software', 'SaaS', 'cloud', 'enterprise', 'subscription', 'platform'],
 1),

(102, 'Semiconductors', 'semiconductors', 1,
 'Chip manufacturers and semiconductor equipment',
 ARRAY['semiconductor', 'chip', 'GPU', 'CPU', 'processor', 'foundry', 'fab', 'NVIDIA', 'AMD', 'Intel'],
 2),

(103, 'Artificial Intelligence', 'artificial-intelligence', 1,
 'AI, machine learning, and deep learning companies',
 ARRAY['AI', 'artificial intelligence', 'machine learning', 'deep learning', 'LLM', 'GPT', 'neural network'],
 3),

(104, 'Cybersecurity', 'cybersecurity', 1,
 'Security software and services',
 ARRAY['security', 'cyber', 'hack', 'breach', 'firewall', 'encryption', 'threat'],
 4),

(105, 'Hardware & Devices', 'hardware-devices', 1,
 'Consumer electronics, computers, and devices',
 ARRAY['hardware', 'device', 'computer', 'laptop', 'phone', 'smartphone', 'tablet', 'wearable'],
 5);

-- =============================================================================
-- HEALTHCARE SUB-SECTORS
-- =============================================================================

INSERT INTO sectors (id, name, slug, parent_sector_id, description, keywords, display_order) VALUES
(201, 'Biotechnology', 'biotechnology', 2,
 'Biotech companies and drug development',
 ARRAY['biotech', 'gene therapy', 'CRISPR', 'biologics', 'biosimilar'],
 1),

(202, 'Pharmaceuticals', 'pharmaceuticals', 2,
 'Traditional pharmaceutical companies',
 ARRAY['pharma', 'drug', 'medication', 'prescription', 'generic'],
 2),

(203, 'Medical Devices', 'medical-devices', 2,
 'Medical equipment and devices',
 ARRAY['medical device', 'diagnostic', 'imaging', 'surgical', 'implant'],
 3);

-- =============================================================================
-- FINANCIALS SUB-SECTORS
-- =============================================================================

INSERT INTO sectors (id, name, slug, parent_sector_id, description, keywords, display_order) VALUES
(301, 'Banking', 'banking', 3,
 'Commercial and investment banks',
 ARRAY['bank', 'deposit', 'lending', 'loan', 'JPMorgan', 'Goldman', 'Wells Fargo'],
 1),

(302, 'Insurance', 'insurance', 3,
 'Life, property, and casualty insurance',
 ARRAY['insurance', 'underwriting', 'premium', 'policy', 'claims'],
 2),

(303, 'Fintech', 'fintech', 3,
 'Financial technology and payments',
 ARRAY['fintech', 'payment', 'digital banking', 'neobank', 'PayPal', 'Square', 'Stripe'],
 3),

(304, 'Asset Management', 'asset-management', 3,
 'Investment management and hedge funds',
 ARRAY['asset management', 'hedge fund', 'mutual fund', 'ETF', 'portfolio', 'AUM'],
 4);

-- =============================================================================
-- ENERGY SUB-SECTORS
-- =============================================================================

INSERT INTO sectors (id, name, slug, parent_sector_id, description, keywords, display_order) VALUES
(601, 'Oil & Gas', 'oil-gas', 6,
 'Oil and natural gas exploration and production',
 ARRAY['oil', 'gas', 'petroleum', 'drilling', 'crude', 'WTI', 'Brent', 'OPEC'],
 1),

(602, 'Renewable Energy', 'renewable-energy', 6,
 'Solar, wind, and clean energy',
 ARRAY['renewable', 'solar', 'wind', 'clean energy', 'green', 'EV', 'electric vehicle', 'battery'],
 2);

-- =============================================================================
-- SPECIAL CATEGORIES
-- =============================================================================

INSERT INTO sectors (id, name, slug, parent_sector_id, description, keywords, display_order) VALUES
(901, 'Macroeconomics', 'macroeconomics', NULL,
 'Broad economic news, GDP, employment, inflation',
 ARRAY['economy', 'GDP', 'inflation', 'unemployment', 'Fed', 'interest rate', 'recession', 'growth'],
 20),

(902, 'Mergers & Acquisitions', 'mergers-acquisitions', NULL,
 'M&A activity, deals, and corporate restructuring',
 ARRAY['merger', 'acquisition', 'deal', 'buyout', 'takeover', 'IPO', 'SPAC'],
 21),

(903, 'Earnings & Reports', 'earnings-reports', NULL,
 'Quarterly earnings, annual reports, guidance',
 ARRAY['earnings', 'revenue', 'profit', 'EPS', 'guidance', 'beat', 'miss', 'quarterly'],
 22),

(904, 'Regulation & Policy', 'regulation-policy', NULL,
 'Government regulation, antitrust, and policy changes',
 ARRAY['regulation', 'SEC', 'FTC', 'antitrust', 'policy', 'legislation', 'Congress', 'Biden', 'Trump'],
 23),

(905, 'ESG', 'esg', NULL,
 'Environmental, Social, and Governance topics',
 ARRAY['ESG', 'sustainability', 'climate', 'carbon', 'diversity', 'governance', 'green'],
 24);

-- Reset sequence for future inserts
SELECT setval('sectors_id_seq', (SELECT MAX(id) FROM sectors));

-- Verify seed data
SELECT 
    s.id,
    s.name,
    s.slug,
    p.name as parent,
    array_length(s.keywords, 1) as keyword_count
FROM sectors s
LEFT JOIN sectors p ON s.parent_sector_id = p.id
ORDER BY s.display_order, s.id;

