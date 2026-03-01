-- ═══════════════════════════════════════════════════════════════
--   WarWatch — Data Warehouse Schema
--   PostgreSQL 16
-- ═══════════════════════════════════════════════════════════════

-- ── Extensions ───────────────────────────────────────────────
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS "pg_trgm"; -- For text search

-- ═══════════════════════════════════════════════════════════════
--   FACT TABLE: geopolitical_posts
--   Stores all processed posts/articles with ML scores
-- ═══════════════════════════════════════════════════════════════
CREATE TABLE IF NOT EXISTS geopolitical_posts (
    id                  VARCHAR(255)    PRIMARY KEY,
    source              VARCHAR(50)     NOT NULL,       -- 'reddit', 'newsapi', 'gdelt'
    subreddit           VARCHAR(100),
    outlet              VARCHAR(100),                   -- news outlet name
    title               TEXT            NOT NULL,
    text_clean          TEXT,
    url                 TEXT,

    -- Engagement metrics
    score               INTEGER         DEFAULT 0,
    upvote_ratio        FLOAT,
    num_comments        INTEGER         DEFAULT 0,

    -- ML scores
    sentiment_score     FLOAT,                          -- -1 to +1
    sentiment_label     VARCHAR(20),                    -- positive/negative/neutral
    subjectivity        FLOAT,
    tension_score       FLOAT,                          -- 0 to 1 (WW3 risk)
    tension_level       VARCHAR(20),                    -- LOW/ELEVATED/HIGH/CRITICAL
    keyword_score       FLOAT,
    virality_score      FLOAT,

    -- Extracted entities
    country_mentioned   VARCHAR(50),
    keywords_found      TEXT[],

    -- Timestamps
    collected_at        TIMESTAMP,
    kafka_timestamp     TIMESTAMP,
    processed_at        TIMESTAMP       DEFAULT NOW(),

    -- Indexes
    CONSTRAINT valid_tension CHECK (tension_score BETWEEN 0 AND 1),
    CONSTRAINT valid_sentiment CHECK (sentiment_score BETWEEN -1 AND 1)
);

-- Indexes for dashboard queries
CREATE INDEX IF NOT EXISTS idx_posts_collected_at ON geopolitical_posts(collected_at DESC);
CREATE INDEX IF NOT EXISTS idx_posts_tension ON geopolitical_posts(tension_score DESC);
CREATE INDEX IF NOT EXISTS idx_posts_source ON geopolitical_posts(source);
CREATE INDEX IF NOT EXISTS idx_posts_country ON geopolitical_posts(country_mentioned);
CREATE INDEX IF NOT EXISTS idx_posts_level ON geopolitical_posts(tension_level);
CREATE INDEX IF NOT EXISTS idx_posts_title_search ON geopolitical_posts USING gin(to_tsvector('english', title));

-- ═══════════════════════════════════════════════════════════════
--   DIMENSION TABLE: daily_tension_summary
--   Pre-aggregated daily stats for the dashboard
-- ═══════════════════════════════════════════════════════════════
CREATE TABLE IF NOT EXISTS daily_tension_summary (
    date                DATE            PRIMARY KEY,
    avg_tension         FLOAT,
    max_tension         FLOAT,
    min_tension         FLOAT,
    post_volume         INTEGER,
    news_volume         INTEGER,
    reddit_volume       INTEGER,
    avg_sentiment       FLOAT,
    critical_posts      INTEGER         DEFAULT 0,
    high_posts          INTEGER         DEFAULT 0,
    top_keywords        TEXT[],
    top_country         VARCHAR(50),
    updated_at          TIMESTAMP       DEFAULT NOW()
);

-- ═══════════════════════════════════════════════════════════════
--   DIMENSION TABLE: hourly_tension_metrics
--   Hourly granularity for real-time dashboard
-- ═══════════════════════════════════════════════════════════════
CREATE TABLE IF NOT EXISTS hourly_tension_metrics (
    id                  SERIAL          PRIMARY KEY,
    hour                TIMESTAMP       NOT NULL,
    source              VARCHAR(50),
    avg_tension         FLOAT,
    max_tension         FLOAT,
    post_count          INTEGER,
    avg_sentiment       FLOAT,
    critical_count      INTEGER         DEFAULT 0,
    created_at          TIMESTAMP       DEFAULT NOW(),

    UNIQUE(hour, source)
);

CREATE INDEX IF NOT EXISTS idx_hourly_hour ON hourly_tension_metrics(hour DESC);

-- ═══════════════════════════════════════════════════════════════
--   TABLE: tension_alerts
--   Stores triggered alerts for high tension events
-- ═══════════════════════════════════════════════════════════════
CREATE TABLE IF NOT EXISTS tension_alerts (
    id                  SERIAL          PRIMARY KEY,
    post_id             VARCHAR(255),
    title               TEXT,
    tension_score       FLOAT,
    tension_level       VARCHAR(20),
    source              VARCHAR(50),
    alert_type          VARCHAR(50),    -- 'high_tension', 'critical', 'spike'
    notified            BOOLEAN         DEFAULT FALSE,
    triggered_at        TIMESTAMP       DEFAULT NOW()
);

-- ═══════════════════════════════════════════════════════════════
--   MATERIALIZED VIEW: live_tension_dashboard
--   Used by the Streamlit dashboard for fast reads
-- ═══════════════════════════════════════════════════════════════
CREATE MATERIALIZED VIEW IF NOT EXISTS live_tension_dashboard AS
SELECT
    DATE_TRUNC('hour', collected_at)        AS hour,
    source,
    COUNT(*)                                AS post_count,
    AVG(tension_score)                      AS avg_tension,
    MAX(tension_score)                      AS max_tension,
    AVG(sentiment_score)                    AS avg_sentiment,
    COUNT(CASE WHEN tension_level = 'CRITICAL' THEN 1 END) AS critical_count,
    COUNT(CASE WHEN tension_level = 'HIGH' THEN 1 END)     AS high_count,
    ARRAY_AGG(DISTINCT country_mentioned)   AS countries
FROM geopolitical_posts
WHERE collected_at > NOW() - INTERVAL '48 hours'
GROUP BY DATE_TRUNC('hour', collected_at), source
ORDER BY hour DESC;

CREATE UNIQUE INDEX IF NOT EXISTS idx_mv_dashboard ON live_tension_dashboard(hour, source);

-- ═══════════════════════════════════════════════════════════════
--   FUNCTION: refresh_materialized_views
--   Called by Airflow every 15 minutes
-- ═══════════════════════════════════════════════════════════════
CREATE OR REPLACE FUNCTION refresh_dashboard_views()
RETURNS void AS $$
BEGIN
    REFRESH MATERIALIZED VIEW CONCURRENTLY live_tension_dashboard;
END;
$$ LANGUAGE plpgsql;

-- ═══════════════════════════════════════════════════════════════
--   SEED DATA: Insert sample row for testing
-- ═══════════════════════════════════════════════════════════════
INSERT INTO geopolitical_posts (
    id, source, subreddit, title, text_clean, score,
    sentiment_score, sentiment_label, tension_score, tension_level,
    country_mentioned, keywords_found, collected_at
) VALUES (
    'seed_001', 'reddit', 'worldnews',
    'Iran launches missile strike amid escalating tensions with Israel',
    'iran launches missile strike amid escalating tensions with israel',
    15420, -0.72, 'negative', 0.87, 'CRITICAL',
    'iran', ARRAY['missile', 'strike', 'escalation'],
    NOW() - INTERVAL '1 hour'
) ON CONFLICT DO NOTHING;

-- Done!
SELECT 'WarWatch schema initialized successfully' AS status;
