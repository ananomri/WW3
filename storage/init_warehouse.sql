-- WarWatch PostgreSQL Data Warehouse Schema
-- Run on first startup

-- ─────────────────────────────────────────────────────────
-- MAIN POSTS TABLE
-- ─────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS geopolitical_posts (
    id                  VARCHAR(255) PRIMARY KEY,
    source              VARCHAR(20) NOT NULL,       -- 'reddit' or 'news'
    title               TEXT,
    sentiment_score     FLOAT,                      -- -1.0 to +1.0
    sentiment_label     VARCHAR(10),                -- positive/negative/neutral
    tension_score       FLOAT,                      -- 0.0 to 1.0
    alert_level         VARCHAR(10),                -- LOW/MEDIUM/HIGH/CRITICAL
    countries_mentioned TEXT,
    date                DATE,
    collected_at        TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_posts_date ON geopolitical_posts(date);
CREATE INDEX IF NOT EXISTS idx_posts_alert ON geopolitical_posts(alert_level);
CREATE INDEX IF NOT EXISTS idx_posts_tension ON geopolitical_posts(tension_score DESC);

-- ─────────────────────────────────────────────────────────
-- DAILY TENSION SUMMARY
-- ─────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS daily_tension_summary (
    date            DATE PRIMARY KEY,
    avg_tension     FLOAT,
    max_tension     FLOAT,
    total_posts     INTEGER,
    avg_sentiment   FLOAT,
    critical_count  INTEGER DEFAULT 0,
    high_count      INTEGER DEFAULT 0
);

-- ─────────────────────────────────────────────────────────
-- SOURCE BREAKDOWN
-- ─────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS source_breakdown (
    date        DATE,
    source      VARCHAR(20),
    avg_tension FLOAT,
    post_count  INTEGER,
    PRIMARY KEY (date, source)
);

-- ─────────────────────────────────────────────────────────
-- ALERT LOG
-- ─────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS alert_log (
    id              SERIAL PRIMARY KEY,
    triggered_at    TIMESTAMP DEFAULT NOW(),
    alert_level     VARCHAR(10),
    tension_score   FLOAT,
    trigger_post_id VARCHAR(255),
    trigger_title   TEXT,
    notified        BOOLEAN DEFAULT FALSE
);

-- ─────────────────────────────────────────────────────────
-- ANALYTICS VIEWS
-- ─────────────────────────────────────────────────────────

-- 7-day rolling tension
CREATE OR REPLACE VIEW v_7day_tension AS
SELECT
    date,
    avg_tension,
    max_tension,
    total_posts,
    AVG(avg_tension) OVER (
        ORDER BY date
        ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
    ) AS rolling_7d_avg_tension
FROM daily_tension_summary
ORDER BY date DESC;

-- Current tension level (today)
CREATE OR REPLACE VIEW v_current_status AS
SELECT
    date,
    ROUND(avg_tension::NUMERIC, 3) AS tension_level,
    CASE
        WHEN avg_tension >= 0.75 THEN 'CRITICAL'
        WHEN avg_tension >= 0.50 THEN 'HIGH'
        WHEN avg_tension >= 0.25 THEN 'MEDIUM'
        ELSE 'LOW'
    END AS status,
    total_posts,
    critical_count
FROM daily_tension_summary
ORDER BY date DESC
LIMIT 1;

-- Sentiment breakdown
CREATE OR REPLACE VIEW v_sentiment_breakdown AS
SELECT
    date,
    SUM(CASE WHEN sentiment_label = 'negative' THEN 1 ELSE 0 END) AS negative_count,
    SUM(CASE WHEN sentiment_label = 'neutral'  THEN 1 ELSE 0 END) AS neutral_count,
    SUM(CASE WHEN sentiment_label = 'positive' THEN 1 ELSE 0 END) AS positive_count,
    COUNT(*) AS total
FROM geopolitical_posts
GROUP BY date
ORDER BY date DESC;

-- Seed some demo data
INSERT INTO daily_tension_summary (date, avg_tension, max_tension, total_posts, avg_sentiment, critical_count, high_count)
VALUES
    (CURRENT_DATE - 6, 0.42, 0.85, 1240, -0.31, 12, 89),
    (CURRENT_DATE - 5, 0.38, 0.79, 1105, -0.28, 8,  72),
    (CURRENT_DATE - 4, 0.51, 0.92, 1560, -0.44, 22, 134),
    (CURRENT_DATE - 3, 0.48, 0.88, 1380, -0.39, 17, 118),
    (CURRENT_DATE - 2, 0.55, 0.95, 1720, -0.48, 28, 156),
    (CURRENT_DATE - 1, 0.61, 0.97, 1930, -0.52, 35, 178),
    (CURRENT_DATE,     0.58, 0.94, 890,  -0.45, 21, 142)
ON CONFLICT (date) DO NOTHING;

SELECT 'WarWatch schema initialized successfully.' AS status;
