"""
╔══════════════════════════════════════════════════════════╗
║   WarWatch — FastAPI Backend                             ║
║   REST API for dashboard and external consumers          ║
╚══════════════════════════════════════════════════════════╝
"""

from fastapi import FastAPI, Query
from fastapi.middleware.cors import CORSMiddleware
import os
import psycopg2
import psycopg2.extras
from datetime import datetime, timedelta
from typing import Optional

app = FastAPI(
    title="WarWatch API",
    description="Real-time geopolitical tension analytics API",
    version="1.0.0",
    docs_url="/docs",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


def get_db():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        database=os.getenv("POSTGRES_DB", "warwatch"),
        user=os.getenv("POSTGRES_USER", "warwatch"),
        password=os.getenv("POSTGRES_PASSWORD", "warwatch"),
    )


@app.get("/")
def root():
    return {"status": "🌍 WarWatch API is live", "version": "1.0.0"}


@app.get("/api/tension/current")
def get_current_tension():
    """Get the current live tension score (last 1 hour average)."""
    conn = get_db()
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("""
            SELECT
                AVG(tension_score)          AS current_tension,
                MAX(tension_score)          AS peak_tension,
                COUNT(*)                    AS post_count,
                AVG(sentiment_score)        AS avg_sentiment,
                COUNT(CASE WHEN tension_level = 'CRITICAL' THEN 1 END) AS critical_count
            FROM geopolitical_posts
            WHERE collected_at > NOW() - INTERVAL '1 hour'
        """)
        result = dict(cur.fetchone())
    conn.close()

    # Determine overall level
    score = result.get("current_tension") or 0
    if score >= 0.8:
        level = "CRITICAL"
    elif score >= 0.6:
        level = "HIGH"
    elif score >= 0.3:
        level = "ELEVATED"
    else:
        level = "LOW"

    result["tension_level"] = level
    result["timestamp"] = datetime.utcnow().isoformat()
    return result


@app.get("/api/tension/history")
def get_tension_history(
    hours: int = Query(default=24, ge=1, le=168),
    source: Optional[str] = None
):
    """Get tension score history for the past N hours."""
    conn = get_db()
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        query = """
            SELECT hour, source, avg_tension, max_tension, post_count, avg_sentiment
            FROM live_tension_dashboard
            WHERE hour > NOW() - INTERVAL '%s hours'
            %s
            ORDER BY hour ASC
        """
        source_filter = f"AND source = '{source}'" if source else ""
        cur.execute(query % (hours, source_filter))
        rows = [dict(r) for r in cur.fetchall()]
    conn.close()
    return {"data": rows, "count": len(rows)}


@app.get("/api/posts/latest")
def get_latest_posts(
    limit: int = Query(default=20, le=100),
    tension_min: float = Query(default=0.0, ge=0, le=1),
    source: Optional[str] = None
):
    """Get the latest processed posts."""
    conn = get_db()
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        source_filter = f"AND source = '{source}'" if source else ""
        cur.execute(f"""
            SELECT id, source, subreddit, outlet, title, score,
                   sentiment_score, sentiment_label,
                   tension_score, tension_level,
                   country_mentioned, keywords_found,
                   collected_at
            FROM geopolitical_posts
            WHERE tension_score >= %s {source_filter}
            ORDER BY collected_at DESC
            LIMIT %s
        """, (tension_min, limit))
        rows = [dict(r) for r in cur.fetchall()]
    conn.close()
    return {"data": rows, "count": len(rows)}


@app.get("/api/summary/daily")
def get_daily_summary(days: int = Query(default=7, ge=1, le=30)):
    """Get daily tension summary for the past N days."""
    conn = get_db()
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("""
            SELECT date, avg_tension, max_tension, post_volume,
                   avg_sentiment, critical_posts, high_posts, top_country
            FROM daily_tension_summary
            WHERE date >= CURRENT_DATE - INTERVAL '%s days'
            ORDER BY date DESC
        """, (days,))
        rows = [dict(r) for r in cur.fetchall()]
    conn.close()
    return {"data": rows}


@app.get("/api/alerts")
def get_recent_alerts(limit: int = Query(default=10, le=50)):
    """Get recent tension alerts."""
    conn = get_db()
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("""
            SELECT id, title, tension_score, tension_level,
                   source, alert_type, triggered_at
            FROM tension_alerts
            ORDER BY triggered_at DESC
            LIMIT %s
        """, (limit,))
        rows = [dict(r) for r in cur.fetchall()]
    conn.close()
    return {"alerts": rows, "count": len(rows)}


@app.get("/api/stats/countries")
def get_country_stats():
    """Get post distribution by country."""
    conn = get_db()
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("""
            SELECT
                country_mentioned,
                COUNT(*) AS post_count,
                AVG(tension_score) AS avg_tension
            FROM geopolitical_posts
            WHERE collected_at > NOW() - INTERVAL '24 hours'
            GROUP BY country_mentioned
            ORDER BY post_count DESC
        """)
        rows = [dict(r) for r in cur.fetchall()]
    conn.close()
    return {"data": rows}


@app.get("/health")
def health():
    try:
        conn = get_db()
        conn.close()
        return {"status": "healthy", "db": "connected"}
    except Exception as e:
        return {"status": "unhealthy", "error": str(e)}
