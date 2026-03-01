"""
WarWatch — Flask Dashboard Backend
Serves real-time analytics from PostgreSQL.
"""
import os
from flask import Flask, jsonify, render_template
from flask_cors import CORS
import psycopg2
import psycopg2.extras
from loguru import logger

app = Flask(__name__)
CORS(app)

DB_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", "localhost"),
    "database": os.getenv("POSTGRES_DB", "warwatch"),
    "user": os.getenv("POSTGRES_USER", "warwatch"),
    "password": os.getenv("POSTGRES_PASSWORD", "warwatch123"),
    "port": 5432
}


def get_db():
    return psycopg2.connect(**DB_CONFIG)


@app.route("/")
def index():
    return render_template("index.html")


@app.route("/api/status")
def get_status():
    """Current tension level."""
    try:
        conn = get_db()
        cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cur.execute("""
            SELECT date, avg_tension, max_tension, total_posts, critical_count,
            CASE
                WHEN avg_tension >= 0.75 THEN 'CRITICAL'
                WHEN avg_tension >= 0.50 THEN 'HIGH'
                WHEN avg_tension >= 0.25 THEN 'MEDIUM'
                ELSE 'LOW'
            END AS status
            FROM daily_tension_summary
            ORDER BY date DESC LIMIT 1
        """)
        row = cur.fetchone()
        conn.close()
        return jsonify(dict(row) if row else {"status": "NO_DATA", "avg_tension": 0})
    except Exception as e:
        logger.error(f"DB error: {e}")
        return jsonify({"status": "ERROR", "avg_tension": 0})


@app.route("/api/timeline")
def get_timeline():
    """7-day tension timeline."""
    try:
        conn = get_db()
        cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cur.execute("""
            SELECT date::text, avg_tension, max_tension,
                   total_posts, critical_count, avg_sentiment
            FROM daily_tension_summary
            ORDER BY date DESC LIMIT 30
        """)
        rows = cur.fetchall()
        conn.close()
        return jsonify([dict(r) for r in reversed(rows)])
    except Exception as e:
        logger.error(f"DB error: {e}")
        return jsonify([])


@app.route("/api/recent-posts")
def get_recent_posts():
    """Most recent high-tension posts."""
    try:
        conn = get_db()
        cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cur.execute("""
            SELECT id, source, title, sentiment_score,
                   sentiment_label, tension_score, alert_level,
                   countries_mentioned, collected_at::text
            FROM geopolitical_posts
            ORDER BY tension_score DESC, collected_at DESC
            LIMIT 20
        """)
        rows = cur.fetchall()
        conn.close()
        return jsonify([dict(r) for r in rows])
    except Exception as e:
        logger.error(f"DB error: {e}")
        return jsonify([])


@app.route("/api/source-breakdown")
def get_source_breakdown():
    """Posts breakdown by source."""
    try:
        conn = get_db()
        cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cur.execute("""
            SELECT source, COUNT(*) as count,
                   AVG(tension_score) as avg_tension,
                   AVG(sentiment_score) as avg_sentiment
            FROM geopolitical_posts
            WHERE date >= CURRENT_DATE - 7
            GROUP BY source
        """)
        rows = cur.fetchall()
        conn.close()
        return jsonify([dict(r) for r in rows])
    except Exception as e:
        return jsonify([])


@app.route("/api/alerts")
def get_alerts():
    """Recent alert history."""
    try:
        conn = get_db()
        cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cur.execute("""
            SELECT id, triggered_at::text, alert_level,
                   tension_score, trigger_title
            FROM alert_log
            ORDER BY triggered_at DESC LIMIT 10
        """)
        rows = cur.fetchall()
        conn.close()
        return jsonify([dict(r) for r in rows])
    except Exception as e:
        return jsonify([])


if __name__ == "__main__":
    logger.info("Starting WarWatch Dashboard on port 5000")
    app.run(host="0.0.0.0", port=5000, debug=False)
