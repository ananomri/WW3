"""
╔══════════════════════════════════════════════════════════╗
║   WarWatch — Main Airflow DAG                            ║
║   Orchestrates: Ingestion → Processing → Aggregation     ║
╚══════════════════════════════════════════════════════════╝
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.dates import days_ago


# ── Default args ───────────────────────────────────────────
DEFAULT_ARGS = {
    "owner": "warwatch",
    "depends_on_past": False,
    "start_date": days_ago(1),
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


# ── Task functions ──────────────────────────────────────────

def collect_news(**context):
    """Fetch latest news articles and push to Kafka."""
    import sys
    sys.path.insert(0, "/opt/airflow")
    from ingestion.collectors.news_collector import NewsCollector
    collector = NewsCollector()
    count = collector.fetch_and_publish(hours_back=1)
    context["task_instance"].xcom_push(key="news_count", value=count)
    print(f"✅ Collected {count} news articles")


def collect_reddit(**context):
    """Fetch recent Reddit posts and push to Kafka."""
    import sys
    sys.path.insert(0, "/opt/airflow")
    from ingestion.collectors.reddit_collector import RedditCollector
    collector = RedditCollector()
    posts = collector.collect_recent_batch(limit=100)
    # Push each to Kafka
    for post in posts:
        collector.producer.send(post)
    collector.producer.flush()
    context["task_instance"].xcom_push(key="reddit_count", value=len(posts))
    print(f"✅ Collected {len(posts)} Reddit posts")


def run_spark_batch(**context):
    """Run PySpark batch processing on collected data."""
    import sys
    sys.path.insert(0, "/opt/airflow")
    from processing.spark.streaming_processor import StreamingProcessor
    processor = StreamingProcessor()
    import os
    datalake_path = os.getenv("DATALAKE_BASE_PATH", "/data/datalake")
    today = datetime.now().strftime("%Y-%m-%d")
    input_path = f"{datalake_path}/raw/**/{today}/*.json"
    try:
        df = processor.run_batch(input_path)
        print(f"✅ Spark batch processed {df.count()} records")
    except Exception as e:
        print(f"⚠️ Spark batch error (may be normal if no new data): {e}")


def refresh_warehouse_views(**context):
    """Refresh materialized views in PostgreSQL."""
    import os
    import psycopg2
    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        database=os.getenv("POSTGRES_DB", "warwatch"),
        user=os.getenv("POSTGRES_USER", "warwatch"),
        password=os.getenv("POSTGRES_PASSWORD", "warwatch"),
    )
    with conn.cursor() as cur:
        cur.execute("SELECT refresh_dashboard_views();")
    conn.commit()
    conn.close()
    print("✅ Materialized views refreshed")


def compute_daily_summary(**context):
    """Compute and upsert daily tension summary."""
    import os
    import psycopg2
    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        database=os.getenv("POSTGRES_DB", "warwatch"),
        user=os.getenv("POSTGRES_USER", "warwatch"),
        password=os.getenv("POSTGRES_PASSWORD", "warwatch"),
    )
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO daily_tension_summary (
                date, avg_tension, max_tension, min_tension,
                post_volume, avg_sentiment,
                critical_posts, high_posts, top_country
            )
            SELECT
                CURRENT_DATE,
                AVG(tension_score),
                MAX(tension_score),
                MIN(tension_score),
                COUNT(*),
                AVG(sentiment_score),
                COUNT(CASE WHEN tension_level = 'CRITICAL' THEN 1 END),
                COUNT(CASE WHEN tension_level = 'HIGH' THEN 1 END),
                MODE() WITHIN GROUP (ORDER BY country_mentioned)
            FROM geopolitical_posts
            WHERE DATE(collected_at) = CURRENT_DATE
            ON CONFLICT (date) DO UPDATE SET
                avg_tension = EXCLUDED.avg_tension,
                max_tension = EXCLUDED.max_tension,
                post_volume = EXCLUDED.post_volume,
                updated_at  = NOW();
        """)
    conn.commit()
    conn.close()
    print("✅ Daily summary computed")


def check_tension_alerts(**context):
    """Check for critical tension scores and trigger alerts."""
    import os
    import psycopg2
    threshold = float(os.getenv("ALERT_THRESHOLD", "0.75"))
    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        database=os.getenv("POSTGRES_DB", "warwatch"),
        user=os.getenv("POSTGRES_USER", "warwatch"),
        password=os.getenv("POSTGRES_PASSWORD", "warwatch"),
    )
    with conn.cursor() as cur:
        cur.execute("""
            SELECT id, title, tension_score, tension_level
            FROM geopolitical_posts
            WHERE tension_score >= %s
              AND processed_at > NOW() - INTERVAL '30 minutes'
              AND id NOT IN (SELECT post_id FROM tension_alerts WHERE post_id IS NOT NULL)
            ORDER BY tension_score DESC LIMIT 10
        """, (threshold,))
        alerts = cur.fetchall()

        for post_id, title, score, level in alerts:
            cur.execute("""
                INSERT INTO tension_alerts (post_id, title, tension_score, tension_level, alert_type)
                VALUES (%s, %s, %s, %s, %s)
            """, (post_id, title, score, level, "high_tension"))
            print(f"🚨 ALERT logged: [{level}] {score:.2f} — {title[:60]}")

    conn.commit()
    conn.close()


# ── Define the DAG ──────────────────────────────────────────
with DAG(
    dag_id="warwatch_main_dag",
    default_args=DEFAULT_ARGS,
    description="WarWatch: Geopolitical tension pipeline",
    schedule_interval="*/15 * * * *",  # Every 15 minutes
    catchup=False,
    tags=["warwatch", "geopolitics", "streaming"],
) as dag:

    # ── Start ─────────────────────────────────────
    start = EmptyOperator(task_id="start")

    # ── Ingestion (parallel) ──────────────────────
    ingest_news = PythonOperator(
        task_id="collect_news",
        python_callable=collect_news,
    )

    ingest_reddit = PythonOperator(
        task_id="collect_reddit",
        python_callable=collect_reddit,
    )

    # ── Spark batch processing ─────────────────────
    spark_process = PythonOperator(
        task_id="run_spark_batch",
        python_callable=run_spark_batch,
    )

    # ── Warehouse refresh ──────────────────────────
    refresh_views = PythonOperator(
        task_id="refresh_warehouse_views",
        python_callable=refresh_warehouse_views,
    )

    # ── Daily summary (runs only once a day) ───────
    daily_summary = PythonOperator(
        task_id="compute_daily_summary",
        python_callable=compute_daily_summary,
    )

    # ── Alert check ────────────────────────────────
    alert_check = PythonOperator(
        task_id="check_tension_alerts",
        python_callable=check_tension_alerts,
    )

    # ── End ────────────────────────────────────────
    end = EmptyOperator(task_id="end")

    # ── DAG dependencies ───────────────────────────
    start >> [ingest_news, ingest_reddit]
    [ingest_news, ingest_reddit] >> spark_process
    spark_process >> [refresh_views, daily_summary, alert_check]
    [refresh_views, daily_summary, alert_check] >> end
