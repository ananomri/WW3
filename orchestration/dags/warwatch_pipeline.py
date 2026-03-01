"""
WarWatch — Main Airflow DAG
Orchestrates the full daily pipeline:
  Extract → Clean → Sentiment → Tension → Load → Alert
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.utils.dates import days_ago

SPARK_MASTER = "spark://spark-master:7077"
DATALAKE_PATH = "/datalake"

default_args = {
    "owner": "warwatch",
    "depends_on_past": False,
    "start_date": days_ago(1),
    "email_on_failure": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="warwatch_daily_pipeline",
    default_args=default_args,
    description="Daily geopolitical data pipeline",
    schedule_interval="0 6 * * *",   # Every day at 06:00 UTC
    catchup=False,
    tags=["warwatch", "pipeline", "daily"],
) as dag:

    # ── STAGE 1: Check data availability ──────────────────
    check_data = BashOperator(
        task_id="check_data_availability",
        bash_command=(
            'DATE=$(date +%Y-%m-%d); '
            f'ls {DATALAKE_PATH}/raw/reddit/$DATE/ 2>/dev/null | wc -l; '
            f'ls {DATALAKE_PATH}/raw/news/$DATE/   2>/dev/null | wc -l; '
            'echo "Data check complete"'
        ),
    )

    # ── STAGE 2: Clean data ────────────────────────────────
    clean_data = BashOperator(
        task_id="clean_raw_data",
        bash_command=(
            f"spark-submit --master {SPARK_MASTER} "
            "--packages org.postgresql:postgresql:42.6.0 "
            "/app/processing/spark_cleaner.py"
        ),
    )

    # ── STAGE 3: Sentiment analysis ────────────────────────
    sentiment_analysis = BashOperator(
        task_id="sentiment_analysis",
        bash_command=(
            f"spark-submit --master {SPARK_MASTER} "
            "/app/processing/spark_sentiment.py"
        ),
    )

    # ── STAGE 4: Tension scoring ───────────────────────────
    tension_scoring = BashOperator(
        task_id="tension_scoring",
        bash_command=(
            f"spark-submit --master {SPARK_MASTER} "
            "/app/processing/spark_tension.py"
        ),
    )

    # ── STAGE 5: Load to warehouse ─────────────────────────
    load_warehouse = BashOperator(
        task_id="load_to_warehouse",
        bash_command=(
            f"spark-submit --master {SPARK_MASTER} "
            "--packages org.postgresql:postgresql:42.6.0 "
            "/app/processing/spark_aggregator.py"
        ),
    )

    # ── STAGE 6: Update analytics views ───────────────────
    refresh_views = PostgresOperator(
        task_id="refresh_analytics_views",
        postgres_conn_id="warwatch_postgres",
        sql="""
            REFRESH MATERIALIZED VIEW IF EXISTS v_7day_tension;
            ANALYZE geopolitical_posts;
            ANALYZE daily_tension_summary;
        """,
    )

    # ── STAGE 7: Alert check ───────────────────────────────
    def check_and_alert(**context):
        import psycopg2
        import os

        conn = psycopg2.connect(
            host=os.getenv("POSTGRES_HOST", "postgres"),
            database=os.getenv("POSTGRES_DB", "warwatch"),
            user=os.getenv("POSTGRES_USER", "warwatch"),
            password=os.getenv("POSTGRES_PASSWORD", "warwatch123")
        )
        cur = conn.cursor()
        cur.execute("""
            SELECT date, avg_tension, critical_count
            FROM daily_tension_summary
            WHERE date = CURRENT_DATE
        """)
        row = cur.fetchone()
        if row:
            date, avg_tension, critical_count = row
            if avg_tension >= 0.75:
                print(f"🚨 CRITICAL ALERT: Tension score {avg_tension:.2f} on {date}!")
                print(f"   {critical_count} critical posts detected")
            else:
                print(f"✅ Tension level: {avg_tension:.2f} — Status: NORMAL")
        conn.close()

    alert_check = PythonOperator(
        task_id="check_tension_alerts",
        python_callable=check_and_alert,
        provide_context=True,
    )

    # ── Pipeline DAG ───────────────────────────────────────
    check_data >> clean_data >> sentiment_analysis >> tension_scoring >> load_warehouse >> refresh_views >> alert_check
