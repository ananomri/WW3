"""
WarWatch — PySpark Aggregator
Computes daily/hourly aggregations and loads into PostgreSQL Data Warehouse.
"""
import os
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from loguru import logger

DATALAKE_PATH = os.getenv("DATALAKE_PATH", "/datalake")
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_DB = os.getenv("POSTGRES_DB", "warwatch")
POSTGRES_USER = os.getenv("POSTGRES_USER", "warwatch")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "warwatch123")

JDBC_URL = f"jdbc:postgresql://{POSTGRES_HOST}:5432/{POSTGRES_DB}"
JDBC_PROPS = {
    "user": POSTGRES_USER,
    "password": POSTGRES_PASSWORD,
    "driver": "org.postgresql.Driver"
}


def load_to_warehouse(df, table: str):
    df.write \
        .mode("append") \
        .jdbc(url=JDBC_URL, table=table, properties=JDBC_PROPS)
    logger.info(f"[WAREHOUSE] Loaded {df.count()} rows into {table}")


def run_aggregations(spark: SparkSession, date_str: str):
    input_path = f"{DATALAKE_PATH}/processed/tension/{date_str}"

    try:
        df = spark.read.parquet(input_path)
    except Exception as e:
        logger.error(f"No tension data for {date_str}: {e}")
        return

    # ── 1. Load individual posts ─────────────────────────────
    df_posts = df.select(
        F.col("id"),
        F.col("source"),
        F.col("title"),
        F.col("sentiment_score"),
        F.col("sentiment_label"),
        F.col("tension_score"),
        F.col("alert_level"),
        F.col("countries_mentioned"),
        F.lit(date_str).alias("date"),
        F.col("collected_at")
    )
    load_to_warehouse(df_posts, "geopolitical_posts")

    # ── 2. Daily tension summary ─────────────────────────────
    df_daily = df.groupBy(F.lit(date_str).alias("date")).agg(
        F.avg("tension_score").alias("avg_tension"),
        F.max("tension_score").alias("max_tension"),
        F.count("*").alias("total_posts"),
        F.avg("sentiment_score").alias("avg_sentiment"),
        F.sum(F.when(F.col("alert_level") == "CRITICAL", 1).otherwise(0)).alias("critical_count"),
        F.sum(F.when(F.col("alert_level") == "HIGH", 1).otherwise(0)).alias("high_count"),
    )
    load_to_warehouse(df_daily, "daily_tension_summary")

    # ── 3. Source breakdown ──────────────────────────────────
    df_source = df.groupBy(
        F.lit(date_str).alias("date"),
        F.col("source")
    ).agg(
        F.avg("tension_score").alias("avg_tension"),
        F.count("*").alias("post_count")
    )
    load_to_warehouse(df_source, "source_breakdown")

    logger.info(f"[AGGREGATOR] All aggregations done for {date_str}")

    # SQL Analytics on Spark
    df.createOrReplaceTempView("tension_data")
    logger.info("Top 5 most tense posts today:")
    spark.sql("""
        SELECT title, tension_score, alert_level, countries_mentioned
        FROM tension_data
        ORDER BY tension_score DESC
        LIMIT 5
    """).show(truncate=50)


if __name__ == "__main__":
    date_str = datetime.utcnow().strftime("%Y-%m-%d")
    spark = SparkSession.builder \
        .appName("WarWatch-Aggregator") \
        .config("spark.jars.packages", "org.postgresql:postgresql:42.6.0") \
        .getOrCreate()
    run_aggregations(spark, date_str)
    spark.stop()
