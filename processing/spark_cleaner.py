"""
WarWatch — PySpark Cleaner
Reads raw JSON from Data Lake, cleans and normalizes data, writes Parquet.
"""
import os
from datetime import datetime, timedelta
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType
from langdetect import detect
from loguru import logger

DATALAKE_PATH = os.getenv("DATALAKE_PATH", "/datalake")


def create_spark():
    return SparkSession.builder \
        .appName("WarWatch-Cleaner") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .getOrCreate()


def detect_language(text):
    try:
        return detect(text or "")
    except Exception:
        return "unknown"


def clean_reddit(spark: SparkSession, date_str: str):
    input_path = f"{DATALAKE_PATH}/raw/reddit/{date_str}/*.json"
    output_path = f"{DATALAKE_PATH}/processed/reddit/{date_str}"

    try:
        df = spark.read.json(input_path)
    except Exception as e:
        logger.warning(f"No Reddit data for {date_str}: {e}")
        return

    detect_lang_udf = F.udf(detect_language, StringType())

    df_clean = df \
        .filter(F.col("title").isNotNull()) \
        .filter(F.length(F.col("title")) > 10) \
        .dropDuplicates(["id"]) \
        .withColumn("title_clean",
            F.lower(F.regexp_replace(F.col("title"), r"[^a-zA-Z\s]", " "))) \
        .withColumn("text_clean",
            F.lower(F.regexp_replace(F.col("text"), r"[^a-zA-Z\s]", " "))) \
        .withColumn("full_text",
            F.concat_ws(" ", F.col("title_clean"), F.col("text_clean"))) \
        .withColumn("language", detect_lang_udf(F.col("full_text"))) \
        .filter(F.col("language") == "en") \
        .withColumn("date", F.lit(date_str)) \
        .select(
            "id", "source", "title", "title_clean", "full_text",
            "subreddit", "score", "num_comments", "created_utc",
            "collected_at", "date", "language"
        )

    df_clean.write.mode("overwrite").parquet(output_path)
    logger.info(f"[CLEAN] Reddit: {df_clean.count()} records → {output_path}")


def clean_news(spark: SparkSession, date_str: str):
    input_path = f"{DATALAKE_PATH}/raw/news/{date_str}/*.json"
    output_path = f"{DATALAKE_PATH}/processed/news/{date_str}"

    try:
        df = spark.read.json(input_path)
    except Exception as e:
        logger.warning(f"No News data for {date_str}: {e}")
        return

    detect_lang_udf = F.udf(detect_language, StringType())

    df_clean = df \
        .filter(F.col("title").isNotNull()) \
        .dropDuplicates(["id"]) \
        .withColumn("title_clean",
            F.lower(F.regexp_replace(F.col("title"), r"[^a-zA-Z\s]", " "))) \
        .withColumn("text_clean",
            F.lower(F.regexp_replace(F.col("text"), r"[^a-zA-Z\s]", " "))) \
        .withColumn("full_text",
            F.concat_ws(" ", F.col("title_clean"), F.col("text_clean"))) \
        .withColumn("language", detect_lang_udf(F.col("full_text"))) \
        .filter(F.col("language") == "en") \
        .withColumn("date", F.lit(date_str)) \
        .select(
            "id", "source", "source_name", "title", "title_clean",
            "full_text", "url", "published_at", "collected_at", "date", "language"
        )

    df_clean.write.mode("overwrite").parquet(output_path)
    logger.info(f"[CLEAN] News: {df_clean.count()} records → {output_path}")


if __name__ == "__main__":
    date_str = (datetime.utcnow() - timedelta(days=0)).strftime("%Y-%m-%d")
    spark = create_spark()
    logger.info(f"Running cleaner for date: {date_str}")
    clean_reddit(spark, date_str)
    clean_news(spark, date_str)
    spark.stop()
    logger.info("Cleaning complete.")
