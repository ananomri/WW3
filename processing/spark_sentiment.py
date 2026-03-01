"""
WarWatch — PySpark Sentiment Analysis
Applies sentiment scoring using VADER + ML pipeline on cleaned data.
"""
import os
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import FloatType, StringType
from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer
from loguru import logger

DATALAKE_PATH = os.getenv("DATALAKE_PATH", "/datalake")

# Broadcast the analyzer
analyzer = SentimentIntensityAnalyzer()


def get_sentiment_score(text: str) -> float:
    if not text:
        return 0.0
    scores = analyzer.polarity_scores(text)
    return float(scores["compound"])  # -1.0 to +1.0


def get_sentiment_label(score: float) -> str:
    if score >= 0.05:
        return "positive"
    elif score <= -0.05:
        return "negative"
    return "neutral"


def run_sentiment(spark: SparkSession, date_str: str):
    sentiment_udf = F.udf(get_sentiment_score, FloatType())
    label_udf = F.udf(get_sentiment_label, StringType())

    sources = ["reddit", "news"]
    dfs = []

    for source in sources:
        path = f"{DATALAKE_PATH}/processed/{source}/{date_str}"
        try:
            df = spark.read.parquet(path)
            df = df.withColumn("source_type", F.lit(source))
            dfs.append(df)
        except Exception as e:
            logger.warning(f"No {source} data for {date_str}: {e}")

    if not dfs:
        logger.error("No data to process.")
        return

    # Union all sources
    from functools import reduce
    from pyspark.sql import DataFrame
    df_all = reduce(DataFrame.unionByName, dfs, dfs[0])

    # Apply sentiment
    df_sentiment = df_all \
        .withColumn("sentiment_score", sentiment_udf(F.col("full_text"))) \
        .withColumn("sentiment_label", label_udf(F.col("sentiment_score")))

    output_path = f"{DATALAKE_PATH}/processed/sentiment/{date_str}"
    df_sentiment.write.mode("overwrite").parquet(output_path)
    logger.info(f"[SENTIMENT] {df_sentiment.count()} records → {output_path}")

    # Show distribution
    df_sentiment.groupBy("sentiment_label").count().show()


if __name__ == "__main__":
    date_str = datetime.utcnow().strftime("%Y-%m-%d")
    spark = SparkSession.builder.appName("WarWatch-Sentiment").getOrCreate()
    logger.info(f"Running sentiment analysis for: {date_str}")
    run_sentiment(spark, date_str)
    spark.stop()
