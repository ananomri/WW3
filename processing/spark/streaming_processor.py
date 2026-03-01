"""
╔══════════════════════════════════════════════════════════╗
║   WarWatch — PySpark Structured Streaming Processor      ║
║   Kafka → Spark → Data Lake → Data Warehouse             ║
╚══════════════════════════════════════════════════════════╝
"""

import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, FloatType, IntegerType, LongType
)

from processing.transformers.cleaner import DataCleaner
from processing.transformers.tension_scorer import TensionScorer
from processing.transformers.sentiment_analyzer import SentimentAnalyzer


# ── Schema for incoming Kafka messages ────────────────────
GEOPOLITICS_SCHEMA = StructType([
    StructField("id", StringType(), True),
    StructField("source", StringType(), True),
    StructField("subreddit", StringType(), True),
    StructField("outlet", StringType(), True),
    StructField("title", StringType(), True),
    StructField("text", StringType(), True),
    StructField("score", IntegerType(), True),
    StructField("upvote_ratio", FloatType(), True),
    StructField("num_comments", IntegerType(), True),
    StructField("author", StringType(), True),
    StructField("created_utc", LongType(), True),
    StructField("collected_at", StringType(), True),
    StructField("url", StringType(), True),
    StructField("published_at", StringType(), True),
])


class StreamingProcessor:
    """
    Consumes from Kafka, applies ML transformations,
    writes to Data Lake and Data Warehouse.
    """

    def __init__(self):
        self.spark = self._create_spark_session()
        self.cleaner = DataCleaner(self.spark)
        self.scorer = TensionScorer(self.spark)
        self.sentiment = SentimentAnalyzer(self.spark)
        self.datalake_path = os.getenv("DATALAKE_BASE_PATH", "/data/datalake")
        self.postgres_url = (
            f"jdbc:postgresql://{os.getenv('POSTGRES_HOST', 'postgres')}:"
            f"{os.getenv('POSTGRES_PORT', '5432')}/"
            f"{os.getenv('POSTGRES_DB', 'warwatch')}"
        )
        self.postgres_props = {
            "user": os.getenv("POSTGRES_USER", "warwatch"),
            "password": os.getenv("POSTGRES_PASSWORD", "warwatch"),
            "driver": "org.postgresql.Driver",
        }

    def _create_spark_session(self) -> SparkSession:
        """Create and configure SparkSession."""
        return (
            SparkSession.builder
            .appName("WarWatch-StreamProcessor")
            .master(os.getenv("SPARK_MASTER", "local[*]"))
            .config("spark.jars.packages",
                    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
                    "org.postgresql:postgresql:42.6.0")
            .config("spark.sql.streaming.checkpointLocation",
                    "/tmp/warwatch_checkpoint")
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.streaming.stopGracefullyOnShutdown", "true")
            .getOrCreate()
        )

    def read_from_kafka(self):
        """Create a Kafka streaming DataFrame."""
        kafka_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
        topic = os.getenv("KAFKA_TOPIC_GEO", "geopolitics-stream")

        return (
            self.spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", kafka_servers)
            .option("subscribe", topic)
            .option("startingOffsets", "latest")
            .option("maxOffsetsPerTrigger", 1000)
            .load()
        )

    def parse_messages(self, raw_df):
        """Parse JSON messages from Kafka."""
        return (
            raw_df
            .select(
                F.from_json(
                    F.col("value").cast("string"),
                    GEOPOLITICS_SCHEMA
                ).alias("data"),
                F.col("timestamp").alias("kafka_timestamp")
            )
            .select("data.*", "kafka_timestamp")
            .filter(F.col("title").isNotNull())
        )

    def process_batch(self, batch_df, batch_id: int):
        """
        Process each micro-batch:
        1. Clean data
        2. Analyze sentiment
        3. Compute tension score
        4. Write to Data Lake (Parquet)
        5. Write aggregations to Data Warehouse
        """
        if batch_df.count() == 0:
            return

        print(f"\n⚡ Processing batch {batch_id} — {batch_df.count()} records")

        # Step 1: Clean
        clean_df = self.cleaner.clean(batch_df)

        # Step 2: Sentiment
        enriched_df = self.sentiment.analyze(clean_df)

        # Step 3: Tension Score
        final_df = self.scorer.compute(enriched_df)

        # Step 4: Write raw to Data Lake (partitioned by date/source)
        (
            final_df
            .write
            .mode("append")
            .partitionBy("source", "date_partition")
            .parquet(f"{self.datalake_path}/processed/geopolitics/")
        )

        # Step 5: Write to PostgreSQL Data Warehouse
        (
            final_df
            .select(
                "id", "source", "subreddit", "outlet", "title",
                "text_clean", "score", "sentiment_score", "sentiment_label",
                "tension_score", "tension_level", "keywords_found",
                "collected_at", "kafka_timestamp"
            )
            .write
            .jdbc(
                url=self.postgres_url,
                table="geopolitical_posts",
                mode="append",
                properties=self.postgres_props,
            )
        )

        # Step 6: Write daily aggregation
        self._update_daily_summary(final_df)

        # Step 7: Trigger alerts for high-tension posts
        self._check_and_alert(final_df)

        avg_tension = final_df.agg(F.avg("tension_score")).collect()[0][0]
        print(f"   ✅ Batch {batch_id} done | Avg tension: {avg_tension:.3f}")

    def _update_daily_summary(self, df):
        """Aggregate and upsert daily tension summary."""
        summary = df.agg(
            F.date_trunc("day", F.current_timestamp()).alias("date"),
            F.avg("tension_score").alias("avg_tension"),
            F.count("*").alias("post_volume"),
            F.avg("sentiment_score").alias("avg_sentiment"),
            F.max("tension_score").alias("max_tension"),
            F.collect_set("keywords_found").alias("top_keywords"),
        )

        summary.write.jdbc(
            url=self.postgres_url,
            table="daily_tension_summary_staging",
            mode="append",
            properties=self.postgres_props,
        )

    def _check_and_alert(self, df):
        """Send alerts for posts with critical tension scores."""
        threshold = float(os.getenv("ALERT_THRESHOLD", "0.75"))
        high_tension = df.filter(F.col("tension_score") >= threshold)

        if high_tension.count() > 0:
            rows = high_tension.select("title", "tension_score", "source").collect()
            for row in rows:
                print(f"🚨 ALERT: tension={row.tension_score:.2f} | {row.title[:60]}")

    def run(self):
        """Start the streaming pipeline."""
        print("🚀 Starting WarWatch Streaming Pipeline...")

        raw_stream = self.read_from_kafka()
        parsed_stream = self.parse_messages(raw_stream)

        query = (
            parsed_stream
            .writeStream
            .foreachBatch(self.process_batch)
            .trigger(processingTime="30 seconds")
            .option("checkpointLocation", "/tmp/warwatch_checkpoint")
            .start()
        )

        print("✅ Streaming pipeline active. Waiting for data...")
        query.awaitTermination()

    def run_batch(self, input_path: str):
        """Run batch processing on existing Data Lake files."""
        print(f"🔄 Running batch processing on: {input_path}")

        df = self.spark.read.json(input_path, schema=GEOPOLITICS_SCHEMA)
        clean_df = self.cleaner.clean(df)
        enriched_df = self.sentiment.analyze(clean_df)
        final_df = self.scorer.compute(enriched_df)

        final_df.write.jdbc(
            url=self.postgres_url,
            table="geopolitical_posts",
            mode="append",
            properties=self.postgres_props,
        )

        print(f"✅ Batch done: {final_df.count()} records loaded to warehouse")
        return final_df


if __name__ == "__main__":
    processor = StreamingProcessor()
    processor.run()
