"""
╔══════════════════════════════════════════════════════════╗
║   WarWatch — Tension Scorer                              ║
║   Computes WW3 risk score using keyword + sentiment      ║
╚══════════════════════════════════════════════════════════╝
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import FloatType, StringType, ArrayType


# ── Keyword risk weights ───────────────────────────────────
HIGH_RISK = {
    "nuclear": 0.20,
    "missile": 0.18,
    "ww3": 0.20,
    "world war": 0.20,
    "nuclear war": 0.25,
    "nuke": 0.20,
    "bomb": 0.15,
    "explosion": 0.12,
    "retaliation": 0.14,
    "all-out war": 0.20,
    "full scale": 0.16,
    "apocalypse": 0.15,
}

MEDIUM_RISK = {
    "strike": 0.10,
    "attack": 0.10,
    "invasion": 0.12,
    "war": 0.09,
    "conflict": 0.07,
    "crisis": 0.07,
    "escalation": 0.10,
    "troops": 0.08,
    "airstrike": 0.12,
    "assassination": 0.11,
    "sanctions": 0.05,
    "threat": 0.07,
    "blockade": 0.09,
}

LOW_RISK = {
    "tension": 0.04,
    "meeting": 0.02,
    "ceasefire": -0.05,   # Reduces tension
    "peace": -0.08,       # Reduces tension
    "negotiation": -0.04, # Reduces tension
    "talks": -0.03,       # Reduces tension
    "agreement": -0.06,   # Reduces tension
}

ALL_KEYWORDS = {**HIGH_RISK, **MEDIUM_RISK, **LOW_RISK}

# Source credibility multipliers
SOURCE_WEIGHTS = {
    "reuters": 1.3,
    "bbc-news": 1.2,
    "al-jazeera-english": 1.1,
    "cnn": 1.0,
    "reddit": 0.8,
    "worldnews": 0.85,
}


class TensionScorer:
    """Computes WW3 tension scores on PySpark DataFrames."""

    def __init__(self, spark: SparkSession):
        self.spark = spark
        self._register_udfs()

    def _register_udfs(self):
        """Register UDFs for keyword scoring."""

        def keyword_score(text: str) -> float:
            if not text:
                return 0.0
            text_lower = text.lower()
            score = 0.0
            for kw, weight in ALL_KEYWORDS.items():
                if kw in text_lower:
                    score += weight
            return max(0.0, min(score, 1.0))

        def keywords_found(text: str) -> list:
            if not text:
                return []
            text_lower = text.lower()
            return [kw for kw in ALL_KEYWORDS if kw in text_lower]

        def source_weight(source: str) -> float:
            if not source:
                return 1.0
            return SOURCE_WEIGHTS.get(source.lower(), 1.0)

        def tension_level(score: float) -> str:
            if score is None:
                return "unknown"
            if score < 0.3:
                return "LOW"
            elif score < 0.6:
                return "ELEVATED"
            elif score < 0.8:
                return "HIGH"
            else:
                return "CRITICAL"

        self.keyword_score_udf = F.udf(keyword_score, FloatType())
        self.keywords_found_udf = F.udf(keywords_found, ArrayType(StringType()))
        self.source_weight_udf = F.udf(source_weight, FloatType())
        self.tension_level_udf = F.udf(tension_level, StringType())

    def compute(self, df: DataFrame) -> DataFrame:
        """
        Compute tension scores on the DataFrame.

        Formula:
            tension = (0.35 * sentiment_neg + 0.30 * keyword_score
                     + 0.20 * virality + 0.15 * volume_spike) * source_weight
        """
        return (
            df
            # Keyword score from title + text
            .withColumn(
                "keyword_score",
                self.keyword_score_udf(
                    F.concat_ws(" ", F.col("title"), F.col("text_clean"))
                )
            )
            # Keywords found (for display)
            .withColumn(
                "keywords_found",
                self.keywords_found_udf(
                    F.concat_ws(" ", F.col("title"), F.col("text_clean"))
                )
            )
            # Virality score from upvotes/comments (normalized 0-1)
            .withColumn(
                "virality_score",
                F.least(F.lit(1.0),
                    (F.col("score").cast("float") / F.lit(50000.0))
                )
            )
            # Negative sentiment score (0=positive, 1=very negative)
            .withColumn(
                "sentiment_neg",
                F.when(
                    F.col("sentiment_score") < 0,
                    F.abs(F.col("sentiment_score"))
                ).otherwise(F.lit(0.0))
            )
            # Source credibility weight
            .withColumn(
                "source_weight",
                self.source_weight_udf(F.col("source"))
            )
            # Final tension score
            .withColumn(
                "tension_score",
                F.least(F.lit(1.0),
                    F.greatest(F.lit(0.0),
                        (
                            F.col("sentiment_neg") * 0.35 +
                            F.col("keyword_score") * 0.30 +
                            F.col("virality_score") * 0.20
                        ) * F.col("source_weight")
                    )
                )
            )
            # Tension level label
            .withColumn(
                "tension_level",
                self.tension_level_udf(F.col("tension_score"))
            )
            # Add date partition column
            .withColumn(
                "date_partition",
                F.date_format(F.current_timestamp(), "yyyy-MM-dd")
            )
        )

    def compute_hourly_aggregate(self, df: DataFrame) -> DataFrame:
        """Compute hourly tension aggregates for the dashboard."""
        return (
            df
            .withColumn("hour", F.date_trunc("hour", F.col("kafka_timestamp")))
            .groupBy("hour", "source")
            .agg(
                F.avg("tension_score").alias("avg_tension"),
                F.max("tension_score").alias("max_tension"),
                F.count("*").alias("post_count"),
                F.avg("sentiment_score").alias("avg_sentiment"),
                F.collect_list("keywords_found").alias("all_keywords"),
            )
            .orderBy("hour", ascending=False)
        )
