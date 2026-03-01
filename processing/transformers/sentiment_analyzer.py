"""
╔══════════════════════════════════════════════════════════╗
║   WarWatch — Sentiment Analyzer                          ║
║   HuggingFace FinBERT-style sentiment on Spark           ║
╚══════════════════════════════════════════════════════════╝
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import FloatType, StringType


class SentimentAnalyzer:
    """
    Sentiment analysis using broadcast + UDF pattern.
    Uses a lightweight model for Spark compatibility.
    """

    def __init__(self, spark: SparkSession):
        self.spark = spark
        self._register_udfs()

    def _register_udfs(self):
        """
        Register sentiment UDF using TextBlob (fast, no GPU needed).
        Can be swapped for HuggingFace for production.
        """

        def analyze_sentiment_score(text: str) -> float:
            """
            Returns sentiment score between -1 (very negative) and +1 (positive).
            For geopolitical content, negative = more tension.
            """
            if not text:
                return 0.0
            try:
                from textblob import TextBlob
                blob = TextBlob(text)
                return float(blob.sentiment.polarity)
            except Exception:
                return 0.0

        def sentiment_label(score: float) -> str:
            if score is None:
                return "neutral"
            if score > 0.1:
                return "positive"
            elif score < -0.1:
                return "negative"
            return "neutral"

        def analyze_subjectivity(text: str) -> float:
            """Subjectivity score 0 (objective) to 1 (subjective)."""
            if not text:
                return 0.0
            try:
                from textblob import TextBlob
                return float(TextBlob(text).sentiment.subjectivity)
            except Exception:
                return 0.0

        self.sentiment_score_udf = F.udf(analyze_sentiment_score, FloatType())
        self.sentiment_label_udf = F.udf(sentiment_label, StringType())
        self.subjectivity_udf = F.udf(analyze_subjectivity, FloatType())

    def analyze(self, df: DataFrame) -> DataFrame:
        """Add sentiment columns to the DataFrame."""
        return (
            df
            .withColumn(
                "sentiment_score",
                self.sentiment_score_udf(F.col("text_clean"))
            )
            .withColumn(
                "sentiment_label",
                self.sentiment_label_udf(F.col("sentiment_score"))
            )
            .withColumn(
                "subjectivity",
                self.subjectivity_udf(F.col("text_clean"))
            )
        )
