"""
╔══════════════════════════════════════════════════════════╗
║   WarWatch — Data Cleaner                                ║
║   Cleans and normalizes raw text data                    ║
╚══════════════════════════════════════════════════════════╝
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType


class DataCleaner:
    """Cleans raw geopolitical posts for downstream ML processing."""

    def __init__(self, spark: SparkSession):
        self.spark = spark
        self._register_udfs()

    def _register_udfs(self):
        """Register text cleaning UDF."""

        def clean_text(text: str) -> str:
            if not text:
                return ""
            import re
            # Remove URLs
            text = re.sub(r"http\S+|www\S+", "", text)
            # Remove Reddit formatting
            text = re.sub(r"\[.*?\]\(.*?\)", "", text)
            # Remove special characters but keep spaces and basic punctuation
            text = re.sub(r"[^\w\s\.\,\!\?]", " ", text)
            # Collapse whitespace
            text = re.sub(r"\s+", " ", text).strip()
            return text.lower()

        def extract_country(text: str) -> str:
            """Extract primary country mentioned."""
            if not text:
                return "unknown"
            text_lower = text.lower()
            country_map = {
                "iran": ["iran", "iranian", "tehran", "irgc", "khamenei", "persian"],
                "israel": ["israel", "israeli", "idf", "tel aviv", "netanyahu", "jerusalem"],
                "usa": ["usa", "united states", "american", "biden", "washington", "pentagon"],
                "russia": ["russia", "russian", "putin", "moscow", "kremlin"],
                "china": ["china", "chinese", "beijing", "xi jinping"],
                "ukraine": ["ukraine", "ukrainian", "kyiv", "zelensky"],
                "lebanon": ["lebanon", "hezbollah", "beirut"],
                "gaza": ["gaza", "hamas", "palestin"],
            }
            for country, keywords in country_map.items():
                if any(kw in text_lower for kw in keywords):
                    return country
            return "other"

        self.clean_text_udf = F.udf(clean_text, StringType())
        self.extract_country_udf = F.udf(extract_country, StringType())

    def clean(self, df: DataFrame) -> DataFrame:
        """Apply all cleaning transformations."""
        return (
            df
            # Remove nulls
            .filter(F.col("title").isNotNull())
            .filter(F.length(F.col("title")) > 10)

            # Deduplication
            .dropDuplicates(["title"])

            # Clean text
            .withColumn(
                "text_clean",
                self.clean_text_udf(
                    F.concat_ws(" ", F.col("title"), F.col("text"))
                )
            )

            # Extract primary country
            .withColumn(
                "country_mentioned",
                self.extract_country_udf(F.col("text_clean"))
            )

            # Normalize score (handle nulls)
            .withColumn(
                "score",
                F.coalesce(F.col("score").cast("int"), F.lit(0))
            )

            # Add word count
            .withColumn(
                "word_count",
                F.size(F.split(F.col("text_clean"), " "))
            )

            # Fill null subreddit for news sources
            .withColumn(
                "subreddit",
                F.coalesce(F.col("subreddit"), F.lit("news"))
            )
        )
