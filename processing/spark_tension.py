"""
WarWatch — WW3 Tension Score Engine
Computes a composite tension score combining sentiment, keywords, and virality.
"""
import os
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import FloatType, StringType, ArrayType
from loguru import logger

DATALAKE_PATH = os.getenv("DATALAKE_PATH", "/datalake")

# Keyword weights for tension scoring
TENSION_KEYWORDS = {
    # Critical threat level (0.25)
    "nuclear": 0.25, "nuke": 0.25, "ww3": 0.25, "world war": 0.25,
    "nuclear weapon": 0.25, "atomic": 0.20,
    # High threat level (0.15)
    "missile": 0.15, "ballistic": 0.15, "airstrike": 0.15,
    "bomb": 0.15, "explosion": 0.12, "attack": 0.12,
    # Medium threat level (0.08)
    "retaliation": 0.08, "escalation": 0.08, "conflict": 0.08,
    "invasion": 0.10, "troops": 0.07, "military": 0.07,
    # Actors (0.05)
    "irgc": 0.05, "hezbollah": 0.05, "hamas": 0.05,
}


def compute_tension(text: str, sentiment: float, score: int) -> float:
    if not text:
        return 0.0

    text_lower = text.lower()
    keyword_score = 0.0

    for keyword, weight in TENSION_KEYWORDS.items():
        if keyword in text_lower:
            keyword_score = min(keyword_score + weight, 0.70)

    # Sentiment contribution (negative sentiment = higher tension)
    sentiment_contribution = max(0.0, -sentiment) * 0.20

    # Virality contribution (log scale)
    import math
    virality = min(math.log10(max(score, 1) + 1) / 5.0, 0.10)

    total = min(keyword_score + sentiment_contribution + virality, 1.0)
    return round(total, 4)


def classify_alert(score: float) -> str:
    if score >= 0.75:
        return "CRITICAL"
    elif score >= 0.50:
        return "HIGH"
    elif score >= 0.25:
        return "MEDIUM"
    return "LOW"


def extract_countries(text: str) -> str:
    countries = {
        "iran": "Iran", "iranian": "Iran", "tehran": "Iran",
        "israel": "Israel", "israeli": "Israel", "tel aviv": "Israel",
        "usa": "USA", "united states": "USA", "america": "USA",
        "russia": "Russia", "russian": "Russia", "moscow": "Russia",
        "china": "China", "chinese": "China", "beijing": "China",
        "ukraine": "Ukraine", "lebanon": "Lebanon", "syria": "Syria",
        "saudi arabia": "Saudi Arabia", "turkey": "Turkey",
    }
    if not text:
        return ""
    text_lower = text.lower()
    found = list({v for k, v in countries.items() if k in text_lower})
    return ", ".join(found[:5])


def run_tension_scoring(spark: SparkSession, date_str: str):
    tension_udf = F.udf(
        lambda text, sentiment, score: compute_tension(text, float(sentiment or 0), int(score or 0)),
        FloatType()
    )
    alert_udf = F.udf(classify_alert, StringType())
    countries_udf = F.udf(extract_countries, StringType())

    input_path = f"{DATALAKE_PATH}/processed/sentiment/{date_str}"
    output_path = f"{DATALAKE_PATH}/processed/tension/{date_str}"

    try:
        df = spark.read.parquet(input_path)
    except Exception as e:
        logger.error(f"No sentiment data for {date_str}: {e}")
        return

    score_col = F.col("score") if "score" in df.columns else F.lit(0)

    df_tension = df \
        .withColumn("tension_score",
            tension_udf(F.col("full_text"), F.col("sentiment_score"), score_col)) \
        .withColumn("alert_level", alert_udf(F.col("tension_score"))) \
        .withColumn("countries_mentioned", countries_udf(F.col("full_text"))) \
        .withColumn("processed_at", F.lit(datetime.utcnow().isoformat()))

    df_tension.write.mode("overwrite").parquet(output_path)

    count = df_tension.count()
    avg_tension = df_tension.agg(F.avg("tension_score")).collect()[0][0]
    critical_count = df_tension.filter(F.col("alert_level") == "CRITICAL").count()

    logger.info(f"[TENSION] {count} records processed")
    logger.info(f"[TENSION] Avg tension: {avg_tension:.3f}")
    logger.info(f"[TENSION] CRITICAL alerts: {critical_count}")

    df_tension.groupBy("alert_level").count().orderBy("alert_level").show()


if __name__ == "__main__":
    date_str = datetime.utcnow().strftime("%Y-%m-%d")
    spark = SparkSession.builder.appName("WarWatch-Tension").getOrCreate()
    run_tension_scoring(spark, date_str)
    spark.stop()
