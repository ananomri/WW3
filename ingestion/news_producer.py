"""
WarWatch — NewsAPI Producer
Fetches articles from international news sources into Kafka.
"""
import os
import json
import time
from datetime import datetime, timedelta
from newsapi import NewsApiClient
from kafka import KafkaProducer
from loguru import logger

QUERIES = [
    "Iran Israel war",
    "WW3 world war",
    "Iran nuclear missile",
    "Israel strike retaliation",
    "Middle East conflict escalation"
]

SOURCES = "bbc-news,cnn,al-jazeera-english,reuters,the-guardian-uk,france24"

FETCH_INTERVAL_MINUTES = 15


def create_producer():
    return KafkaProducer(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )


def fetch_and_send(newsapi: NewsApiClient, producer: KafkaProducer, sent_ids: set):
    from_date = (datetime.utcnow() - timedelta(hours=6)).strftime("%Y-%m-%dT%H:%M:%S")

    for query in QUERIES:
        try:
            response = newsapi.get_everything(
                q=query,
                sources=SOURCES,
                from_param=from_date,
                language="en",
                sort_by="publishedAt",
                page_size=20
            )

            for article in response.get("articles", []):
                article_id = article.get("url", "")
                if article_id in sent_ids:
                    continue

                payload = {
                    "id": article_id,
                    "source": "news",
                    "source_name": article.get("source", {}).get("name", ""),
                    "title": article.get("title", ""),
                    "text": article.get("description", "") or article.get("content", ""),
                    "url": article.get("url", ""),
                    "author": article.get("author", ""),
                    "published_at": article.get("publishedAt", ""),
                    "collected_at": datetime.utcnow().isoformat(),
                    "query": query
                }

                producer.send("news-stream", value=payload)
                sent_ids.add(article_id)
                logger.info(f"[NEWS] Sent: {article.get('title', '')[:60]}...")

        except Exception as e:
            logger.error(f"NewsAPI error for query '{query}': {e}")

    producer.flush()


if __name__ == "__main__":
    logger.info("Starting NewsAPI Producer...")
    newsapi = NewsApiClient(api_key=os.getenv("NEWS_API_KEY"))
    producer = create_producer()
    sent_ids = set()

    while True:
        fetch_and_send(newsapi, producer, sent_ids)
        logger.info(f"Sleeping {FETCH_INTERVAL_MINUTES} minutes...")
        time.sleep(FETCH_INTERVAL_MINUTES * 60)
