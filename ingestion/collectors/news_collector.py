"""
╔══════════════════════════════════════════════════════════╗
║   WarWatch — NewsAPI Collector                           ║
║   Fetches articles from CNN, BBC, Reuters, Al Jazeera   ║
╚══════════════════════════════════════════════════════════╝
"""

import os
from datetime import datetime, timedelta

from newsapi import NewsApiClient
from loguru import logger
from dotenv import load_dotenv

from ingestion.kafka.producer import WarWatchProducer

load_dotenv()

QUERIES = [
    "Iran Israel war",
    "Middle East conflict escalation",
    "Iran nuclear missile",
    "Israel IDF strike",
    "WW3 world war",
    "Iran Israel tension 2026",
]

SOURCES = "bbc-news,cnn,reuters,al-jazeera-english,the-guardian-uk,fox-news"


class NewsCollector:
    """Fetches news articles and publishes to Kafka."""

    def __init__(self):
        self.client = NewsApiClient(api_key=os.getenv("NEWS_API_KEY"))
        self.producer = WarWatchProducer()
        logger.info("✅ NewsCollector initialized")

    def _serialize_article(self, article: dict, query: str) -> dict:
        """Convert NewsAPI article to standard format."""
        return {
            "id": hash(article.get("url", "")),
            "source": "newsapi",
            "outlet": article.get("source", {}).get("name", "unknown"),
            "title": article.get("title", ""),
            "text": article.get("description", "") or article.get("content", ""),
            "url": article.get("url", ""),
            "author": article.get("author", ""),
            "score": 0,  # No score for news
            "query_used": query,
            "published_at": article.get("publishedAt", ""),
            "collected_at": datetime.utcnow().isoformat(),
        }

    def fetch_and_publish(self, hours_back: int = 6):
        """Fetch recent articles and send to Kafka."""
        from_time = (datetime.utcnow() - timedelta(hours=hours_back)).isoformat()
        total = 0

        for query in QUERIES:
            try:
                response = self.client.get_everything(
                    q=query,
                    from_param=from_time,
                    language="en",
                    sort_by="publishedAt",
                    page_size=20,
                )

                for article in response.get("articles", []):
                    if not article.get("title"):
                        continue
                    data = self._serialize_article(article, query)
                    self.producer.send(data)
                    total += 1

                logger.info(f"📰 Query '{query}': {len(response.get('articles', []))} articles")

            except Exception as e:
                logger.error(f"❌ Error fetching '{query}': {e}")

        logger.success(f"✅ Published {total} articles to Kafka")
        return total


def main():
    collector = NewsCollector()
    collector.fetch_and_publish()


if __name__ == "__main__":
    main()
