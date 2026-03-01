"""
WarWatch — Reddit Producer
Streams posts from geopolitical subreddits into Kafka.
"""
import os
import json
import time
import praw
from kafka import KafkaProducer
from loguru import logger
from datetime import datetime

KEYWORDS = [
    "iran", "israel", "ww3", "world war", "nuclear",
    "missile", "strike", "retaliation", "hezbollah",
    "hamas", "idf", "irgc", "tehran", "tel aviv"
]

SUBREDDITS = [
    "worldnews", "geopolitics", "iran",
    "israel", "MiddleEast", "UkrainianConflict"
]


def create_kafka_producer():
    return KafkaProducer(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        retries=5,
        retry_backoff_ms=1000
    )


def create_reddit_client():
    return praw.Reddit(
        client_id=os.getenv("REDDIT_CLIENT_ID"),
        client_secret=os.getenv("REDDIT_CLIENT_SECRET"),
        user_agent=os.getenv("REDDIT_USER_AGENT", "WarWatch/1.0")
    )


def is_relevant(post) -> bool:
    text = (post.title + " " + (post.selftext or "")).lower()
    return any(kw in text for kw in KEYWORDS)


def stream_reddit(producer: KafkaProducer, reddit: praw.Reddit):
    subreddit = reddit.subreddit("+".join(SUBREDDITS))
    logger.info(f"Streaming from r/{'+'.join(SUBREDDITS)}")

    for post in subreddit.stream.submissions(skip_existing=True):
        try:
            if not is_relevant(post):
                continue

            payload = {
                "id": post.id,
                "source": "reddit",
                "title": post.title,
                "text": post.selftext[:2000] if post.selftext else "",
                "url": post.url,
                "subreddit": str(post.subreddit),
                "score": post.score,
                "num_comments": post.num_comments,
                "author": str(post.author) if post.author else "[deleted]",
                "created_utc": post.created_utc,
                "collected_at": datetime.utcnow().isoformat(),
            }

            producer.send("reddit-stream", value=payload)
            logger.info(f"[REDDIT] Sent: {post.title[:60]}...")

        except Exception as e:
            logger.error(f"Error processing post: {e}")
            time.sleep(2)


if __name__ == "__main__":
    logger.info("Starting Reddit Producer...")
    producer = create_kafka_producer()
    reddit = create_reddit_client()
    stream_reddit(producer, reddit)
