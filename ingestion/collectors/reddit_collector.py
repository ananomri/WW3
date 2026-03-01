"""
╔══════════════════════════════════════════════════════════╗
║   WarWatch — Reddit Streaming Collector                  ║
║   Streams posts from geopolitical subreddits to Kafka    ║
╚══════════════════════════════════════════════════════════╝
"""

import os
import json
import time
from datetime import datetime
from typing import Generator

import praw
from loguru import logger
from dotenv import load_dotenv
from tenacity import retry, stop_after_attempt, wait_exponential

from ingestion.kafka.producer import WarWatchProducer

load_dotenv()

# ── Target subreddits ──────────────────────────────────────
SUBREDDITS = [
    "worldnews",
    "geopolitics",
    "iran",
    "israel",
    "MiddleEast",
    "worldpolitics",
    "GlobalTalk",
]

# ── Keywords to filter for relevance ──────────────────────
KEYWORDS = [
    "iran", "israel", "tehran", "tel aviv",
    "idf", "irgc", "hezbollah", "hamas",
    "nuclear", "missile", "strike", "attack",
    "war", "ww3", "world war", "escalation",
    "retaliation", "sanctions", "uranium",
    "netanyahu", "khamenei", "biden", "nato",
    "conflict", "tension", "crisis", "invasion",
]


class RedditCollector:
    """
    Streams Reddit posts matching geopolitical keywords
    and publishes them to Kafka.
    """

    def __init__(self):
        self.reddit = self._init_reddit()
        self.producer = WarWatchProducer()
        self.collected_count = 0
        logger.info("✅ RedditCollector initialized")

    def _init_reddit(self) -> praw.Reddit:
        """Initialize Reddit API client."""
        return praw.Reddit(
            client_id=os.getenv("REDDIT_CLIENT_ID"),
            client_secret=os.getenv("REDDIT_CLIENT_SECRET"),
            user_agent=os.getenv("REDDIT_USER_AGENT", "warwatch_bot/1.0"),
        )

    def _is_relevant(self, text: str) -> bool:
        """Check if a post contains relevant geopolitical keywords."""
        text_lower = text.lower()
        return any(kw in text_lower for kw in KEYWORDS)

    def _serialize_post(self, post: praw.models.Submission) -> dict:
        """Convert a Reddit post to a serializable dict."""
        return {
            "id": post.id,
            "source": "reddit",
            "subreddit": str(post.subreddit),
            "title": post.title,
            "text": post.selftext[:2000] if post.selftext else "",
            "url": post.url,
            "score": post.score,
            "upvote_ratio": post.upvote_ratio,
            "num_comments": post.num_comments,
            "author": str(post.author) if post.author else "[deleted]",
            "created_utc": post.created_utc,
            "collected_at": datetime.utcnow().isoformat(),
            "permalink": f"https://reddit.com{post.permalink}",
        }

    def _stream_subreddit(self, subreddit_name: str) -> Generator:
        """Stream posts from a subreddit."""
        subreddit = self.reddit.subreddit(subreddit_name)
        for post in subreddit.stream.submissions(skip_existing=True):
            if self._is_relevant(post.title + " " + post.selftext):
                yield post

    @retry(
        stop=stop_after_attempt(5),
        wait=wait_exponential(multiplier=1, min=4, max=60),
    )
    def collect_and_stream(self):
        """Main collection loop — streams posts to Kafka."""
        logger.info(f"🚀 Starting Reddit stream on {len(SUBREDDITS)} subreddits")

        # Combine all subreddits into one stream
        combined = self.reddit.subreddit("+".join(SUBREDDITS))

        for post in combined.stream.submissions(skip_existing=True):
            if not self._is_relevant(post.title + " " + post.selftext):
                continue

            data = self._serialize_post(post)
            self.producer.send(data)
            self.collected_count += 1

            logger.info(
                f"📨 [{self.collected_count}] r/{data['subreddit']} | "
                f"Score: {data['score']:,} | {data['title'][:60]}..."
            )

            # Small delay to respect rate limits
            time.sleep(0.1)

    def collect_recent_batch(self, limit: int = 100) -> list[dict]:
        """Fetch recent posts (for batch processing / backfill)."""
        posts = []
        logger.info(f"🔄 Fetching {limit} recent posts (batch mode)")

        for subreddit_name in SUBREDDITS:
            subreddit = self.reddit.subreddit(subreddit_name)
            for post in subreddit.new(limit=limit // len(SUBREDDITS)):
                if self._is_relevant(post.title + " " + post.selftext):
                    posts.append(self._serialize_post(post))

        logger.success(f"✅ Collected {len(posts)} relevant posts")
        return posts


def main():
    """Entry point for the Reddit collector service."""
    logger.add(
        "logs/reddit_collector.log",
        rotation="100 MB",
        retention="7 days",
        level="INFO",
    )

    collector = RedditCollector()

    try:
        collector.collect_and_stream()
    except KeyboardInterrupt:
        logger.info("⛔ Reddit collector stopped by user")
    except Exception as e:
        logger.error(f"❌ Fatal error: {e}")
        raise


if __name__ == "__main__":
    main()
