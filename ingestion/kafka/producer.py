"""
╔══════════════════════════════════════════════════════════╗
║   WarWatch — Kafka Producer                              ║
╚══════════════════════════════════════════════════════════╝
"""

import os
import json
from datetime import datetime

from kafka import KafkaProducer
from kafka.errors import KafkaError
from loguru import logger
from tenacity import retry, stop_after_attempt, wait_exponential


class WarWatchProducer:
    """Kafka producer for WarWatch geopolitical data stream."""

    def __init__(self):
        self.topic = os.getenv("KAFKA_TOPIC_GEO", "geopolitics-stream")
        self.producer = self._create_producer()
        self.sent_count = 0

    @retry(stop=stop_after_attempt(5), wait=wait_exponential(min=2, max=30))
    def _create_producer(self) -> KafkaProducer:
        """Create Kafka producer with retry logic."""
        bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
        producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if k else None,
            acks="all",                    # Wait for all replicas
            retries=3,
            batch_size=16384,
            linger_ms=10,                  # Small batching window
            compression_type="gzip",       # Compress messages
        )
        logger.info(f"✅ Kafka producer connected to {bootstrap_servers}")
        return producer

    def send(self, data: dict, key: str = None) -> bool:
        """Send a message to the geopolitics Kafka topic."""
        try:
            # Add ingestion metadata
            data["_kafka_timestamp"] = datetime.utcnow().isoformat()
            data["_schema_version"] = "1.0"

            future = self.producer.send(
                topic=self.topic,
                value=data,
                key=key or data.get("id", ""),
            )
            future.get(timeout=10)  # Wait for ack
            self.sent_count += 1
            return True

        except KafkaError as e:
            logger.error(f"❌ Kafka send error: {e}")
            return False

    def send_alert(self, alert: dict) -> bool:
        """Send a high-tension alert to the alerts topic."""
        alert_topic = os.getenv("KAFKA_TOPIC_ALERTS", "warwatch-alerts")
        try:
            self.producer.send(topic=alert_topic, value=alert)
            logger.warning(f"🚨 ALERT sent: tension={alert.get('tension_score', 0):.2f}")
            return True
        except KafkaError as e:
            logger.error(f"❌ Alert send error: {e}")
            return False

    def flush(self):
        """Flush all pending messages."""
        self.producer.flush()

    def close(self):
        """Gracefully close the producer."""
        self.flush()
        self.producer.close()
        logger.info(f"👋 Producer closed. Total sent: {self.sent_count}")

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()
