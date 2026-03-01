"""
WarWatch — Kafka Consumer → Data Lake
Consumes from all Kafka topics and writes raw JSON to Data Lake.
"""
import os
import json
import threading
from datetime import datetime
from pathlib import Path
from kafka import KafkaConsumer
from loguru import logger

DATALAKE_PATH = Path(os.getenv("DATALAKE_PATH", "/datalake"))
TOPICS = ["reddit-stream", "news-stream", "gdelt-stream"]


def get_lake_path(topic: str, date_str: str) -> Path:
    source = topic.replace("-stream", "")
    path = DATALAKE_PATH / "raw" / source / date_str
    path.mkdir(parents=True, exist_ok=True)
    return path


def consume_topic(topic: str):
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        auto_offset_reset="latest",
        enable_auto_commit=True,
        group_id=f"warwatch-{topic}-consumer"
    )

    logger.info(f"Consuming from topic: {topic}")
    buffer = []
    buffer_size = 50

    for message in consumer:
        try:
            record = message.value
            buffer.append(record)

            if len(buffer) >= buffer_size:
                date_str = datetime.utcnow().strftime("%Y-%m-%d")
                hour_str = datetime.utcnow().strftime("%H")
                path = get_lake_path(topic, date_str)
                filename = path / f"{hour_str}_{datetime.utcnow().strftime('%M%S')}.json"

                with open(filename, "w") as f:
                    for rec in buffer:
                        f.write(json.dumps(rec) + "\n")

                logger.info(f"[LAKE] Wrote {len(buffer)} records to {filename}")
                buffer.clear()

        except Exception as e:
            logger.error(f"Consumer error on {topic}: {e}")


def start_consumers():
    threads = []
    for topic in TOPICS:
        t = threading.Thread(target=consume_topic, args=(topic,), daemon=True)
        t.start()
        threads.append(t)
        logger.info(f"Started consumer thread for {topic}")

    for t in threads:
        t.join()


if __name__ == "__main__":
    logger.info("Starting Kafka Consumers → Data Lake")
    start_consumers()
