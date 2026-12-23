"""Kafka connection settings for host-side tools (host -> EXTERNAL SASL listeners).

Credentials come from environment variables or the repository's `.env` file (see `.env.example`).
"""
import os

from clickstream import settings  # noqa: F401  (loads .env before the variables below are read)

TOPIC = os.environ.get("KAFKA_TOPIC", "glamira.events.raw")
PARTITIONS = 3
REPLICATION = 3
TOPIC_CONFIG = {
    "min.insync.replicas": "2",           # with acks=all, a write survives one broker down
    "retention.ms": str(7 * 24 * 3600 * 1000),  # explicit: infra/kafka.override.yml sets the broker default to -1
}

CLIENT = {
    "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP_EXTERNAL", "localhost:9094,localhost:9194,localhost:9294"),
    "security.protocol": "SASL_PLAINTEXT",
    "sasl.mechanism": "PLAIN",
    "sasl.username": os.environ.get("KAFKA_USERNAME", "kafka"),
    "sasl.password": os.environ.get("KAFKA_PASSWORD", ""),
}

PRODUCER = {
    **CLIENT,
    "acks": "all",
    "enable.idempotence": True,           # removes duplicates caused by producer retries (not end-to-end exactly-once)
    "linger.ms": 20,
    "compression.type": "lz4",
    "partitioner": "murmur2_random",      # same key -> partition mapping as the Java client default
}
