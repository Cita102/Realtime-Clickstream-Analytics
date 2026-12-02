"""Kafka connection settings for host-side tools (host -> EXTERNAL SASL listeners).

Credentials come from environment variables or the repository's `.env` file (see `.env.example`).
"""
import os
from pathlib import Path


def _load_dotenv(path=Path(__file__).resolve().parents[2] / ".env"):
    """Load KEY=VALUE lines from the repository's .env into os.environ (existing variables win)."""
    if path.is_file():
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, value = line.split("=", 1)
                os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


_load_dotenv()

TOPIC = os.environ.get("KAFKA_TOPIC", "glamira.events.raw")
PARTITIONS = 3
REPLICATION = 3
TOPIC_CONFIG = {
    "min.insync.replicas": "2",           # with acks=all, a write survives one broker down
    "retention.ms": str(7 * 24 * 3600 * 1000),  # explicit: the broker default is -1 (G0 override)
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
