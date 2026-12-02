"""Connection settings for the Spark jobs (driver runs in a container on the Docker network `streaming-network`).

Credentials come from environment variables (see `.env.example`); the submit scripts pass the repository's
`.env` file to the driver container with `docker run --env-file`.
"""
import os

TOPIC = os.environ.get("KAFKA_TOPIC", "glamira.events.raw")

_KAFKA_USER = os.environ.get("KAFKA_USERNAME", "kafka")
_KAFKA_PASSWORD = os.environ.get("KAFKA_PASSWORD", "")

KAFKA_OPTIONS = {
    "kafka.bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP_INTERNAL", "kafka-0:9092,kafka-1:9092,kafka-2:9092"),
    "kafka.security.protocol": "SASL_PLAINTEXT",
    "kafka.sasl.mechanism": "PLAIN",
    "kafka.sasl.jaas.config": "org.apache.kafka.common.security.plain.PlainLoginModule required "
                              f'username="{_KAFKA_USER}" password="{_KAFKA_PASSWORD}";',
    "subscribe": TOPIC,
}

PG_DSN = (f"host={os.environ.get('PG_HOST_INTERNAL', 'postgres')} port={os.environ.get('PG_PORT', '5432')} "
          f"dbname={os.environ.get('PG_DATABASE', 'postgres')} user={os.environ.get('PG_USER', 'postgres')} "
          f"password={os.environ.get('PG_PASSWORD', '')}")
