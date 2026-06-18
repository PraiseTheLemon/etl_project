"""
rte_eco2mix_producer.py
=======================
Kafka producer for the RTE eCO2mix electricity grid dataset.

Fetches normalised grid records from the RTE API (via the shared
``rte_eco2mix`` library) and publishes each record as a JSON message to the
configured Kafka topic, keyed by ``reading_key`` (``"<scope>:<observed_at>"``).

Usage
-----
Run directly as a script (e.g. via cron or a Kubernetes CronJob)::

    python rte_eco2mix_producer.py

Environment variables
---------------------
RTE_ECO2MIX_API_URL
    Full URL of the OpenDataSoft API endpoint.  Required — will raise if unset.
KAFKA_BOOTSTRAP_SERVERS
    Comma-separated list of Kafka broker addresses.  Default: ``localhost:29092``.
KAFKA_TOPIC
    Target topic name.  Default: ``rte_eco2mix_grid``.
RTE_ECO2MIX_REQUEST_TIMEOUT_SECONDS
    HTTP timeout for the API call in seconds.  Default: ``30``.
"""

import json
import os

from kafka import KafkaProducer
from dotenv import load_dotenv

from rte_eco2mix import fetch_and_normalize_records


# Load .env variables into the process environment before reading any config.
load_dotenv()


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
RTE_ECO2MIX_API_URL = os.getenv("RTE_ECO2MIX_API_URL")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "rte_eco2mix_grid")
REQUEST_TIMEOUT_SECONDS = int(os.getenv("RTE_ECO2MIX_REQUEST_TIMEOUT_SECONDS", "30"))


def fetch_grid_records() -> list[dict]:
    """Fetch and normalise records from the RTE API.

    Raises
    ------
    RuntimeError
        When ``RTE_ECO2MIX_API_URL`` is not set in the environment.
    """
    if not RTE_ECO2MIX_API_URL:
        raise RuntimeError("RTE_ECO2MIX_API_URL must be set before publishing grid records.")

    return fetch_and_normalize_records(RTE_ECO2MIX_API_URL, REQUEST_TIMEOUT_SECONDS)


def create_producer() -> KafkaProducer:
    """Instantiate and return a ``KafkaProducer`` with project-standard settings.

    Configuration notes
    -------------------
    - ``acks="all"``  : wait for all in-sync replicas to acknowledge before
      considering a message delivered (highest durability guarantee).
    - ``retries=3``   : automatic retry on transient broker failures.
    - ``linger_ms=10``: small batching window to improve throughput without
      noticeably increasing latency.
    - JSON serialiser with ``ensure_ascii=True`` to guarantee safe UTF-8 wire
      encoding across all Kafka versions.
    """
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS.split(","),
        value_serializer=lambda value: json.dumps(value, ensure_ascii=True).encode("utf-8"),
        key_serializer=lambda value: value.encode("utf-8") if value is not None else None,
        acks="all",
        retries=3,
        linger_ms=10,
    )


def publish_grid_records(topic: str = KAFKA_TOPIC) -> int:
    """Fetch grid records and publish each one to *topic*.

    The producer is closed (and all buffered messages flushed) in the
    ``finally`` block to guarantee delivery even when an exception occurs
    mid-loop.

    Parameters
    ----------
    topic:
        Kafka topic name.  Defaults to ``KAFKA_TOPIC``.

    Returns
    -------
    int
        Number of records successfully published (0 when no records were
        returned by the API).
    """
    records = fetch_grid_records()
    if not records:
        return 0

    producer = create_producer()
    try:
        for record in records:
            # Key each message by reading_key so that messages for the same
            # scope/time slot are always routed to the same partition, which
            # simplifies ordered consumption.
            producer.send(topic, key=record["reading_key"], value=record)
        producer.flush()
    finally:
        producer.close()

    return len(records)


def main() -> None:
    published_count = publish_grid_records()
    print(f"Published {published_count} grid records to topic '{KAFKA_TOPIC}'.")


if __name__ == "__main__":
    main()