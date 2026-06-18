"""
rte_eco2mix_alert_consumer.py
==============================
Kafka consumer that evaluates threshold-based alerts on grid records and
persists them to the ``grid_alerts`` PostgreSQL table.

The consumer runs as a long-lived process and performs a manual commit after
each successful batch write to PostgreSQL.  This "at-least-once" delivery
model ensures no messages are silently dropped: if the write fails, the offset
is not advanced and the batch will be re-processed on restart.

Alert rules (configurable via environment variables)
----------------------------------------------------
high_co2_intensity
    Triggered when ``co2_intensity_g_per_kwh`` ≥ ``HIGH_CO2_INTENSITY_THRESHOLD``
    (default 450 gCO2/kWh).  Severity: **high**.
low_renewable_share
    Triggered when ``renewable_share_pct`` ≤ ``LOW_RENEWABLE_SHARE_THRESHOLD``
    (default 35 %).  Severity: **medium**.
high_consumption
    Triggered when ``consumption_mw`` ≥ ``HIGH_CONSUMPTION_THRESHOLD_MW``
    (default 70 000 MW).  Severity: **low**.

Usage
-----
Run as a foreground process (send SIGINT / SIGTERM to stop gracefully)::

    python rte_eco2mix_alert_consumer.py
"""

import json
import os
import signal
import sys
from datetime import datetime, timezone

import psycopg2
from kafka import KafkaConsumer
from psycopg2 import OperationalError, sql
from psycopg2.extras import Json, execute_values
from dotenv import load_dotenv

from rte_eco2mix import parse_timestamp


# Load .env variables into the process environment before reading any config.
load_dotenv()


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "rte_eco2mix_grid")
KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "rte-eco2mix-alerts-consumer")
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "127.0.0.1")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5433")
POSTGRES_DB = os.getenv("POSTGRES_DB", "rte_eco2mix")
POSTGRES_USER = os.getenv("POSTGRES_USER", "etl")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "etl")

# Alert thresholds — all configurable without code changes.
HIGH_CO2_INTENSITY_THRESHOLD = float(os.getenv("HIGH_CO2_INTENSITY_THRESHOLD", "450"))
LOW_RENEWABLE_SHARE_THRESHOLD = float(os.getenv("LOW_RENEWABLE_SHARE_THRESHOLD", "35"))
HIGH_CONSUMPTION_THRESHOLD_MW = float(os.getenv("HIGH_CONSUMPTION_THRESHOLD_MW", "70000"))

# Module-level flag set by the SIGINT / SIGTERM handler to request a clean shutdown.
STOP_REQUESTED = False


def handle_shutdown(signum, frame):
    """Signal handler that requests a graceful consumer shutdown.

    Sets the module-level ``STOP_REQUESTED`` flag so the ``consume`` loop
    exits cleanly after its current poll cycle rather than being killed mid-write.
    """
    global STOP_REQUESTED
    STOP_REQUESTED = True


def create_consumer() -> KafkaConsumer:
    """Instantiate and return a ``KafkaConsumer`` subscribed to ``KAFKA_TOPIC``.

    Configuration notes
    -------------------
    - ``auto_offset_reset="earliest"`` : replay from the beginning of the topic
      on first start (no messages are missed).
    - ``enable_auto_commit=False``     : offsets are committed manually after a
      successful database write to ensure at-least-once delivery semantics.
    - ``consumer_timeout_ms=1000``     : ``poll()`` raises ``StopIteration`` if
      no message arrives within 1 s, keeping the shutdown check responsive.
    """
    return KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS.split(","),
        group_id=KAFKA_GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
        key_deserializer=lambda value: value.decode("utf-8") if value is not None else None,
        consumer_timeout_ms=1000,
    )


def create_connection():
    """Open a psycopg2 connection to PostgreSQL, creating the database if absent.

    On first deployment the target database may not exist yet.  When psycopg2
    raises an ``OperationalError`` that mentions ``"does not exist"``, this
    function connects to the system ``postgres`` database with ``autocommit``
    enabled and issues a ``CREATE DATABASE`` statement, then retries the
    original connection.

    Raises
    ------
    psycopg2.OperationalError
        For connection failures unrelated to the database not existing
        (e.g. wrong credentials, network unreachable).
    RuntimeError
        When psycopg2 encounters a ``UnicodeDecodeError`` — usually a sign of
        a misconfigured server encoding or wrong host.
    """
    try:
        return psycopg2.connect(
            host=POSTGRES_HOST,
            port=POSTGRES_PORT,
            dbname=POSTGRES_DB,
            user=POSTGRES_USER,
            password=POSTGRES_PASSWORD,
        )
    except OperationalError as exc:
        if "database" not in str(exc).lower() or "does not exist" not in str(exc).lower():
            raise

        admin_connection = psycopg2.connect(
            host=POSTGRES_HOST,
            port=POSTGRES_PORT,
            dbname="postgres",
            user=POSTGRES_USER,
            password=POSTGRES_PASSWORD,
        )
        admin_connection.autocommit = True
        try:
            with admin_connection.cursor() as cursor:
                cursor.execute(
                    sql.SQL("CREATE DATABASE {}").format(sql.Identifier(POSTGRES_DB))
                )
        finally:
            admin_connection.close()

        return psycopg2.connect(
            host=POSTGRES_HOST,
            port=POSTGRES_PORT,
            dbname=POSTGRES_DB,
            user=POSTGRES_USER,
            password=POSTGRES_PASSWORD,
        )
    except UnicodeDecodeError as exc:
        raise RuntimeError(
            "Failed to connect to PostgreSQL. Check that the server is running, the "
            "credentials in .env match the database, and the target server is using a "
            "UTF-8-compatible connection setup."
        ) from exc


def ensure_alerts_table(connection) -> None:
    """Create the ``grid_alerts`` table if it does not already exist.

    Using ``CREATE TABLE IF NOT EXISTS`` makes this call idempotent and safe
    to execute on every consumer startup.
    """
    create_table_query = """
        CREATE TABLE IF NOT EXISTS grid_alerts (
            reading_key TEXT NOT NULL,
            observed_at TIMESTAMPTZ NOT NULL,
            alert_type TEXT NOT NULL,
            severity TEXT NOT NULL,
            message TEXT NOT NULL,
            alert_data JSONB NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            PRIMARY KEY (reading_key, observed_at, alert_type)
        )
    """

    with connection:
        with connection.cursor() as cursor:
            cursor.execute(create_table_query)


def build_alerts(record: dict) -> list[dict]:
    """Evaluate threshold rules against a single normalised grid *record*.

    Parameters
    ----------
    record:
        A normalised grid record as produced by ``normalize_record`` and
        deserialised from a Kafka message value.

    Returns
    -------
    list[dict]
        Zero or more alert dicts (one per triggered rule).  Each dict contains
        all columns required by the ``grid_alerts`` table.
    """
    reading_key = str(record.get("reading_key") or record.get("scope") or "France")
    observed_at = parse_timestamp(record.get("observed_at") or record.get("fetched_at"))
    if observed_at is None:
        observed_at = datetime.now(timezone.utc)
    alerts: list[dict] = []

    co2_intensity = record.get("co2_intensity_g_per_kwh")
    if co2_intensity is not None and float(co2_intensity) >= HIGH_CO2_INTENSITY_THRESHOLD:
        alerts.append(
            {
                "reading_key": reading_key,
                "observed_at": observed_at,
                "alert_type": "high_co2_intensity",
                "severity": "high",
                "message": f"CO2 intensity is high at {float(co2_intensity):.1f} gCO2/kWh.",
                "alert_data": record,
            }
        )

    renewable_share = record.get("renewable_share_pct")
    if renewable_share is not None and float(renewable_share) <= LOW_RENEWABLE_SHARE_THRESHOLD:
        alerts.append(
            {
                "reading_key": reading_key,
                "observed_at": observed_at,
                "alert_type": "low_renewable_share",
                "severity": "medium",
                "message": f"Renewable share is low at {float(renewable_share):.1f}%.",
                "alert_data": record,
            }
        )

    consumption_mw = record.get("consumption_mw")
    if consumption_mw is not None and float(consumption_mw) >= HIGH_CONSUMPTION_THRESHOLD_MW:
        alerts.append(
            {
                "reading_key": reading_key,
                "observed_at": observed_at,
                "alert_type": "high_consumption",
                "severity": "low",
                "message": f"Consumption is high at {float(consumption_mw):.1f} MW.",
                "alert_data": record,
            }
        )

    return alerts


def write_alerts(connection, alerts: list[dict]) -> None:
    """Bulk-upsert *alerts* into the ``grid_alerts`` table.

    Uses ``execute_values`` for efficient batch insertion.  The ON CONFLICT
    clause updates the severity, message, and alert data when the same alert
    key (reading_key, observed_at, alert_type) is re-evaluated — this handles
    cases where thresholds are adjusted after initial ingestion.

    Does nothing when *alerts* is empty.
    """
    if not alerts:
        return

    rows = [
        (
            alert["reading_key"],
            alert["observed_at"],
            alert["alert_type"],
            alert["severity"],
            alert["message"],
            Json(alert["alert_data"]),
        )
        for alert in alerts
    ]

    insert_query = """
        INSERT INTO grid_alerts (
            reading_key,
            observed_at,
            alert_type,
            severity,
            message,
            alert_data
        )
        VALUES %s
        ON CONFLICT (reading_key, observed_at, alert_type) DO UPDATE
        SET
            severity = EXCLUDED.severity,
            message = EXCLUDED.message,
            alert_data = EXCLUDED.alert_data,
            created_at = NOW()
    """

    with connection:
        with connection.cursor() as cursor:
            execute_values(cursor, insert_query, rows, page_size=500)


def consume() -> None:
    """Main consumer loop: poll Kafka, evaluate alerts, write to PostgreSQL.

    The loop runs until ``STOP_REQUESTED`` is set (by SIGINT/SIGTERM) or an
    unrecoverable exception is raised.  Idle periods are logged periodically
    so operators can distinguish a healthy waiting state from a stalled process.

    Offset commits happen only after a successful ``write_alerts`` call, which
    provides at-least-once delivery semantics: if the database write fails the
    batch will be re-processed on the next consumer startup.
    """
    consumer = create_consumer()
    connection = create_connection()
    ensure_alerts_table(connection)
    idle_polls = 0

    print(
        f"Consumer started on topic '{KAFKA_TOPIC}' from {KAFKA_BOOTSTRAP_SERVERS} "
        f"and waiting for Kafka messages...",
        flush=True,
    )

    try:
        while not STOP_REQUESTED:
            batch = consumer.poll(timeout_ms=1000, max_records=200)
            if not batch:
                idle_polls += 1
                if idle_polls % 30 == 0:
                    print("No Kafka messages received yet; still waiting...", flush=True)
                continue

            idle_polls = 0

            alerts_to_write: list[dict] = []
            for records in batch.values():
                for message in records:
                    alerts_to_write.extend(build_alerts(message.value))

            if alerts_to_write:
                print(
                    f"Received {sum(len(records) for records in batch.values())} Kafka messages "
                    f"and writing {len(alerts_to_write)} alerts to PostgreSQL.",
                    flush=True,
                )
                write_alerts(connection, alerts_to_write)
                consumer.commit()
                print("Alerts committed.", flush=True)
    finally:
        consumer.close()
        connection.close()


def main() -> None:
    """Entry point: register signal handlers and start the consumer loop."""
    signal.signal(signal.SIGINT, handle_shutdown)
    signal.signal(signal.SIGTERM, handle_shutdown)
    try:
        consume()
    except Exception as exc:
        print(f"Consumer failed: {exc}", file=sys.stderr)
        raise


if __name__ == "__main__":
    main()