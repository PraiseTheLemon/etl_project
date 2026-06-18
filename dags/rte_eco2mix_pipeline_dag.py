"""
rte_eco2mix_pipeline_dag.py
===========================
Airflow DAG: ``rte_eco2mix_grid_staging``

Orchestrates a lightweight ETL pipeline that ingests near-real-time electricity
grid data from the RTE eCO2mix OpenDataSoft API and materialises hourly
reporting aggregates in PostgreSQL.

Pipeline topology (runs every 15 minutes)
------------------------------------------
    start → fetch_rte_snapshot → load_to_postgres → build_reporting_tables → end

Tasks
-----
fetch_rte_snapshot
    Calls the RTE API, normalises the raw JSON response into the canonical
    schema, and returns the record list via XCom.

load_to_postgres
    Pulls the record list from XCom and bulk-upserts it into the
    ``grid_status_staging`` table using ``psycopg2.extras.execute_values``.

build_reporting_tables
    Executes the ``001_grid_metrics_hourly.sql`` transform which performs an
    INSERT … ON CONFLICT DO UPDATE to keep ``grid_metrics_hourly`` up to date.
"""

import json
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import psycopg2
import requests
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator, get_current_context
from psycopg2.extras import Json, execute_values


# ---------------------------------------------------------------------------
# Path resolution
# ---------------------------------------------------------------------------
# Airflow workers may not have the project src/ directory on their PYTHONPATH.
# We resolve it relative to this DAG file and inject it when necessary, so
# that the shared ``rte_eco2mix`` library is importable without modifying the
# Airflow container's environment.
PROJECT_SRC_DIR = Path(__file__).resolve().parents[1] / "src" / "streaming"
if str(PROJECT_SRC_DIR) not in sys.path:
    sys.path.insert(0, str(PROJECT_SRC_DIR))

from rte_eco2mix import extract_records, normalize_record  # noqa: E402

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
# All tuneable parameters are driven by environment variables so that the DAG
# can be adjusted per deployment without code changes.
RTE_ECO2MIX_API_URL = os.getenv(
    "RTE_ECO2MIX_API_URL",
    "https://odre.opendatasoft.com/api/explore/v2.1/catalog/datasets/eco2mix-regional-tr/records?limit=100&order_by=date_heure%20desc&where=consommation%20is%20not%20null",
)
REQUEST_TIMEOUT_SECONDS = int(os.getenv("RTE_ECO2MIX_REQUEST_TIMEOUT_SECONDS", "30"))

# Directory containing SQL transform scripts applied in the final DAG task.
SQL_DIR = Path(__file__).resolve().parents[1] / "sql" / "transform"


def fetch_rte_snapshot() -> list[dict]:
    """Fetch the latest grid status records from the RTE eCO2mix API.

    Calls the configured endpoint, records the fetch timestamp, and runs each
    raw record through ``normalize_record`` to produce a list of dicts that
    match the ``grid_status_staging`` column layout.

    Returns
    -------
    list[dict]
        Normalised records ready for insertion.  Records that fail normalisation
        (e.g. missing ``observed_at``) are silently dropped by ``normalize_record``.

    Raises
    ------
    requests.HTTPError
        When the API returns a non-2xx status code.
    """
    response = requests.get(RTE_ECO2MIX_API_URL, timeout=REQUEST_TIMEOUT_SECONDS)
    response.raise_for_status()

    payload = response.json()
    fetched_at = datetime.now(timezone.utc)

    records: list[dict] = []
    for raw_record in extract_records(payload):
        normalized_record = normalize_record(raw_record, source_url=RTE_ECO2MIX_API_URL, fetched_at=fetched_at)
        if normalized_record is not None:
            records.append(normalized_record)

    return records


def load_to_postgres() -> None:
    """Upsert the fetched grid records into the ``grid_status_staging`` table.

    Reads the record list produced by ``fetch_rte_snapshot`` from Airflow XCom,
    then performs a bulk upsert using ``execute_values`` for performance.  The
    ON CONFLICT clause ensures idempotency: re-running the DAG for the same
    time window safely overwrites stale or partial rows rather than duplicating
    them.

    The connection is closed in the ``finally`` block regardless of success or
    failure to avoid connection pool exhaustion on the database server.
    """
    context = get_current_context()
    records = context["ti"].xcom_pull(task_ids="fetch_rte_snapshot") or []

    if not records:
        return

    connection = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        dbname=os.getenv("POSTGRES_DB", "rte_eco2mix"),
        user=os.getenv("POSTGRES_USER", "etl"),
        password=os.getenv("POSTGRES_PASSWORD", "etl"),
    )

    insert_query = """
        INSERT INTO grid_status_staging (
            reading_key,
            source,
            scope,
            observed_at,
            fetched_at,
            consumption_mw,
            production_total_mw,
            nuclear_mw,
            solar_mw,
            wind_mw,
            hydro_mw,
            bioenergy_mw,
            thermal_mw,
            fossil_mw,
            co2_intensity_g_per_kwh,
            renewable_share_pct,
            payload,
            ingested_at
        )
        VALUES %s
        ON CONFLICT (reading_key, observed_at) DO UPDATE
        SET
            source = EXCLUDED.source,
            scope = EXCLUDED.scope,
            fetched_at = EXCLUDED.fetched_at,
            consumption_mw = EXCLUDED.consumption_mw,
            production_total_mw = EXCLUDED.production_total_mw,
            nuclear_mw = EXCLUDED.nuclear_mw,
            solar_mw = EXCLUDED.solar_mw,
            wind_mw = EXCLUDED.wind_mw,
            hydro_mw = EXCLUDED.hydro_mw,
            bioenergy_mw = EXCLUDED.bioenergy_mw,
            thermal_mw = EXCLUDED.thermal_mw,
            fossil_mw = EXCLUDED.fossil_mw,
            co2_intensity_g_per_kwh = EXCLUDED.co2_intensity_g_per_kwh,
            renewable_share_pct = EXCLUDED.renewable_share_pct,
            payload = EXCLUDED.payload,
            ingested_at = EXCLUDED.ingested_at
    """

    rows = [
        (
            record["reading_key"],
            record["source"],
            record["scope"],
            # Parse ISO strings back to datetime objects for psycopg2 binding.
            datetime.fromisoformat(record["observed_at"].replace("Z", "+00:00")),
            datetime.fromisoformat(record["fetched_at"].replace("Z", "+00:00")),
            record["consumption_mw"],
            record["production_total_mw"],
            record["nuclear_mw"],
            record["solar_mw"],
            record["wind_mw"],
            record["hydro_mw"],
            record["bioenergy_mw"],
            record["thermal_mw"],
            record["fossil_mw"],
            record["co2_intensity_g_per_kwh"],
            record["renewable_share_pct"],
            # Wrap the raw payload dict so psycopg2 serialises it to JSONB.
            Json(record["payload"]),
            datetime.now(timezone.utc),
        )
        for record in records
    ]

    try:
        with connection:
            with connection.cursor() as cursor:
                execute_values(cursor, insert_query, rows, page_size=500)
    finally:
        connection.close()


def build_reporting_tables() -> None:
    """Execute the SQL transform that refreshes ``grid_metrics_hourly``.

    Reads the transform script from disk at runtime so that SQL changes can be
    deployed without restarting the Airflow scheduler.  The script uses an
    INSERT … ON CONFLICT DO UPDATE pattern, making successive runs idempotent.

    The connection is closed in the ``finally`` block regardless of whether the
    transform succeeds or raises an exception.
    """
    connection = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        dbname=os.getenv("POSTGRES_DB", "rte_eco2mix"),
        user=os.getenv("POSTGRES_USER", "etl"),
        password=os.getenv("POSTGRES_PASSWORD", "etl"),
    )

    transform_sql = (SQL_DIR / "001_grid_metrics_hourly.sql").read_text(encoding="utf-8")

    try:
        with connection:
            with connection.cursor() as cursor:
                cursor.execute(transform_sql)
    finally:
        connection.close()


# ---------------------------------------------------------------------------
# DAG definition
# ---------------------------------------------------------------------------
with DAG(
    dag_id="rte_eco2mix_grid_staging",
    start_date=datetime(2026, 6, 15),
    # Poll the API every 15 minutes to keep the staging table near real-time.
    schedule="*/15 * * * *",
    # Prevent backfilling historical gaps — only process from "now" forward.
    catchup=False,
    # Serialise concurrent runs so that the staging upsert and transform never
    # race against each other.
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["rte", "eco2mix", "etl", "staging"],
) as dag:
    start = EmptyOperator(task_id="start")
    fetch = PythonOperator(task_id="fetch_rte_snapshot", python_callable=fetch_rte_snapshot)
    load = PythonOperator(task_id="load_to_postgres", python_callable=load_to_postgres)
    transform = PythonOperator(task_id="build_reporting_tables", python_callable=build_reporting_tables)
    end = EmptyOperator(task_id="end")

    # Linear dependency chain: each stage depends on the successful completion
    # of the previous one before it may execute.
    start >> fetch >> load >> transform >> end
