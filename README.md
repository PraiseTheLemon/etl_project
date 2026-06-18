# RTE Electricity Grid ETL & Pipeline Orchestration

This project builds a local Docker Compose stack for an end-to-end data pipeline using the RTE eCO2mix electricity grid data, PostgreSQL, Kafka, Zookeeper, Airflow, and Streamlit.

## Prerequisites
- Python 3.11 is required for local installs.
- The pinned dependencies are tested against Python 3.11 and the Docker images in this repo also use Python 3.11.
- If your current virtual environment uses Python 3.14, recreate it with Python 3.11 before running `pip install -r requirements.txt`.

## Stack
- PostgreSQL for persistent storage and reporting tables
- Kafka + Zookeeper for streaming ingestion
- Airflow for orchestration
- Streamlit for the live dashboard

## Current status
The repository currently contains the project scaffold, base Docker files, the Airflow DAG, the Kafka producer and consumer code, the SQL reporting transform, and the Streamlit dashboard.

## How to use it now
1. Copy the environment template:

```powershell
Copy-Item .env.example .env
```

The default `RTE_ECO2MIX_API_URL` points to the public ODRÉ JSON feed for regional eCO2mix records, filtered to rows that actually contain measured consumption values. You can override it in `.env` if you want a different RTE dataset.

If you run the consumer or dashboard directly on Windows, use `POSTGRES_HOST=127.0.0.1` and `POSTGRES_PORT=5433` so the client connects to the Docker-published PostgreSQL port instead of any other local PostgreSQL listener on `localhost`.

If you need to recreate the virtual environment on Windows, use Python 3.11 explicitly:

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

2. Start the infrastructure:

```powershell
docker compose up -d postgres airflow-postgres zookeeper kafka
```

The local PostgreSQL container is published on port `5433` to avoid clashes with any PostgreSQL instance already running on `5432`.

3. Initialize Airflow once:

```powershell
docker compose run --rm airflow-init
```

4. Start the Airflow services and dashboard:

```powershell
docker compose up -d airflow-webserver airflow-scheduler streamlit
```

5. Open the UIs:
- Airflow: http://localhost:8080
- Streamlit: http://localhost:8501

6. Trigger the RTE pipeline from Airflow:
- In Airflow, enable and run the DAG `rte_eco2mix_grid_staging`
- It fetches the RTE eCO2mix endpoint every 15 minutes, loads the staging table in PostgreSQL, and refreshes the hourly reporting table used by the dashboard

7. Run the Kafka producer manually when you want to publish grid records:

```powershell
python src/streaming/rte_eco2mix_producer.py
```

8. Run the Kafka alert consumer manually to read `rte_eco2mix_grid` and write alerts:

```powershell
python src/streaming/rte_eco2mix_alert_consumer.py
```

9. Refresh the Streamlit dashboard after data lands in PostgreSQL.

## Data flow
- RTE eCO2mix -> Airflow batch extract -> `grid_status_staging`
- `grid_status_staging` -> SQL transform -> `grid_metrics_hourly`
- RTE eCO2mix -> Kafka topic `rte_eco2mix_grid` -> alert consumer -> `grid_alerts`
- PostgreSQL reporting tables -> Streamlit dashboard

## Architecture diagram (end-to-end)

```mermaid
flowchart LR
    %% External source
    API["RTE eCO2mix API"]

    %% Streaming layer
    KP["Python Kafka Producer\nsrc/streaming/rte_eco2mix_producer.py"]
    K[("Kafka Topic: rte_eco2mix_grid")]
    KC["Python Alert Consumer\nsrc/streaming/rte_eco2mix_alert_consumer.py"]

    %% Orchestration layer
    subgraph AF["Apache Airflow"]
        D["DAG: rte_eco2mix_grid_staging\nEvery 15 min + retries"]
        F["Task: fetch_rte_snapshot"]
        L["Task: load_to_postgres"]
        T["Task: build_reporting_tables"]
        D --> F --> L --> T
    end

    %% Storage layer
    subgraph DB["PostgreSQL rte_eco2mix"]
        S[("grid_status_staging")]
        M[("grid_metrics_hourly")]
        A[("grid_alerts")]
    end

    %% Serving layer
    ST["Streamlit Dashboard\ndashboard/app.py"]

    %% Batch / ELT path
    API --> F
    L --> S
    T --> M

    %% Streaming path
    API --> KP
    KP --> K
    K --> KC
    KC --> A

    %% Consumption path
    S --> ST
    M --> ST
    A --> ST
```

This architecture implements both:
- Batch ETL + ELT: API -> Airflow DAG -> `grid_status_staging` -> SQL transform -> `grid_metrics_hourly`
- Streaming: API -> Kafka producer -> `rte_eco2mix_grid` -> alert consumer -> `grid_alerts`

## What the dashboard shows
- Latest production mix by source
- Consumption and CO2 intensity trends
- Scope breakdown
- Hourly energy trend
- Alert breakdown by type and severity

## Run plan
1. Copy `.env.example` to `.env`
2. Build and start the stack with Docker Compose
3. Run the Airflow DAG, Kafka producer, and Kafka consumer against the RTE endpoint
4. Connect the Streamlit dashboard to PostgreSQL reporting tables

## Notes
- The project is designed for local development on Windows with Docker Desktop.
- The Kafka producer and consumer are currently launched as standalone Python processes.
- The Streamlit app reads the latest grid snapshot from `grid_status_staging` and the alert history from `grid_alerts`.
- `grid_metrics_hourly` is populated by the Airflow SQL transform and powers the hourly trend chart in the dashboard.
