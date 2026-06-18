"""
app.py
======
Streamlit dashboard for the RTE eCO2mix ETL pipeline.

Displays near-real-time electricity grid data from PostgreSQL, including:
- Key metrics summary (scopes monitored, average consumption, CO2 intensity,
  renewable share, active alert counts).
- Production mix bar chart by energy source.
- Consumption vs CO2 trend line chart for the national scope.
- Donut chart showing observation distribution across regional scopes.
- Hourly trend for main grid KPIs (consumption, production, CO2, renewables).
- Alert profile bar chart grouped by type and severity.
- Recent alert table (last 10 alerts).
- Latest grid snapshot table.

Auto-refresh
------------
When the ``DASHBOARD_AUTO_REFRESH`` environment variable is set to a truthy
value (``1``, ``true``, ``yes``, or ``on``), a small JavaScript snippet is
injected via ``st.components.v1.html`` to reload the page every
``DASHBOARD_REFRESH_SECONDS`` seconds (default 15).
"""

import os
from datetime import datetime

import pandas as pd
import plotly.express as px
import streamlit as st
import streamlit.components.v1 as components
from sqlalchemy import create_engine, text
import psycopg2
from psycopg2 import OperationalError, sql


st.set_page_config(page_title="France Electricity Grid Dashboard", page_icon="⚡", layout="wide")

st.title("France Electricity Grid Dashboard")
st.caption("Live RTE eCO2mix snapshots with production mix, consumption, and CO2 intensity.")

# ---------------------------------------------------------------------------
# Auto-refresh
# ---------------------------------------------------------------------------
# Read once at module level so the flag is evaluated on every Streamlit rerun.
auto_refresh_enabled = os.getenv("DASHBOARD_AUTO_REFRESH", "false").strip().lower() in {
    "1",
    "true",
    "yes",
    "on",
}

if auto_refresh_enabled:
    refresh_seconds = int(os.getenv("DASHBOARD_REFRESH_SECONDS", "15"))
    # Inject a lightweight JS snippet that reloads the top-level page frame
    # after the configured interval.  height=0 prevents any visible iframe.
    components.html(
        f"""
        <script>
        setTimeout(() => {{
            window.parent.location.reload();
        }}, {refresh_seconds * 1000});
        </script>
        """,
        height=0,
    )


def select_national_scope(df: pd.DataFrame) -> pd.DataFrame:
    """Filter *df* to rows where ``scope`` is ``"france"`` (case-insensitive).

    When no matching rows are found the full DataFrame is returned unchanged so
    charts still render with whatever data is available.

    Parameters
    ----------
    df:
        DataFrame that must contain a ``scope`` column.

    Returns
    -------
    pd.DataFrame
        A copy of the filtered (or original) DataFrame.
    """
    if df.empty or "scope" not in df.columns:
        return df

    france_mask = df["scope"].astype(str).str.casefold() == "france"
    if france_mask.any():
        return df.loc[france_mask].copy()

    return df.copy()


def collapse_time_series(
    df: pd.DataFrame,
    time_column: str,
    sum_columns: list[str],
    mean_columns: list[str],
) -> pd.DataFrame:
    """Aggregate *df* by *time_column*, applying sum or mean per column.

    Used to collapse multiple regional rows that share the same timestamp into
    a single national figure before plotting.

    Parameters
    ----------
    df:
        Source DataFrame pre-sorted by *time_column*.
    time_column:
        Name of the column to group by.
    sum_columns:
        Columns to aggregate with ``sum`` (e.g. power values in MW).
    mean_columns:
        Columns to aggregate with ``mean`` (e.g. ratios and intensities).

    Returns
    -------
    pd.DataFrame
        Aggregated DataFrame with one row per unique *time_column* value.
        Returns *df* unchanged when it is empty or *time_column* is absent.
    """
    if df.empty or time_column not in df.columns:
        return df

    aggregations: dict[str, str] = {column: "sum" for column in sum_columns if column in df.columns}
    aggregations.update({column: "mean" for column in mean_columns if column in df.columns})

    return df.groupby(time_column, as_index=False).agg(aggregations)


def build_engine():
    """Create a SQLAlchemy engine for the configured PostgreSQL database.

    On first startup the target database may not exist (e.g. a fresh Docker
    volume).  When a connection attempt raises ``OperationalError`` with the
    phrase ``"does not exist"``, this function connects to the system
    ``postgres`` database and issues ``CREATE DATABASE`` before returning the
    engine for the target database.

    Returns
    -------
    sqlalchemy.engine.Engine
        Engine with ``pool_pre_ping=True`` so stale connections are
        transparently recycled between Streamlit reruns.
    """
    host = os.getenv("POSTGRES_HOST", "127.0.0.1")
    port = os.getenv("POSTGRES_PORT", "5433")
    dbname = os.getenv("POSTGRES_DB", "rte_eco2mix")
    user = os.getenv("POSTGRES_USER", "etl")
    password = os.getenv("POSTGRES_PASSWORD", "etl")

    try:
        psycopg2.connect(
            host=host,
            port=port,
            dbname=dbname,
            user=user,
            password=password,
        ).close()
    except OperationalError as exc:
        if "database" not in str(exc).lower() or "does not exist" not in str(exc).lower():
            raise

        admin_connection = psycopg2.connect(
            host=host,
            port=port,
            dbname="postgres",
            user=user,
            password=password,
        )
        admin_connection.autocommit = True
        try:
            with admin_connection.cursor() as cursor:
                cursor.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(dbname)))
        finally:
            admin_connection.close()

    return create_engine(f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{dbname}", pool_pre_ping=True)


def ensure_dashboard_tables():
    """Create all required tables if they do not exist yet.

    Executing ``CREATE TABLE IF NOT EXISTS`` on startup ensures the dashboard
    renders an empty-state message rather than raising an exception when the
    pipeline has not yet run (e.g. a fresh environment).
    """
    host = os.getenv("POSTGRES_HOST", "127.0.0.1")
    port = os.getenv("POSTGRES_PORT", "5433")
    dbname = os.getenv("POSTGRES_DB", "rte_eco2mix")
    user = os.getenv("POSTGRES_USER", "etl")
    password = os.getenv("POSTGRES_PASSWORD", "etl")

    create_table_statements = [
        """
        CREATE TABLE IF NOT EXISTS grid_status_staging (
            reading_key TEXT NOT NULL,
            source TEXT NOT NULL,
            scope TEXT NOT NULL,
            observed_at TIMESTAMPTZ NOT NULL,
            fetched_at TIMESTAMPTZ NOT NULL,
            consumption_mw NUMERIC,
            production_total_mw NUMERIC,
            nuclear_mw NUMERIC,
            solar_mw NUMERIC,
            wind_mw NUMERIC,
            hydro_mw NUMERIC,
            bioenergy_mw NUMERIC,
            thermal_mw NUMERIC,
            fossil_mw NUMERIC,
            co2_intensity_g_per_kwh NUMERIC,
            renewable_share_pct NUMERIC,
            payload JSONB NOT NULL,
            ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            PRIMARY KEY (reading_key, observed_at)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS grid_metrics_hourly (
            metric_hour TIMESTAMPTZ NOT NULL,
            scope TEXT NOT NULL,
            consumption_mw_avg NUMERIC,
            production_total_mw_avg NUMERIC,
            nuclear_mw_avg NUMERIC,
            solar_mw_avg NUMERIC,
            wind_mw_avg NUMERIC,
            hydro_mw_avg NUMERIC,
            co2_intensity_g_per_kwh_avg NUMERIC,
            renewable_share_pct_avg NUMERIC,
            sample_count INTEGER,
            PRIMARY KEY (metric_hour, scope)
        )
        """,
        """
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
        """,
    ]

    with psycopg2.connect(
        host=host,
        port=port,
        dbname=dbname,
        user=user,
        password=password,
    ) as connection:
        with connection.cursor() as cursor:
            for statement in create_table_statements:
                cursor.execute(statement)


@st.cache_data(ttl=5)
def load_data():
    """Query all four datasets from PostgreSQL and return them as DataFrames.

    Results are cached by Streamlit for 5 seconds (``ttl=5``) so that rapid
    UI interactions do not hammer the database while still delivering
    near-real-time data.

    Returns
    -------
    tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]
        ``(latest_df, staging_df, alerts_df, hourly_df)``

        latest_df
            One row per scope with the most recent observation (DISTINCT ON).
        staging_df
            Full staging table ordered by ``observed_at DESC``.
        alerts_df
            All alert rows ordered by ``created_at DESC``.
        hourly_df
            Hourly aggregates from ``grid_metrics_hourly``.
    """
    engine = build_engine()
    ensure_dashboard_tables()
    with engine.connect() as connection:
        latest_df = pd.read_sql(
            text(
                """
                SELECT DISTINCT ON (scope)
                    reading_key,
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
                    renewable_share_pct
                FROM grid_status_staging
                ORDER BY scope, observed_at DESC
                """
            ),
            connection,
        )

        staging_df = pd.read_sql(
            text(
                """
                SELECT
                    reading_key,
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
                    ingested_at
                FROM grid_status_staging
                ORDER BY observed_at DESC
                """
            ),
            connection,
        )

        alerts_df = pd.read_sql(
            text(
                """
                SELECT
                    reading_key,
                    alert_type,
                    severity,
                    message,
                    observed_at,
                    created_at
                FROM grid_alerts
                ORDER BY created_at DESC
                """
            ),
            connection,
        )

        hourly_df = pd.read_sql(
            text(
                """
                SELECT
                    metric_hour,
                    scope,
                    consumption_mw_avg,
                    production_total_mw_avg,
                    nuclear_mw_avg,
                    solar_mw_avg,
                    wind_mw_avg,
                    hydro_mw_avg,
                    co2_intensity_g_per_kwh_avg,
                    renewable_share_pct_avg,
                    sample_count
                FROM grid_metrics_hourly
                ORDER BY metric_hour, scope
                """
            ),
            connection,
        )

    return latest_df, staging_df, alerts_df, hourly_df


try:
    current_df, staging_df, alerts_df, hourly_df = load_data()
except Exception as exc:
    # Surface the connection error in the UI instead of a blank white page.
    st.error(f"Unable to connect to PostgreSQL: {exc}")
    st.stop()


# ---------------------------------------------------------------------------
# Summary metrics (top KPI strip)
# ---------------------------------------------------------------------------
latest_snapshot_at = None
if not staging_df.empty:
    latest_snapshot_at = pd.to_datetime(staging_df["ingested_at"], utc=True).max()

scopes_count = int(current_df["scope"].nunique()) if not current_df.empty else 0
avg_consumption = float(current_df["consumption_mw"].mean()) if not current_df.empty else 0.0
avg_co2 = float(current_df["co2_intensity_g_per_kwh"].mean()) if not current_df.empty else 0.0
avg_renewable_share = float(current_df["renewable_share_pct"].mean()) if not current_df.empty else 0.0
alert_count = int(alerts_df.shape[0])
high_co2_alerts = int((alerts_df["alert_type"] == "high_co2_intensity").sum()) if not alerts_df.empty else 0

metric_col_1, metric_col_2, metric_col_3, metric_col_4, metric_col_5 = st.columns(5)
metric_col_1.metric("Scopes", f"{scopes_count}")
metric_col_2.metric("Avg consumption (MW)", f"{avg_consumption:.1f}")
metric_col_3.metric("Avg CO2 (g/kWh)", f"{avg_co2:.1f}")
metric_col_4.metric("Alerts", f"{alert_count}")
metric_col_5.metric("High CO2 alerts", f"{high_co2_alerts}")

if latest_snapshot_at is not None:
    st.caption(f"Latest grid snapshot: {latest_snapshot_at.strftime('%Y-%m-%d %H:%M UTC')}")

left_col, right_col = st.columns(2)

with left_col:
    st.subheader("Production mix")
    if not current_df.empty:
        latest_production_df = current_df.assign(
            observed_at=pd.to_datetime(current_df["observed_at"], utc=True)
        ).sort_values("observed_at", ascending=False)
        production_cols = [
            "nuclear_mw",
            "solar_mw",
            "wind_mw",
            "hydro_mw",
            "bioenergy_mw",
            "thermal_mw",
            "fossil_mw",
        ]
        # Take the first row after sorting so the chart reflects the very
        # latest available observation across all scopes.
        latest_row = latest_production_df.iloc[0].copy()
        fig = px.bar(
            pd.DataFrame(
                {
                    "source": [column.replace("_mw", "") for column in production_cols],
                    "value": [float(latest_row.get(column) or 0) for column in production_cols],
                }
            ),
            x="source",
            y="value",
            color="value",
            color_continuous_scale="viridis",
            title="Latest production by source",
        )
        fig.update_layout(xaxis_title="Source", yaxis_title="MW", coloraxis_showscale=False)
        st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("No data available in grid_status_staging yet.")

with right_col:
    st.subheader("Consumption and CO2")
    if not current_df.empty:
        # Isolate the national-level rows before plotting to avoid double-counting
        # regional breakdowns in the aggregated trend line.
        national_current_df = select_national_scope(current_df)
        trend_frame = national_current_df.assign(
            observed_at=pd.to_datetime(national_current_df["observed_at"], utc=True),
            co2_intensity_g_per_kwh=pd.to_numeric(national_current_df["co2_intensity_g_per_kwh"], errors="coerce"),
            consumption_mw=pd.to_numeric(national_current_df["consumption_mw"], errors="coerce"),
        )
        trend_frame = collapse_time_series(
            trend_frame.sort_values("observed_at"),
            time_column="observed_at",
            sum_columns=["consumption_mw"],
            mean_columns=["co2_intensity_g_per_kwh"],
        )
        trend_long = trend_frame.melt(
            id_vars=["observed_at"],
            value_vars=["consumption_mw", "co2_intensity_g_per_kwh"],
            var_name="metric",
            value_name="value",
        )
        # Dual-axis effect achieved by melting both metrics into a long-format
        # DataFrame so Plotly can differentiate them by colour.
        fig = px.line(
            trend_long,
            x="observed_at",
            y="value",
            color="metric",
            markers=True,
            title="Latest consumption and CO2 snapshot",
        )
        fig.update_layout(xaxis_title="Time", yaxis_title="Value")
        st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("No data available in grid_status_staging yet.")

status_col, trend_col = st.columns(2)

with status_col:
    st.subheader("Scope breakdown")
    if not staging_df.empty:
        scope_counts = staging_df.groupby("scope", as_index=False).size()
        fig = px.pie(
            scope_counts,
            names="scope",
            values="size",
            hole=0.45,
            title="Latest observations by scope",
            color_discrete_sequence=["#1b9aaa", "#f4a261", "#d1495b"],
        )
        st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("No staging data available yet.")

with trend_col:
    st.subheader("Hourly trend")
    if not hourly_df.empty:
        national_hourly_df = select_national_scope(hourly_df).copy()
        national_hourly_df["metric_hour"] = pd.to_datetime(national_hourly_df["metric_hour"], utc=True)
        # Collapse multiple scope rows per hour into a single national aggregate
        # before plotting so the y-axis represents total grid figures.
        national_hourly_df = collapse_time_series(
            national_hourly_df.sort_values("metric_hour"),
            time_column="metric_hour",
            sum_columns=[
                "consumption_mw_avg",
                "production_total_mw_avg",
                "nuclear_mw_avg",
                "solar_mw_avg",
                "wind_mw_avg",
                "hydro_mw_avg",
            ],
            mean_columns=["co2_intensity_g_per_kwh_avg", "renewable_share_pct_avg"],
        )
        trend_long = national_hourly_df.melt(
            id_vars=["metric_hour"],
            value_vars=["consumption_mw_avg", "production_total_mw_avg", "co2_intensity_g_per_kwh_avg", "renewable_share_pct_avg"],
            var_name="metric",
            value_name="value",
        )
        fig = px.line(
            trend_long,
            x="metric_hour",
            y="value",
            color="metric",
            markers=True,
            title="Hourly energy trend",
        )
        fig.update_layout(xaxis_title="Hour", yaxis_title="Average value")
        st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("No hourly metrics available yet.")

st.subheader("Alert profile")
if not alerts_df.empty:
    alert_summary = alerts_df.groupby(["severity", "alert_type"], as_index=False).size().sort_values("size", ascending=False)
    fig = px.bar(
        alert_summary,
        x="alert_type",
        y="size",
        color="severity",
        barmode="group",
        title="Alerts by type and severity",
        color_discrete_map={"high": "#d1495b", "medium": "#f4a261", "low": "#1b9aaa"},
    )
    fig.update_layout(xaxis_title="Alert type", yaxis_title="Count")
    st.plotly_chart(fig, use_container_width=True)
else:
    st.info("No alerts have been generated yet.")

st.subheader("Recent alerts")
if not alerts_df.empty:
    recent_alerts = alerts_df.head(10).copy()
    recent_alerts["observed_at"] = pd.to_datetime(recent_alerts["observed_at"], utc=True)
    recent_alerts["created_at"] = pd.to_datetime(recent_alerts["created_at"], utc=True)
    st.dataframe(
        recent_alerts[["reading_key", "alert_type", "severity", "message", "observed_at", "created_at"]],
        use_container_width=True,
        hide_index=True,
    )
else:
    st.write("No recent alerts to display.")

st.subheader("Latest grid snapshot")
if not current_df.empty:
    latest_stations = current_df.assign(
        observed_at=pd.to_datetime(current_df["observed_at"], utc=True)
    ).sort_values("observed_at", ascending=False).head(10).copy()
    latest_stations["observed_at"] = pd.to_datetime(latest_stations["observed_at"], utc=True)
    latest_stations["fetched_at"] = pd.to_datetime(latest_stations["fetched_at"], utc=True)
    st.dataframe(
        latest_stations[["scope", "consumption_mw", "production_total_mw", "co2_intensity_g_per_kwh", "renewable_share_pct", "observed_at", "fetched_at"]],
        use_container_width=True,
        hide_index=True,
    )
else:
    st.write("No grid snapshot rows available yet.")
