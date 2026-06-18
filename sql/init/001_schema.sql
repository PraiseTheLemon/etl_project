CREATE TABLE IF NOT EXISTS station_raw (
    station_id TEXT NOT NULL,
    last_updated TIMESTAMPTZ NOT NULL,
    payload JSONB NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (station_id, last_updated)
);

CREATE TABLE IF NOT EXISTS station_status_staging (
    station_id TEXT NOT NULL,
    station_code TEXT,
    last_reported TIMESTAMPTZ NOT NULL,
    num_bikes_available INTEGER,
    num_docks_available INTEGER,
    is_installed INTEGER,
    is_returning INTEGER,
    is_renting INTEGER,
    station_opening_hours TEXT,
    payload JSONB NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (station_id, last_reported)
);

CREATE TABLE IF NOT EXISTS station_current (
    station_id TEXT PRIMARY KEY,
    name TEXT,
    address TEXT,
    capacity INTEGER,
    available_bikes INTEGER,
    available_docks INTEGER,
    status TEXT,
    last_updated TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS station_metrics_hourly (
    metric_hour TIMESTAMPTZ NOT NULL,
    station_id TEXT NOT NULL,
    available_bikes_avg NUMERIC,
    available_docks_avg NUMERIC,
    station_count INTEGER,
    PRIMARY KEY (metric_hour, station_id)
);

CREATE TABLE IF NOT EXISTS station_alerts (
    station_id TEXT NOT NULL,
    last_reported TIMESTAMPTZ NOT NULL,
    alert_type TEXT NOT NULL,
    severity TEXT NOT NULL,
    message TEXT NOT NULL,
    alert_data JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (station_id, last_reported, alert_type)
);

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
);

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
);

CREATE TABLE IF NOT EXISTS grid_alerts (
    reading_key TEXT NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL,
    alert_type TEXT NOT NULL,
    severity TEXT NOT NULL,
    message TEXT NOT NULL,
    alert_data JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (reading_key, observed_at, alert_type)
);
