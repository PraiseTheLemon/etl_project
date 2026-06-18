INSERT INTO station_metrics_hourly (
    metric_hour,
    station_id,
    available_bikes_avg,
    available_docks_avg,
    station_count
)
SELECT
    date_trunc('hour', last_reported) AS metric_hour,
    station_id,
    AVG(COALESCE(num_bikes_available, 0))::NUMERIC AS available_bikes_avg,
    AVG(COALESCE(num_docks_available, 0))::NUMERIC AS available_docks_avg,
    COUNT(*)::INTEGER AS station_count
FROM station_status_staging
GROUP BY 1, 2
ON CONFLICT (metric_hour, station_id) DO UPDATE
SET
    available_bikes_avg = EXCLUDED.available_bikes_avg,
    available_docks_avg = EXCLUDED.available_docks_avg,
    station_count = EXCLUDED.station_count;