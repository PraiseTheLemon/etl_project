INSERT INTO grid_metrics_hourly (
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
)
SELECT
    date_trunc('hour', observed_at) AS metric_hour,
    scope,
    AVG(consumption_mw)::NUMERIC AS consumption_mw_avg,
    AVG(production_total_mw)::NUMERIC AS production_total_mw_avg,
    AVG(nuclear_mw)::NUMERIC AS nuclear_mw_avg,
    AVG(solar_mw)::NUMERIC AS solar_mw_avg,
    AVG(wind_mw)::NUMERIC AS wind_mw_avg,
    AVG(hydro_mw)::NUMERIC AS hydro_mw_avg,
    AVG(co2_intensity_g_per_kwh)::NUMERIC AS co2_intensity_g_per_kwh_avg,
    AVG(renewable_share_pct)::NUMERIC AS renewable_share_pct_avg,
    COUNT(*)::INTEGER AS sample_count
FROM grid_status_staging
GROUP BY 1, 2
ON CONFLICT (metric_hour, scope) DO UPDATE
SET
    consumption_mw_avg = EXCLUDED.consumption_mw_avg,
    production_total_mw_avg = EXCLUDED.production_total_mw_avg,
    nuclear_mw_avg = EXCLUDED.nuclear_mw_avg,
    solar_mw_avg = EXCLUDED.solar_mw_avg,
    wind_mw_avg = EXCLUDED.wind_mw_avg,
    hydro_mw_avg = EXCLUDED.hydro_mw_avg,
    co2_intensity_g_per_kwh_avg = EXCLUDED.co2_intensity_g_per_kwh_avg,
    renewable_share_pct_avg = EXCLUDED.renewable_share_pct_avg,
    sample_count = EXCLUDED.sample_count;