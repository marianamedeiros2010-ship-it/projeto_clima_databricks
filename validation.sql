-- Substitua main pelo catálogo configurado no Bundle.
SELECT COUNT(*) AS raw_batches FROM main.weather_bronze.weather_raw;
SELECT COUNT(*) AS valid_daily_rows FROM main.weather_silver.weather_daily;
SELECT COUNT(*) AS quarantined_rows FROM main.weather_silver.weather_quarantine;
SELECT * FROM main.weather_gold.monthly_city_summary ORDER BY month_start, city_id;
SELECT * FROM main.weather_gold.extreme_days_by_region ORDER BY month_start, region;

-- Duplicidade proibida no grão da Silver; resultado esperado: zero linhas.
SELECT city_id, weather_date, COUNT(*) AS row_count
FROM main.weather_silver.weather_daily
GROUP BY city_id, weather_date
HAVING COUNT(*) > 1;
