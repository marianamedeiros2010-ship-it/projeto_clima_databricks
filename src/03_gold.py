# Databricks notebook source
# Gold: indicadores prontos para análise e consumo do negócio.

# Widgets

dbutils.widgets.text("catalog", "clima_urbano", "Catálogo Unity Catalog")
# A fatia anual é aplicada também nas duas tabelas Gold.
dbutils.widgets.text("year", "2025", "Fatia/ano do conjunto (AAAA)")
catalog = dbutils.widgets.get("catalog").strip()
year = int(dbutils.widgets.get("year"))
silver_table = f"{catalog}.silver.weather_daily"

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {catalog}.gold.monthly_city_summary
COMMENT 'Resumo mensal de temperatura e precipitação por cidade.'
AS
SELECT
  date_trunc('MONTH', weather_date) AS month_start,
  city_id,
  city_name,
  region,
  COUNT(*) AS observed_days,
  ROUND(AVG((temp_max_c + temp_min_c) / 2.0), 2) AS avg_daily_midpoint_c,
  ROUND(AVG(temp_max_c), 2) AS avg_daily_max_c,
  ROUND(MAX(temp_max_c), 2) AS record_max_c,
  ROUND(SUM(precipitation_mm), 2) AS precipitation_total_mm,
  SUM(CASE WHEN temp_max_c >= 35 THEN 1 ELSE 0 END) AS days_max_at_least_35c
FROM {silver_table}
WHERE year = {year}
GROUP BY date_trunc('MONTH', weather_date), city_id, city_name, region
""")

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {catalog}.gold.extreme_days_by_region
COMMENT 'Dias com máxima de pelo menos 35 °C, agregados por região e mês; regiões representam somente as cidades da amostra.'
AS
SELECT
  date_trunc('MONTH', weather_date) AS month_start,
  region,
  COUNT(*) AS observed_city_days,
  SUM(CASE WHEN temp_max_c >= 35 THEN 1 ELSE 0 END) AS hot_city_days,
  ROUND(100.0 * SUM(CASE WHEN temp_max_c >= 35 THEN 1 ELSE 0 END) / COUNT(*), 2) AS hot_day_share_pct,
  ROUND(MAX(temp_max_c), 2) AS highest_max_temp_c,
  ROUND(AVG(precipitation_mm), 2) AS avg_precipitation_mm
FROM {silver_table}
WHERE year = {year}
GROUP BY date_trunc('MONTH', weather_date), region
""")

spark.sql(f"COMMENT ON COLUMN {catalog}.gold.monthly_city_summary.month_start IS 'Primeiro dia do mês de referência.'")
spark.sql(f"COMMENT ON COLUMN {catalog}.gold.extreme_days_by_region.hot_day_share_pct IS 'Percentual de observações cidade-dia com temperatura máxima igual ou superior a 35 °C.'")
print(f"Tabelas Gold recriadas para year={year}; comparar com a Silver no mesmo recorte anual.")
