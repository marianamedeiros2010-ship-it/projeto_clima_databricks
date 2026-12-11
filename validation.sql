-- Substitua clima_urbano pelo valor de --var catalog usado no Bundle.
-- Os resultados abaixo devem ser lidos para a mesma fatia/ano (padrão: 2025).
-- Este arquivo contém consultas de validação; nenhum número estático é declarado
-- como observado até a execução integrada no workspace Databricks.

-- Volumes Bronze: no carregamento de referência espera-se 5 respostas/cidade-arquivo.
SELECT COUNT(*) AS bronze_rows,
       COUNT(DISTINCT _source_file) AS distinct_landing_files,
       COUNT(DISTINCT city_id) AS cities
FROM clima_urbano.bronze.weather_raw_2025;

-- Escopo, grão e nulidades-chave na Silver.
SELECT year, COUNT(*) AS valid_city_days,
       COUNT(DISTINCT city_id) AS cities,
       COUNT(DISTINCT record_key) AS distinct_keys,
       COUNT_IF(precipitation_mm IS NULL) AS precipitation_null_rows
FROM clima_urbano.silver.weather_daily
WHERE year = 2025
GROUP BY year;

SELECT COUNT(*) AS quarantined_rows,
       COUNT(DISTINCT quality_reason) AS distinct_failure_reasons
FROM clima_urbano.silver.weather_quarantine;

-- Contagens persistidas por execução, inclusive runs bloqueados pela qualidade.
-- O registro apresenta missing_date_rows e date_violations separadamente. Verifique
-- que datas nulas foram avaliadas e seguiram para quarantine, nunca desaparecendo
-- como “fora do ano”; datas válidas de anos distintos contam em out_of_scope_rows.
SELECT *
FROM clima_urbano.silver.silver_quality_audit
WHERE year = 2025
ORDER BY run_at DESC;

-- Duplicidade proibida; resultado esperado: zero linhas.
SELECT city_id, weather_date, COUNT(*) AS row_count
FROM clima_urbano.silver.weather_daily
WHERE year = 2025
GROUP BY city_id, weather_date
HAVING COUNT(*) > 1;

-- Reconciliação Gold cidade/mês contra a Silver do mesmo ano.
WITH silver_city_month AS (
  SELECT date_trunc('MONTH', weather_date) AS month_start,
         city_id,
         COUNT(*) AS observed_days,
         ROUND(SUM(precipitation_mm), 2) AS precipitation_total_mm,
         SUM(CASE WHEN temp_max_c >= 35 THEN 1 ELSE 0 END) AS hot_days
  FROM clima_urbano.silver.weather_daily
  WHERE year = 2025
  GROUP BY date_trunc('MONTH', weather_date), city_id
)
SELECT s.month_start, s.city_id,
       s.observed_days AS silver_observed_days,
       g.observed_days AS gold_observed_days,
       s.precipitation_total_mm AS silver_precipitation_mm,
       g.precipitation_total_mm AS gold_precipitation_mm,
       s.hot_days AS silver_hot_days,
       g.days_max_at_least_35c AS gold_hot_days,
       (s.observed_days = g.observed_days) AS days_match,
       (s.precipitation_total_mm <=> g.precipitation_total_mm) AS precipitation_match,
       (s.hot_days = g.days_max_at_least_35c) AS hot_days_match
FROM silver_city_month s
FULL OUTER JOIN clima_urbano.gold.monthly_city_summary g
  ON s.month_start = g.month_start AND s.city_id = g.city_id
ORDER BY COALESCE(s.month_start, g.month_start), COALESCE(s.city_id, g.city_id);

-- Reconciliação Gold regional: contagem total e dias quentes são cidade-dia,
-- não número de datas únicas; regiões representam somente as cidades da amostra.
WITH silver_region_month AS (
  SELECT date_trunc('MONTH', weather_date) AS month_start,
         region,
         COUNT(*) AS observed_city_days,
         SUM(CASE WHEN temp_max_c >= 35 THEN 1 ELSE 0 END) AS hot_city_days
  FROM clima_urbano.silver.weather_daily
  WHERE year = 2025
  GROUP BY date_trunc('MONTH', weather_date), region
)
SELECT s.month_start, s.region,
       s.observed_city_days AS silver_city_days,
       g.observed_city_days AS gold_city_days,
       s.hot_city_days AS silver_hot_city_days,
       g.hot_city_days AS gold_hot_city_days,
       (s.observed_city_days = g.observed_city_days) AS city_days_match,
       (s.hot_city_days = g.hot_city_days) AS hot_city_days_match
FROM silver_region_month s
FULL OUTER JOIN clima_urbano.gold.extreme_days_by_region g
  ON s.month_start = g.month_start AND s.region = g.region
ORDER BY COALESCE(s.month_start, g.month_start), COALESCE(s.region, g.region);

-- Evidência do replay sem alterações: DESCRIBE HISTORY mostra operationMetrics do MERGE.
-- Após executar novamente Silver com os mesmos arquivos/fetched_at, confira que
-- numTargetRowsInserted=0, numTargetRowsUpdated=0 e numTargetRowsDeleted=0.
DESCRIBE HISTORY clima_urbano.silver.weather_daily LIMIT 10;
