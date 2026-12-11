# Databricks notebook source
# Silver: contrato tipado, qualidade auditável e MERGE idempotente por versão da coleta.

import re
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# COMMAND ----------
dbutils.widgets.text("catalog", "clima_urbano", "Catálogo Unity Catalog")
dbutils.widgets.text("year", "2025", "Fatia/ano do conjunto (AAAA)")
catalog = dbutils.widgets.get("catalog").strip()
year_text = dbutils.widgets.get("year").strip()
if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog):
    raise ValueError("O catálogo deve ser um identificador SQL simples.")
if not re.fullmatch(r"\d{4}", year_text):
    raise ValueError("year deve conter exatamente quatro dígitos (AAAA).")
year = int(year_text)
bronze_table = f"{catalog}.bronze.weather_raw_{year}"
silver_table = f"{catalog}.silver.weather_daily"
quarantine_table = f"{catalog}.silver.weather_quarantine"
audit_table = f"{catalog}.silver.silver_quality_audit"
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {quarantine_table} (
  record_key STRING COMMENT 'Chave natural cidade|data, quando disponível.',
  weather_date DATE COMMENT 'Data local da observação, quando disponível.',
  city_id STRING COMMENT 'Identificador da cidade, quando disponível.',
  city_name STRING, region STRING, latitude DOUBLE, longitude DOUBLE, timezone STRING,
  temp_max_c DOUBLE, temp_min_c DOUBLE, precipitation_mm DOUBLE, weather_code INT,
  source_api STRING, fetched_at TIMESTAMP, ingested_at TIMESTAMP, source_file STRING,
  year INT, month INT,
  quality_reason STRING COMMENT 'Motivos de reprovação separados por ponto e vírgula.',
  quality_failure_at TIMESTAMP COMMENT 'Instante em que a falha foi registrada.'
) USING DELTA
COMMENT 'Observações reprovadas na Silver, com motivo e horário da falha.'
""")

# COMMAND ----------
raw = spark.table(bronze_table)
# Uma linha expandida por posição dos vetores diários, antes da seleção do ano.
expanded = (
    raw.select(
        "city_id", "city_name", "region", "latitude", "longitude", "timezone",
        "source_api", "fetched_at", "_ingested_at", "_source_file",
        F.explode(F.arrays_zip(
            F.col("daily.time"), F.col("daily.temperature_2m_max"),
            F.col("daily.temperature_2m_min"), F.col("daily.precipitation_sum"),
            F.col("daily.weather_code"),
        )).alias("day")
    )
    .select(
        F.to_date(F.col("day.time")).alias("weather_date"),
        F.col("city_id").cast("string").alias("city_id"),
        F.col("city_name").cast("string").alias("city_name"),
        F.col("region").cast("string").alias("region"),
        F.col("latitude").cast("double").alias("latitude"),
        F.col("longitude").cast("double").alias("longitude"),
        F.col("timezone").cast("string").alias("timezone"),
        F.col("day.temperature_2m_max").cast("double").alias("temp_max_c"),
        F.col("day.temperature_2m_min").cast("double").alias("temp_min_c"),
        F.col("day.precipitation_sum").cast("double").alias("precipitation_mm"),
        F.col("day.weather_code").cast("int").alias("weather_code"),
        F.col("source_api").cast("string").alias("source_api"),
        F.to_timestamp("fetched_at").alias("fetched_at"),
        F.col("_ingested_at").alias("ingested_at"),
        F.col("_source_file").alias("source_file"),
    )
    .withColumn("record_key", F.concat_ws("|", "city_id", F.col("weather_date").cast("string")))
    .withColumn("year", F.year("weather_date").cast("int"))
    .withColumn("month", F.month("weather_date").cast("int"))
)
expanded_count = expanded.count()
is_date_null = F.col("weather_date").isNull()
missing_date_rows = expanded.where(is_date_null)
missing_date_count = missing_date_rows.count()
# Primeiro separam-se datas ausentes. Só datas válidas podem ser julgadas como
# dentro/fora do ano; assim, NULL nunca desaparece num filtro anual SQL.
dated_rows = expanded.where(F.col("weather_date").isNotNull())
year_start = F.to_date(F.lit(f"{year}-01-01"))
year_end = F.to_date(F.lit(f"{year}-12-31"))
in_scope = dated_rows.where(F.col("weather_date").between(year_start, year_end))
out_of_scope = dated_rows.where(~F.col("weather_date").between(year_start, year_end))
in_scope_count = in_scope.count()
out_of_scope_count = out_of_scope.count()

# Repetições são medidas entre datas válidas do ano antes da deduplicação.
# Datas nulas são mantidas à parte para avaliação e quarentena, nunca para o MERGE.
window = Window.partitionBy("record_key").orderBy(F.col("fetched_at").desc_nulls_last(), F.col("source_file").desc())
ranked = in_scope.withColumn("_row_num", F.row_number().over(window))
latest_in_scope = ranked.where(F.col("_row_num") == 1).drop("_row_num")
duplicate_count = in_scope_count - latest_in_scope.count()
quality_candidates = latest_in_scope.unionByName(missing_date_rows)

# Prova executável das três classes solicitadas usando as mesmas expressões Spark.
probe_rows = [(None,), (f"{year - 1}-12-31",), (f"{year}-01-01",)]
scope_probe = spark.createDataFrame(probe_rows, ["date_text"]).select(F.to_date("date_text").alias("weather_date"))
scope_probe = scope_probe.withColumn(
    "scope_class",
    F.when(F.col("weather_date").isNull(), F.lit("null_date"))
     .when(F.col("weather_date").between(year_start, year_end), F.lit("in_scope"))
     .otherwise(F.lit("out_of_scope")),
)
probe_result = {row["scope_class"]: row["count"] for row in scope_probe.groupBy("scope_class").count().collect()}
expected_probe = {"null_date": 1, "out_of_scope": 1, "in_scope": 1}
if probe_result != expected_probe:
    raise AssertionError(f"Classificação de escopo incorreta: {probe_result}; esperado={expected_probe}")
print(f"SILVER_SCOPE_CASES year={year} null_date_violation_candidate=1 valid_other_year=out_of_scope selected_year=merge_candidate")

# COMMAND ----------
# Perfil de qualidade por regra. Precipitação nula é permitida e mantida como NULL;
# somas/ médias da Gold ignoram NULL segundo semântica SQL, sem convertê-lo em zero.
key_violation = F.col("city_id").isNull()
date_violation = F.col("weather_date").isNull()
temp_missing_violation = F.col("temp_min_c").isNull() | F.col("temp_max_c").isNull()
temp_bounds_violation = (
    (F.col("temp_min_c").isNotNull() & ~F.col("temp_min_c").between(-90.0, 70.0))
    | (F.col("temp_max_c").isNotNull() & ~F.col("temp_max_c").between(-90.0, 70.0))
)
temp_order_violation = (
    F.col("temp_min_c").isNotNull() & F.col("temp_max_c").isNotNull()
    & (F.col("temp_min_c") > F.col("temp_max_c"))
)
rain_violation = F.col("precipitation_mm").isNotNull() & (F.col("precipitation_mm") < 0)
profile = quality_candidates.select(
    F.count(F.lit(1)).alias("evaluated_rows"),
    F.sum(key_violation.cast("long")).alias("key_violations"),
    F.sum(date_violation.cast("long")).alias("date_violations"),
    F.sum(temp_missing_violation.cast("long")).alias("temperature_missing_violations"),
    F.sum(temp_bounds_violation.cast("long")).alias("temperature_bounds_violations"),
    F.sum(temp_order_violation.cast("long")).alias("temperature_order_violations"),
    F.sum(rain_violation.cast("long")).alias("precipitation_violations"),
    F.sum(F.col("precipitation_mm").isNull().cast("long")).alias("precipitation_null_rows"),
).first().asDict()
profile = {key: int(value or 0) for key, value in profile.items()}

reasons = F.concat_ws("; ",
    F.when(key_violation, F.lit("chave_ausente")),
    F.when(date_violation, F.lit("data_ausente")),
    F.when(temp_missing_violation, F.lit("temperatura_ausente")),
    F.when(temp_bounds_violation, F.lit("temperatura_fora_de_-90_a_70_C")),
    F.when(temp_order_violation, F.lit("temperatura_minima_maior_que_maxima")),
    F.when(rain_violation, F.lit("precipitacao_negativa")),
)
quality_condition = ~(key_violation | date_violation | temp_missing_violation | temp_bounds_violation | temp_order_violation | rain_violation)
classified = quality_candidates.withColumn("quality_reason", reasons)
invalid = classified.where(~quality_condition)
valid = classified.where(quality_condition).drop("quality_reason")
invalid_count = invalid.count()
profile["quarantined_rows"] = invalid_count
profile["valid_rows"] = valid.count()
print(f"SILVER_QUALITY year={year} expanded_rows={expanded_count} missing_date_rows={missing_date_count} out_of_scope_rows={out_of_scope_count} in_scope_rows={in_scope_count} duplicate_rows={duplicate_count} profile={profile}")

# Persistir um registro por execução para manter histórico do escopo e de cada regra,
# inclusive quando a publicação for bloqueada por dados em quarentena.
audit_schema = "run_at timestamp, year int, expanded_rows long, missing_date_rows long, out_of_scope_rows long, in_scope_rows long, duplicate_rows long, evaluated_rows long, key_violations long, date_violations long, temperature_missing_violations long, temperature_bounds_violations long, temperature_order_violations long, precipitation_violations long, precipitation_null_rows long, quarantined_rows long, valid_rows long"
audit_values = [(
    __import__("datetime").datetime.now(__import__("datetime").timezone.utc), year,
    expanded_count, missing_date_count, out_of_scope_count, in_scope_count, duplicate_count,
    profile["evaluated_rows"], profile["key_violations"], profile["date_violations"],
    profile["temperature_missing_violations"], profile["temperature_bounds_violations"],
    profile["temperature_order_violations"], profile["precipitation_violations"],
    profile["precipitation_null_rows"], profile["quarantined_rows"], profile["valid_rows"],
)]
audit_df = spark.createDataFrame(audit_values, schema=audit_schema)
if spark.catalog.tableExists(audit_table):
    audit_df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(audit_table)
else:
    (audit_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(audit_table))
print(f"SILVER_AUDIT persisted_table={audit_table} run_at={audit_values[0][0].isoformat()}")

if invalid_count:
    quarantine_rows = invalid.withColumn("quality_failure_at", F.current_timestamp())
    if not spark.catalog.tableExists(quarantine_table):
        (quarantine_rows.write.format("delta").mode("overwrite").saveAsTable(quarantine_table))
    else:
        quarantine_rows.write.format("delta").mode("append").saveAsTable(quarantine_table)
    print(f"Quarentena: {invalid_count} linha(s) — {quarantine_table}; publicação Silver bloqueada.")
    raise ValueError(f"Data quality falhou: {invalid_count} registro(s) enviados à quarentena.")

# COMMAND ----------
# Contrato Delta explícito: versão da fonte persistida e documentada no Unity Catalog.
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {silver_table} (
  record_key STRING NOT NULL COMMENT 'Chave natural cidade|data.',
  weather_date DATE NOT NULL COMMENT 'Data local da observação diária.',
  city_id STRING NOT NULL COMMENT 'Identificador estável da cidade.',
  city_name STRING COMMENT 'Nome legível da cidade.',
  region STRING COMMENT 'Região geográfica da cidade da amostra.',
  latitude DOUBLE COMMENT 'Latitude consultada na API.',
  longitude DOUBLE COMMENT 'Longitude consultada na API.',
  timezone STRING COMMENT 'Fuso horário usado na consulta.',
  temp_max_c DOUBLE COMMENT 'Temperatura máxima diária em graus Celsius.',
  temp_min_c DOUBLE COMMENT 'Temperatura mínima diária em graus Celsius.',
  precipitation_mm DOUBLE COMMENT 'Precipitação diária em mm; NULL significa indisponível, não zero.',
  weather_code INT COMMENT 'Código meteorológico diário Open-Meteo.',
  source_api STRING COMMENT 'Identificador da fonte de dados.',
  fetched_at TIMESTAMP NOT NULL COMMENT 'Versão temporal da resposta capturada na Landing (UTC).',
  ingested_at TIMESTAMP COMMENT 'Horário de ingestão Auto Loader.',
  source_file STRING COMMENT 'Caminho do arquivo JSON de origem.',
  year INT COMMENT 'Ano da data observada.',
  month INT COMMENT 'Mês da data observada.'
) USING DELTA
COMMENT 'Clima diário por cidade. Grão: uma linha por cidade e data; versão definida por fetched_at UTC.'
""")

# A atualização só é aceita se a coleta for estritamente mais recente. No replay
# fetched_at coincide e o MERGE não insere nem atualiza linhas.
target = DeltaTable.forName(spark, silver_table)
(
    target.alias("t").merge(valid.alias("s"), "t.record_key = s.record_key")
    .whenMatchedUpdateAll(condition="s.fetched_at > t.fetched_at")
    .whenNotMatchedInsertAll()
    .execute()
)
merge_metrics = (spark.sql(f"DESCRIBE HISTORY {silver_table} LIMIT 1")
    .select("operationMetrics").first()[0])
print(
    f"SILVER_MERGE year={year} version_field=fetched_at condition='s.fetched_at > t.fetched_at' "
    f"metrics={merge_metrics} valid_source_rows={profile['valid_rows']}"
)
