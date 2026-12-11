# Databricks notebook source
# Silver: grão diário por cidade, esquema explícito e qualidade de dados.

from delta.tables import DeltaTable
from pyspark.sql import functions as F

# COMMAND ----------

# Widgets

dbutils.widgets.text("catalog", "main", "Catálogo Unity Catalog")
dbutils.widgets.text("year", "2025", "Ano do conjunto")
catalog = dbutils.widgets.get("catalog").strip()
year = int(dbutils.widgets.get("year"))
bronze_table = f"{catalog}.weather_bronze.weather_raw"
silver_table = f"{catalog}.weather_silver.weather_daily"
quarantine_table = f"{catalog}.weather_silver.weather_quarantine"

# COMMAND ----------

raw = spark.table(bronze_table).where(F.col("requested_start_date").startswith(str(year)))

# arrays_zip + explode converte cada posição dos vetores diários em uma linha.
expanded = (
    raw.select(
        "city_id", "city_name", "region", "latitude", "longitude", "timezone",
        "source_api", "_ingested_at", "_source_file",
        F.to_timestamp(F.col("ingested_at_utc")).alias("_fetched_at"),
        F.explode(
            F.arrays_zip(
                F.col("daily.time"),
                F.col("daily.temperature_2m_max"),
                F.col("daily.temperature_2m_min"),
                F.col("daily.precipitation_sum"),
                F.col("daily.weather_code"),
            )
        ).alias("day")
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
        F.col("_ingested_at").alias("ingested_at"),
        F.col("_source_file").alias("source_file"),
        F.col("_fetched_at"),
    )
    .withColumn("record_key", F.concat_ws("|", "city_id", F.col("weather_date").cast("string")))
    .withColumn("year", F.year("weather_date").cast("int"))
    .withColumn("month", F.month("weather_date").cast("int"))
)

# Deixa uma linha mais recente por chave natural antes do MERGE.
# Desempate: horário de coleta gravado no JSON (_fetched_at). O ingested_at do Auto Loader
# é igual para todos os arquivos do mesmo micro-lote e não serve para ordenar.
from pyspark.sql.window import Window
window = Window.partitionBy("record_key").orderBy(
    F.col("_fetched_at").desc(), F.col("source_file").desc()
)
latest = (
    expanded.withColumn("_row_num", F.row_number().over(window))
    .where(F.col("_row_num") == 1)
    .drop("_row_num", "_fetched_at")
)

# Regras de qualidade: chave e data obrigatórias; limites e ordem de temperatura;
# precipitação não negativa. Dados reprovados ficam registrados em quarentena.
valid_key = F.col("weather_date").isNotNull() & F.col("city_id").isNotNull()
valid_temperature = (
    F.col("temp_min_c").isNotNull()
    & F.col("temp_max_c").isNotNull()
    & F.col("temp_min_c").between(-90.0, 70.0)
    & F.col("temp_max_c").between(-90.0, 70.0)
    & (F.col("temp_min_c") <= F.col("temp_max_c"))
)
valid_precipitation = F.col("precipitation_mm").isNull() | (F.col("precipitation_mm") >= 0)
quality_condition = F.coalesce(valid_key & valid_temperature & valid_precipitation, F.lit(False))
invalid = latest.where(~quality_condition)
invalid_count = invalid.count()
quarantine_rows = invalid.withColumn("quality_failure_at", F.current_timestamp())
quarantine_mode = "append" if spark.catalog.tableExists(quarantine_table) else "overwrite"
(quarantine_rows.write.format("delta").mode(quarantine_mode)
 .option("mergeSchema", "true").saveAsTable(quarantine_table))
if invalid_count:
    raise ValueError(f"Data quality falhou: {invalid_count} registro(s) enviados a {quarantine_table}")

clean = latest.where(quality_condition)
if spark.catalog.tableExists(silver_table):
    target = DeltaTable.forName(spark, silver_table)
    (target.alias("t").merge(clean.alias("s"), "t.record_key = s.record_key")
     .whenMatchedUpdateAll()
     .whenNotMatchedInsertAll()
     .execute())
else:
    clean.write.format("delta").mode("overwrite").saveAsTable(silver_table)

# Documentação dos campos de negócio para Unity Catalog.
spark.sql(f"COMMENT ON TABLE {silver_table} IS 'Clima diário por cidade. Grão: uma linha por cidade e data; fonte: Open-Meteo Archive.'")
spark.sql(f"ALTER TABLE {silver_table} ALTER COLUMN record_key COMMENT 'Chave natural formada por cidade e data.'")
spark.sql(f"ALTER TABLE {silver_table} ALTER COLUMN temp_max_c COMMENT 'Temperatura máxima diária em graus Celsius.'")
spark.sql(f"ALTER TABLE {silver_table} ALTER COLUMN precipitation_mm COMMENT 'Precipitação diária em milímetros.'")
print(f"Camada Silver atualizada: {silver_table}; linhas processadas: {clean.count()}")
