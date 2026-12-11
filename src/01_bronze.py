# Databricks notebook source
# Projeto: Clima Urbano — API Open-Meteo Archive
# Bronze preserva a resposta JSON da fonte, com metadados de ingestão.

import json
import re
import time
from datetime import datetime, timezone
from urllib.parse import urlencode

import requests
from pyspark.sql import functions as F

# Widgets parametrizados para o Job/Bundle.
dbutils.widgets.text("catalog", "main", "Catálogo Unity Catalog")
dbutils.widgets.text("year", "2025", "Ano de extração")
dbutils.widgets.text("start_date", "", "Data inicial opcional (AAAA-MM-DD)")
dbutils.widgets.text("end_date", "", "Data final opcional (AAAA-MM-DD)")

catalog = dbutils.widgets.get("catalog").strip()
year = int(dbutils.widgets.get("year"))
start_date = dbutils.widgets.get("start_date").strip() or f"{year}-01-01"
end_date = dbutils.widgets.get("end_date").strip() or f"{year}-12-31"
if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog):
    raise ValueError("O nome do catálogo deve ser um identificador SQL simples.")
if start_date > end_date:
    raise ValueError("start_date precisa ser anterior ou igual a end_date.")

# Coordenadas, região e nome são dados do projeto, não credenciais.
locations = [
    {"city_id": "sao_paulo", "city_name": "São Paulo", "region": "Sudeste", "latitude": -23.5505, "longitude": -46.6333},
    {"city_id": "rio_de_janeiro", "city_name": "Rio de Janeiro", "region": "Sudeste", "latitude": -22.9068, "longitude": -43.1729},
    {"city_id": "brasilia", "city_name": "Brasília", "region": "Centro-Oeste", "latitude": -15.7939, "longitude": -47.8828},
    {"city_id": "recife", "city_name": "Recife", "region": "Nordeste", "latitude": -8.0476, "longitude": -34.8770},
    {"city_id": "porto_alegre", "city_name": "Porto Alegre", "region": "Sul", "latitude": -30.0346, "longitude": -51.2177},
]

# O catálogo precisa existir (ver README); aqui só criamos esquemas e volume.
for layer in ("bronze", "silver", "gold"):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`weather_{layer}`")
spark.sql(f"CREATE VOLUME IF NOT EXISTS `{catalog}`.`weather_bronze`.landing")

volume_path = f"/Volumes/{catalog}/weather_bronze/landing"
endpoint = "https://archive-api.open-meteo.com/v1/archive"
variables = "temperature_2m_max,temperature_2m_min,precipitation_sum,weather_code"
session = requests.Session()

for location in locations:
    params = {
        "latitude": location["latitude"],
        "longitude": location["longitude"],
        "start_date": start_date,
        "end_date": end_date,
        "daily": variables,
        "timezone": "America/Sao_Paulo",
        "temperature_unit": "celsius",
        "precipitation_unit": "mm",
    }
    last_error = None
    for attempt in range(1, 4):
        try:
            response = session.get(endpoint, params=params, timeout=60)
            response.raise_for_status()
            payload = response.json()
            break
        except Exception as exc:
            last_error = exc
            if attempt == 3:
                raise RuntimeError(f"Falha na API para {location['city_id']}: {exc}") from exc
            time.sleep(attempt * 2)
    if not payload.get("daily", {}).get("time"):
        raise ValueError(f"A API retornou sem dias para {location['city_id']}: {payload}")

    raw_record = {
        **payload,
        "city_id": location["city_id"],
        "city_name": location["city_name"],
        "region": location["region"],
        "requested_start_date": start_date,
        "requested_end_date": end_date,
        "source_api": "open-meteo-archive",
        "ingested_at_utc": datetime.now(timezone.utc).isoformat(),
    }
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    target = f"{volume_path}/source=open_meteo/year={year}/city={location['city_id']}/response_{stamp}.json"
    dbutils.fs.mkdirs(target.rsplit("/", 1)[0])
    dbutils.fs.put(target, json.dumps(raw_record, ensure_ascii=False), overwrite=False)
    print(f"Salvo: {location['city_id']} — {len(payload['daily']['time'])} dias — {target}")

# Auto Loader registra os arquivos recebidos e mantém o estado no checkpoint.
raw_table = f"{catalog}.weather_bronze.weather_raw"
checkpoint = f"/Volumes/{catalog}/weather_bronze/landing/_checkpoints/weather_raw"
schema_location = f"/Volumes/{catalog}/weather_bronze/landing/_schemas/weather_raw"

raw_stream = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", schema_location)
    .option("cloudFiles.schemaEvolutionMode", "rescue")
    .option("multiLine", "true")
    .load(f"{volume_path}/source=open_meteo/")
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_file", F.col("_metadata.file_path"))  # input_file_name() não roda em serverless/UC
)

(
    raw_stream.writeStream.format("delta")
    .option("checkpointLocation", checkpoint)
    .trigger(availableNow=True)
    .toTable(raw_table)
    .awaitTermination()
)
print(f"Camada Bronze atualizada: {raw_table}")
