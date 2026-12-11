# Databricks notebook source
# Projeto: Clima Urbano — API Open-Meteo Archive
# Bronze preserva cada resposta da fonte e valida o contrato antes da gravação.

import json
import re
import time
from datetime import date, datetime, timedelta, timezone

import requests
from pyspark.sql import functions as F

# COMMAND ----------
# Widgets do Job/Bundle: cada ano define diretório, tabela e checkpoint próprios.
dbutils.widgets.text("catalog", "clima_urbano", "Catálogo Unity Catalog")
dbutils.widgets.text("year", "2025", "Fatia/ano da API (AAAA)")
dbutils.widgets.text("start_date", "", "Data inicial ISO opcional (AAAA-MM-DD)")
dbutils.widgets.text("end_date", "", "Data final ISO opcional (AAAA-MM-DD)")

catalog = dbutils.widgets.get("catalog").strip()
year_text = dbutils.widgets.get("year").strip()
if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog):
    raise ValueError("O catálogo deve ser um identificador SQL simples.")
if not re.fullmatch(r"\d{4}", year_text):
    raise ValueError("year deve conter exatamente quatro dígitos (AAAA).")
year = int(year_text)
if year < 1940 or year > date.today().year:
    raise ValueError(f"Ano fora do intervalo aceito: {year}.")

def parse_iso_date(value: str, label: str, default: date) -> date:
    if not value:
        return default
    try:
        parsed = date.fromisoformat(value)
    except ValueError as exc:
        raise ValueError(f"{label} deve ser uma data ISO válida (AAAA-MM-DD): {value}") from exc
    if parsed.isoformat() != value:
        raise ValueError(f"{label} deve estar no formato ISO estrito AAAA-MM-DD: {value}")
    return parsed

start = parse_iso_date(dbutils.widgets.get("start_date").strip(), "start_date", date(year, 1, 1))
end = parse_iso_date(dbutils.widgets.get("end_date").strip(), "end_date", date(year, 12, 31))
if start > end:
    raise ValueError("start_date precisa ser anterior ou igual a end_date.")
if start.year != year or end.year != year:
    raise ValueError("start_date e end_date devem pertencer ao ano selecionado em year.")
start_date, end_date = start.isoformat(), end.isoformat()
expected_dates = [(start + timedelta(days=i)).isoformat() for i in range((end - start).days + 1)]
expected_day_count = len(expected_dates)

# COMMAND ----------
# Coordenadas, região e nome são metadados do projeto, não credenciais.
locations = [
    {"city_id": "sao_paulo", "city_name": "São Paulo", "region": "Sudeste", "latitude": -23.5505, "longitude": -46.6333},
    {"city_id": "rio_de_janeiro", "city_name": "Rio de Janeiro", "region": "Sudeste", "latitude": -22.9068, "longitude": -43.1729},
    {"city_id": "brasilia", "city_name": "Brasília", "region": "Centro-Oeste", "latitude": -15.7939, "longitude": -47.8828},
    {"city_id": "recife", "city_name": "Recife", "region": "Nordeste", "latitude": -8.0476, "longitude": -34.8770},
    {"city_id": "porto_alegre", "city_name": "Porto Alegre", "region": "Sul", "latitude": -30.0346, "longitude": -51.2177},
]

# O catálogo deve ser provisionado previamente por identidade com privilégio CREATE CATALOG.
for layer in ("bronze", "silver", "gold"):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{layer}`")
spark.sql(f"CREATE VOLUME IF NOT EXISTS `{catalog}`.`bronze`.landing")
volume_path = f"/Volumes/{catalog}/bronze/landing"
endpoint = "https://archive-api.open-meteo.com/v1/archive"
variables = "temperature_2m_max,temperature_2m_min,precipitation_sum,weather_code"
session = requests.Session()

# COMMAND ----------
# Reconcilia por cidade: intervalo esperado, datas e tamanho/alinhamento de cada vetor.
for location in locations:
    params = {
        "latitude": location["latitude"], "longitude": location["longitude"],
        "start_date": start_date, "end_date": end_date, "daily": variables,
        "timezone": "America/Sao_Paulo", "temperature_unit": "celsius", "precipitation_unit": "mm",
    }
    for attempt in range(1, 4):
        try:
            response = session.get(endpoint, params=params, timeout=60)
            response.raise_for_status()
            payload = response.json()
            break
        except Exception as exc:
            if attempt == 3:
                raise RuntimeError(f"Falha na API para {location['city_id']}: {exc}") from exc
            time.sleep(attempt * 2)

    daily = payload.get("daily") or {}
    vector_names = ("time", "temperature_2m_max", "temperature_2m_min", "precipitation_sum", "weather_code")
    vectors = {name: daily.get(name) for name in vector_names}
    if any(not isinstance(values, list) for values in vectors.values()):
        raise ValueError(f"Contrato diário ausente ou inválido para {location['city_id']}: {vectors}")
    lengths = {name: len(values) for name, values in vectors.items()}
    received_dates = vectors["time"]
    if any(not isinstance(day, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", day) for day in received_dates):
        raise ValueError(f"A API retornou data fora do formato ISO para {location['city_id']}: {received_dates}")
    try:
        [date.fromisoformat(day) for day in received_dates]
    except ValueError as exc:
        raise ValueError(f"A API retornou data ISO inválida para {location['city_id']}") from exc
    received_set, expected_set = set(received_dates), set(expected_dates)
    missing_dates = sorted(expected_set - received_set)
    unexpected_dates = sorted(received_set - expected_set)
    aligned = len(set(lengths.values())) == 1
    if not aligned or received_dates != expected_dates:
        raise ValueError(
            f"Reconciliação da API falhou para {location['city_id']}: esperados={expected_day_count}, "
            f"recebidos={len(received_dates)}, vetores={lengths}, alinhados={aligned}, "
            f"faltantes={missing_dates[:10]}, inesperados={unexpected_dates[:10]}"
        )

    fetched_at = datetime.now(timezone.utc).isoformat(timespec="microseconds")
    raw_record = {
        **payload,
        "city_id": location["city_id"], "city_name": location["city_name"], "region": location["region"],
        "requested_start_date": start_date, "requested_end_date": end_date,
        "source_api": "open-meteo-archive", "fetched_at": fetched_at,
        "ingested_at_utc": fetched_at,
    }
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    target = f"{volume_path}/source=open_meteo/year={year}/city={location['city_id']}/response_{stamp}.json"
    dbutils.fs.mkdirs(target.rsplit("/", 1)[0])
    dbutils.fs.put(target, json.dumps(raw_record, ensure_ascii=False), overwrite=False)
    print(
        f"API_RECONCILIATION city={location['city_id']} expected_days={expected_day_count} "
        f"received_days={len(received_dates)} lengths={lengths} dates_match=true written_files=1 "
        f"written_city_days={len(received_dates)} fetched_at={fetched_at} path={target}"
    )

# COMMAND ----------
# Auto Loader consome apenas a fatia selecionada. Uma tabela e um checkpoint por ano
# permitem replay idempotente da mesma captura, sem misturar escopos de ingestão.
slice_id = f"year_{year}"
source_path = f"{volume_path}/source=open_meteo/year={year}/"
raw_table = f"{catalog}.bronze.weather_raw_{year}"
checkpoint = f"{volume_path}/_checkpoints/{slice_id}"
schema_location = f"{volume_path}/_schemas/{slice_id}"
raw_stream = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", schema_location)
    .option("cloudFiles.schemaEvolutionMode", "rescue")
    .option("multiLine", "true")
    .load(source_path)
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_file", F.col("_metadata.file_path"))
)
(
    raw_stream.writeStream.format("delta")
    .option("checkpointLocation", checkpoint)
    .trigger(availableNow=True)
    .toTable(raw_table)
    .awaitTermination()
)
written_files = spark.table(raw_table).select("_source_file").distinct().count()
print(f"BRONZE_SLICE slice={slice_id} source={source_path} table={raw_table} checkpoint={checkpoint} distinct_files={written_files}")
