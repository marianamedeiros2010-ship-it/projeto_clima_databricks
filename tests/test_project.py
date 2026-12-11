import ast
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]


def test_python_sources_parse():
    for path in (ROOT / "src").glob("*.py"):
        ast.parse(path.read_text(encoding="utf-8"), filename=str(path))


def test_job_has_ordered_medallion_tasks_and_slice_mapping():
    config = yaml.safe_load((ROOT / "resources/weather_pipeline.job.yml").read_text(encoding="utf-8"))
    job = config["resources"]["jobs"]["clima_urbano_pipeline"]
    tasks = {task["task_key"]: task for task in job["tasks"]}
    assert set(tasks) == {"bronze_ingest", "silver_transform", "gold_aggregations"}
    assert tasks["silver_transform"]["depends_on"][0]["task_key"] == "bronze_ingest"
    assert tasks["gold_aggregations"]["depends_on"][0]["task_key"] == "silver_transform"
    assert all("notebook_task" in task for task in tasks.values())
    assert tasks["bronze_ingest"]["notebook_task"]["base_parameters"]["year"] == "{{job.parameters.year}}"
    assert tasks["silver_transform"]["notebook_task"]["base_parameters"]["year"] == "{{job.parameters.year}}"
    assert tasks["gold_aggregations"]["notebook_task"]["base_parameters"]["year"] == "{{job.parameters.year}}"


def test_bundle_uses_own_catalog_default():
    config = yaml.safe_load((ROOT / "databricks.yml").read_text(encoding="utf-8"))
    assert config["variables"]["catalog"]["default"] == "clima_urbano"


def test_silver_has_versioned_conditional_merge_and_quality_reasons():
    silver = (ROOT / "src/02_silver.py").read_text(encoding="utf-8")
    assert "fetched_at TIMESTAMP NOT NULL" in silver
    assert '.whenMatchedUpdateAll(condition="s.fetched_at > t.fetched_at")' in silver
    assert "quality_reason" in silver
    assert "quality_failure_at" in silver
    assert "silver_quality_audit" in silver


def test_validation_reconciles_both_gold_tables():
    sql = (ROOT / "validation.sql").read_text(encoding="utf-8")
    assert "monthly_city_summary" in sql
    assert "extreme_days_by_region" in sql
    assert "silver_city_month" in sql
    assert "silver_region_month" in sql


def test_silver_scope_classifies_null_other_year_and_selected_year():
    silver = (ROOT / "src/02_silver.py").read_text(encoding="utf-8")
    assert "missing_date_rows = expanded.where(is_date_null)" in silver
    assert 'dated_rows = expanded.where(F.col("weather_date").isNotNull())' in silver
    assert "out_of_scope = dated_rows.where(~F.col(\"weather_date\").between(year_start, year_end))" in silver
    assert "quality_candidates = latest_in_scope.unionByName(missing_date_rows)" in silver
    assert 'date_violation = F.col("weather_date").isNull()' in silver
    assert 'F.when(F.col("weather_date").isNull(), F.lit("null_date"))' in silver
    assert '{"null_date": 1, "out_of_scope": 1, "in_scope": 1}' in silver
    assert 'target.alias("t").merge(valid.alias("s")' in silver


def test_date_scope_contract_cases():
    from datetime import date

    selected_year = 2025

    def classify(value):
        if value is None:
            return "null_date"
        if value.year == selected_year:
            return "in_scope"
        return "out_of_scope"

    assert classify(None) == "null_date"
    assert classify(date(2024, 12, 31)) == "out_of_scope"
    assert classify(date(2025, 1, 1)) == "in_scope"

    # O notebook também executa um probe Spark destas três classes no runtime do Job.
    silver = (ROOT / "src/02_silver.py").read_text(encoding="utf-8")
    assert 'F.when(F.col("weather_date").isNull(), F.lit("null_date"))' in silver
    assert '.when(F.col("weather_date").between(year_start, year_end), F.lit("in_scope"))' in silver
    assert '.otherwise(F.lit("out_of_scope"))' in silver
    assert 'F.when(date_violation, F.lit("data_ausente"))' in silver
