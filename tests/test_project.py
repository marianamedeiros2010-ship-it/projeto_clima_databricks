import ast
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]


def test_python_sources_parse():
    for path in (ROOT / "src").glob("*.py"):
        ast.parse(path.read_text(encoding="utf-8"), filename=str(path))


def test_job_has_ordered_medallion_tasks():
    config = yaml.safe_load((ROOT / "resources/weather_pipeline.job.yml").read_text(encoding="utf-8"))
    job = config["resources"]["jobs"]["clima_urbano_pipeline"]
    tasks = {task["task_key"]: task for task in job["tasks"]}
    assert set(tasks) == {"bronze_ingest", "silver_transform", "gold_aggregations"}
    assert tasks["silver_transform"]["depends_on"][0]["task_key"] == "bronze_ingest"
    assert tasks["gold_aggregations"]["depends_on"][0]["task_key"] == "silver_transform"
    assert all("notebook_task" in task for task in tasks.values())
