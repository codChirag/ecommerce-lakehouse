import ast
import json
from pathlib import Path


ROOT = Path(__file__).parents[1]


def test_glue_job_is_valid_python_and_contains_optimization_contracts():
    source = (ROOT / "glue" / "job.py").read_text(encoding="utf-8")
    ast.parse(source)
    for required in ["replaceWhere", "repartition", "MEMORY_AND_DISK", "adaptive.enabled", "partitionBy"]:
        assert required in source


def test_terraform_contains_private_zones_and_glue_workflow():
    source = (ROOT / "infra" / "main.tf").read_text(encoding="utf-8")
    assert "aws_s3_bucket_public_access_block" in source
    assert "aws_glue_workflow" in source
    assert "aws_glue_trigger" in source
    assert "aws_athena_workgroup" in source


def test_sample_events_match_glue_input_contract():
    required = {"event_id", "order_id", "customer_id", "event_type", "amount", "event_ts", "city"}
    for line in (ROOT / "sample" / "events.jsonl").read_text(encoding="utf-8").splitlines():
        assert required <= set(json.loads(line))


def test_sql_consumers_reference_analytics_table():
    athena = (ROOT / "sql" / "athena_create_tables.sql").read_text(encoding="utf-8")
    spectrum = (ROOT / "sql" / "redshift_spectrum.sql").read_text(encoding="utf-8")
    assert "CREATE EXTERNAL TABLE" in athena
    assert "CREATE EXTERNAL SCHEMA" in spectrum
    assert "daily_sales" in athena and "daily_sales" in spectrum
