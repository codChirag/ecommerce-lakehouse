# Data Lakehouse with ETL and Optimization

An AWS-focused reference implementation for a layered data lakehouse with raw, curated, and analytics zones. A Glue Spark job reads raw order events from S3, writes curated Delta Lake data partitioned by event date, and publishes analytics-ready Parquet aggregates for Athena and Redshift Spectrum.

The project makes the performance decisions visible in code. It uses partition pruning, repartitioning by the write key, adaptive query execution, a cached curated frame reused by multiple outputs, and incremental Delta replacement for the dates in the current batch.

## Architecture

```mermaid
flowchart LR
    A[Raw JSON events] --> B[S3 raw zone]
    B --> C[AWS Glue ETL]
    C --> D[S3 curated zone<br/>Delta Lake]
    C --> E[S3 analytics zone<br/>Parquet]
    E --> F[Athena]
    E --> G[Redshift Spectrum]
    H[Glue workflow] -. schedules .-> C
    H -. quality trigger .-> I[Quality gate]
```

## Pipeline contract

| Zone | Format | Partition | Contents |
|---|---|---|---|
| Raw | JSON Lines | source prefix | Source-shaped order events |
| Curated | Delta Lake | `event_date` | Clean, typed, deduplicated events |
| Analytics | Parquet | `event_date` | Daily sales by city for serverless SQL |

The job writes the curated Delta table with `replaceWhere` for only the event dates present in the batch. Replaying a file for the same date replaces that date's output instead of appending duplicates. The analytics write uses dynamic partition overwrite.

## Optimization decisions

- Partition the curated and analytics zones by `event_date`, which matches the common reporting filter.
- Repartition by `event_date` before writes to reduce small, scattered output files.
- Enable adaptive query execution and partition coalescing for variable batch sizes.
- Persist the cleaned curated frame in memory and disk because both the Delta and analytics outputs consume it.
- Keep the raw zone immutable and perform type conversion and deduplication in the curated zone.
- Run a quality gate after ETL through a Glue conditional trigger.

## Deploy to AWS

Requirements are Terraform 1.6+, AWS CLI, and an AWS account with permission to create S3, Glue, IAM, and Athena resources. The Terraform stack creates three private encrypted buckets, a Glue database, two Glue jobs, a scheduled Glue workflow, an Athena workgroup, and the Glue execution role.

```bash
cd infra
terraform init
terraform apply \
  -var='raw_bucket_name=your-unique-raw-bucket' \
  -var='curated_bucket_name=your-unique-curated-bucket' \
  -var='analytics_bucket_name=your-unique-analytics-bucket'
```

Upload the sample source file to the raw prefix returned by Terraform:

```bash
aws s3 cp ../sample/events.jsonl s3://$(terraform output -raw raw_bucket_name)/orders/events.jsonl
```

Start the workflow from the AWS Glue console or CLI. The scheduled trigger is configured for 02:00 UTC. The quality job starts after the ETL job succeeds.

```bash
aws glue start-workflow-run --name $(terraform output -raw glue_workflow_name)
```

The local repository contains the deployment code and job contract. It does not claim that AWS resources were created from this environment.

## Query the analytics zone

Run `sql/athena_create_tables.sql` in Athena after replacing the bucket and database placeholders. The Redshift Spectrum example is in `sql/redshift_spectrum.sql`.

## Test locally

The contract tests do not require AWS credentials. They check that the Glue job, Terraform resources, SQL consumers, and sample data agree on paths and columns.

```bash
python -m compileall -q glue scripts tests
pytest -q
```

## Layout

```text
glue/job.py                  Glue ETL and quality stages
infra/                       Terraform resources and outputs
sample/events.jsonl          small source fixture
scripts/generate_sample.py   deterministic fixture generator
sql/                         Athena and Redshift Spectrum consumers
tests/                       contract tests
```
