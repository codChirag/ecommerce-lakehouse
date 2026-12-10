# E-commerce Lakehouse Pipeline

An end-to-end batch data-engineering project that turns synthetic e-commerce source drops into curated reporting tables. It uses PySpark and Delta Lake with an S3-compatible storage layer, runs locally with Docker and MinIO, and keeps the storage paths configurable for AWS S3.

The project demonstrates production lakehouse patterns. Raw files are landed, preserved with audit metadata, cleaned and deduplicated, modelled into facts and dimensions, and checked by a quality gate before reporting tables are published.

The repository also contains a separate AWS-focused reference project, [Data Lakehouse with ETL and Optimization](aws-lakehouse-optimization/README.md). It covers Glue workflows, Delta Lake on S3, partitioning, caching, Athena, and Redshift Spectrum.

## Architecture

```mermaid
flowchart LR
    A[Daily CSV drops] --> B[(Raw S3 / MinIO)]
    B --> C[Bronze Delta<br/>as-is + audit columns]
    C --> D[Silver Delta<br/>typed, cleaned, deduplicated]
    D --> E[Gold Delta<br/>facts, dimensions, aggregates]
    E --> F[Athena / SQL reporting]
    G[Airflow DAG] -. orchestrates .-> C
    G -.-> D
    G -.-> E
    E --> H[Quality gate]
```

## What is implemented

- Synthetic daily source generator for customers, products, orders, order items, and payments.
- Raw CSV upload to MinIO or AWS S3 with repeatable object keys.
- Bronze Delta loads with `_ingest_date`, `_source_file`, and `_ingested_at` audit columns.
- Idempotent bronze replacement by ingest date using Delta `replaceWhere`.
- Silver transformations that trim strings, normalise email and status values, cast dates and amounts, and keep the latest record for each business key.
- Gold `dim_customers`, `dim_products`, `fact_orders`, `daily_sales`, and `category_sales` tables.
- Quality checks for keys, nulls, duplicate records, allowed order statuses, non-negative amounts, and required reporting output.
- Airflow DAG with retries that orchestrates generation, upload, bronze, silver, gold, and quality tasks.
- Unit tests, Python compilation checks, and GitHub Actions CI.
- Athena SQL examples for recent sales and customer lifetime value.

## Quick start

Requirements are Docker with Compose v2 and GNU Make. The default local stack uses MinIO instead of AWS S3.

```bash
make up
make build
make pipeline
```

The pipeline generates 30 days of data at 1,000 orders per day, uploads the files, builds all three lakehouse layers, and exits only when the quality gate passes.

MinIO is available at `http://localhost:9001` with the development credentials `minioadmin` / `minioadmin`.

To run a smaller dataset:

```bash
docker compose run --rm jobs python -m src.pipeline.run_pipeline \
  --days 3 --orders-per-day 100 --clean
```

## Run individual stages

```bash
make generate   # create partitioned CSV files in data/raw
make upload     # upload raw CSVs to the configured bucket
make bronze     # raw CSV -> bronze Delta
make silver     # bronze -> cleaned and typed silver Delta
make gold       # silver -> gold facts, dimensions, and aggregates
make verify     # run the quality gate
make test       # run pytest inside the jobs image
```

## Data model

| Layer | Tables | Purpose |
|---|---|---|
| Raw | `customers`, `products`, `orders`, `order_items`, `payments` | Source-shaped CSV drops partitioned by `ingest_date` |
| Bronze | Same five tables | Immutable strings plus source and ingestion audit columns |
| Silver | Same five tables | Typed, normalised, deduplicated records |
| Gold | `dim_customers`, `dim_products` | Reporting dimensions |
| Gold | `fact_orders` | One latest record per order with item and payment metrics |
| Gold | `daily_sales`, `category_sales` | Business-facing sales aggregates |

The generator deliberately creates status updates for existing orders and a small amount of dirty data. That gives the silver layer real deduplication and normalisation work instead of making the pipeline a file-copy exercise.

## AWS deployment shape

The same jobs can target AWS S3 by setting `S3_ENDPOINT` empty and providing normal AWS credentials through the default credential chain. The storage paths remain `s3a://<bucket>/...`, so the processing code does not contain local-only paths.

For a production deployment, run the Spark image from AWS Glue or a managed Spark environment, store configuration in a secret or parameter service, and point the Airflow tasks at the deployed job runner. The repository includes the processing code and orchestration contract. It does not claim that AWS infrastructure is provisioned automatically.

## Project layout

```text
src/common/       configuration, Spark session, quality primitives
src/ingestion/    data generator, raw upload, bronze load
src/transform/    silver cleaning and gold modelling
src/quality/      quality gate
src/pipeline/     end-to-end runner
dags/             Airflow orchestration DAG
sql/athena/       reporting query examples
tests/            unit tests
```

## Verification

```bash
python -m compileall -q src tests dags
pytest -q
```

The GitHub Actions workflow repeats those checks on pushes and pull requests.
