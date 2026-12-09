# E-commerce Lakehouse Pipeline

End-to-end batch data pipeline built on a **medallion architecture** (bronze → silver → gold)
with **PySpark**, **Delta Lake**, and **S3-compatible storage**. Runs fully local with Docker
(MinIO instead of S3) and is designed to deploy on AWS (S3 + Glue + Athena) by changing
environment variables only.

> Status: 🚧 in progress. See the roadmap below.

## Architecture

```mermaid
flowchart LR
    A[Synthetic source<br/>daily CSV drops] --> B[(raw bucket<br/>S3 / MinIO)]
    B --> C[Bronze<br/>Delta, as-is + audit cols]
    C --> D[Silver<br/>cleaned, typed, deduped<br/>MERGE upserts]
    D --> E[Gold<br/>star schema + aggregates]
    E --> F[Athena / SQL]
    G[Airflow] -. orchestrates .-> C
    G -.-> D
    G -.-> E
```

## Roadmap

- [x] **Step 1:** Repo scaffold, Docker stack, synthetic data generator, raw upload, bronze Delta load
- [ ] Step 2: Silver layer (typing, cleaning, dedupe, incremental `MERGE`)
- [ ] Step 3: Gold star schema + aggregates
- [ ] Step 4: Airflow DAG + data quality checks
- [ ] Step 5: Tests, CI (GitHub Actions)
- [ ] Step 6: AWS deployment (S3, Glue, Athena)

## Data

The generator mimics a real source system rather than dumping a static file:

| Table | Notes |
|---|---|
| `customers` | daily signups + some city changes (updates) |
| `products` | initial catalogue + periodic price changes |
| `orders` | the same `order_id` reappears as status advances: processing → invoiced → shipped → delivered / canceled |
| `order_items`, `payments` | line items and payment info per order |

About 1% of rows are deliberately dirty (exact duplicates, bad casing, stray whitespace) so the
silver layer has real cleaning work.

## Quick start

Requires Docker with Compose v2.

```bash
make up         # start MinIO (console: http://localhost:9001, minioadmin / minioadmin)
make build      # build the Spark + Delta image
make pipeline   # generate -> upload -> bronze -> verify
```

No `make` (e.g. Windows)? Run the underlying commands:

```bash
docker compose up -d minio minio-init
docker compose build jobs
docker compose run --rm jobs python -m src.ingestion.generate_data --clean
docker compose run --rm jobs python -m src.ingestion.upload_raw
docker compose run --rm jobs python -m src.ingestion.bronze_load
docker compose run --rm jobs python -m src.ingestion.verify_bronze
```

Scale it up: `python -m src.ingestion.generate_data --days 60 --orders-per-day 4000`
(about 240K orders).

## Bronze layer design

- All columns stay strings; typing and cleaning happen in silver.
- Audit columns: `_ingest_date`, `_source_file`, `_ingested_at`.
- **Idempotent loads:** rerunning a batch replaces only that batch's ingest dates (`replaceWhere`), so reruns never duplicate data.
- `mergeSchema` lets new upstream columns flow through instead of breaking the job.
- Partitioned by `_ingest_date`.

## Project layout

```
src/common/       config + Spark session factory (Delta + S3A)
src/ingestion/    data generator, raw upload, bronze load, verification
tests/            pytest suite
dags/             Airflow DAGs (step 4)
sql/              Athena / gold SQL (step 3)
```

## Tests

```bash
make test
```
