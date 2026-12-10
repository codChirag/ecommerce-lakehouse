RUN = docker compose run --rm jobs

.PHONY: up down build generate upload bronze silver gold verify pipeline test clean

up:        ## start MinIO and create the buckets
	docker compose up -d minio minio-init

down:      ## stop everything (add -v to wipe the lake)
	docker compose down

build:     ## build the Spark + Delta image
	docker compose build jobs

generate:  ## create synthetic raw CSV drops in ./data/raw
	$(RUN) python -m src.ingestion.generate_data --clean

upload:    ## push raw CSVs to the raw bucket
	$(RUN) python -m src.ingestion.upload_raw

bronze:    ## raw CSV -> bronze Delta tables
	$(RUN) python -m src.ingestion.bronze_load

silver:    ## bronze -> cleaned, typed, deduplicated silver tables
	$(RUN) python -m src.transform.silver_transform

gold:      ## silver -> dimensional and reporting gold tables
	$(RUN) python -m src.transform.gold_build

verify:    ## run the data-quality gate
	$(RUN) python -m src.quality.run_checks

pipeline:  ## run the complete lakehouse pipeline and quality gate
	$(RUN) python -m src.pipeline.run_pipeline --clean

test:
	$(RUN) python -m pytest -q

clean:
	rm -rf data/raw
