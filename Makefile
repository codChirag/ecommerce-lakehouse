RUN = docker compose run --rm jobs

.PHONY: up down build generate upload bronze verify pipeline test clean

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

verify:    ## row counts, partitions, Delta versions
	$(RUN) python -m src.ingestion.verify_bronze

pipeline: generate upload bronze verify   ## everything so far, end to end

test:
	$(RUN) python -m pytest -q

clean:
	rm -rf data/raw
