"""Upload the generated raw CSV drops to the raw bucket (MinIO locally, S3 on AWS)."""
from __future__ import annotations

import argparse
import logging
from pathlib import Path

import boto3
from botocore.exceptions import ClientError

from src.common import config

log = logging.getLogger("upload_raw")


def _client():
    kwargs = {"region_name": config.AWS_REGION}
    if config.S3_ENDPOINT:
        kwargs.update(
            endpoint_url=config.S3_ENDPOINT,
            aws_access_key_id=config.AWS_ACCESS_KEY_ID,
            aws_secret_access_key=config.AWS_SECRET_ACCESS_KEY,
        )
    return boto3.client("s3", **kwargs)


def ensure_bucket(s3, bucket: str) -> None:
    try:
        s3.head_bucket(Bucket=bucket)
    except ClientError:
        if config.S3_ENDPOINT:  # only auto-create on MinIO; create AWS buckets deliberately
            s3.create_bucket(Bucket=bucket)
        else:
            raise


def upload(src_dir: Path) -> int:
    s3 = _client()
    ensure_bucket(s3, config.RAW_BUCKET)
    count = 0
    for path in sorted(src_dir.rglob("*.csv")):
        key = path.relative_to(src_dir).as_posix()
        s3.upload_file(str(path), config.RAW_BUCKET, key)  # same key => idempotent overwrite
        count += 1
    return count


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    p = argparse.ArgumentParser()
    p.add_argument("--src", default="data/raw")
    args = p.parse_args()
    n = upload(Path(args.src))
    log.info("Uploaded %d files to s3://%s/", n, config.RAW_BUCKET)


if __name__ == "__main__":
    main()
