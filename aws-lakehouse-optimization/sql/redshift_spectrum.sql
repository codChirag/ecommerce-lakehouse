-- Run this in an Amazon Redshift cluster with an IAM role that can read the analytics bucket.
CREATE EXTERNAL SCHEMA IF NOT EXISTS lakehouse_spectrum
FROM DATA CATALOG
DATABASE '${GLUE_DATABASE}'
IAM_ROLE '${GLUE_ROLE_ARN}'
CREATE EXTERNAL DATABASE IF NOT EXISTS;

CREATE EXTERNAL TABLE IF NOT EXISTS lakehouse_spectrum.daily_sales (
    city varchar(120),
    order_count bigint,
    gross_sales double precision,
    average_order_value double precision
)
PARTITIONED BY (event_date date)
STORED AS PARQUET
LOCATION 's3://${ANALYTICS_BUCKET}/daily_sales/';

ALTER TABLE lakehouse_spectrum.daily_sales
ADD IF NOT EXISTS PARTITION (event_date = '2025-11-01')
LOCATION 's3://${ANALYTICS_BUCKET}/daily_sales/event_date=2025-11-01/';

SELECT event_date, city, gross_sales
FROM lakehouse_spectrum.daily_sales
WHERE event_date >= DATEADD(day, -30, CURRENT_DATE)
ORDER BY event_date DESC, gross_sales DESC;
