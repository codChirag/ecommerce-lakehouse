-- Replace the placeholders before running in Athena.
CREATE DATABASE IF NOT EXISTS ${GLUE_DATABASE};

CREATE EXTERNAL TABLE IF NOT EXISTS ${GLUE_DATABASE}.daily_sales (
    city string,
    order_count bigint,
    gross_sales double,
    average_order_value double
)
PARTITIONED BY (event_date date)
STORED AS PARQUET
LOCATION 's3://${ANALYTICS_BUCKET}/daily_sales/'
TBLPROPERTIES ('parquet.compression' = 'SNAPPY');

MSCK REPAIR TABLE ${GLUE_DATABASE}.daily_sales;

SELECT event_date, city, order_count, round(gross_sales, 2) AS gross_sales
FROM ${GLUE_DATABASE}.daily_sales
WHERE event_date >= current_date - INTERVAL '30' DAY
ORDER BY event_date DESC, gross_sales DESC;
