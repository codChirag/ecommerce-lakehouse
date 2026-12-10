-- Athena query for the gold daily-sales table.
SELECT
    order_date,
    order_count,
    units_sold,
    round(gross_sales, 2) AS gross_sales,
    round(paid_sales, 2) AS paid_sales,
    round(average_order_value, 2) AS average_order_value
FROM gold_daily_sales
WHERE order_date >= current_date - INTERVAL '30' DAY
ORDER BY order_date DESC;
