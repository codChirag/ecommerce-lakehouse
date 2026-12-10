-- Customer-level reporting query over the gold fact table.
SELECT
    c.customer_id,
    c.name,
    c.city,
    c.state,
    count_if(f.is_cancelled = false) AS completed_or_open_orders,
    round(sum(CASE WHEN f.is_cancelled = false THEN f.paid_amount ELSE 0 END), 2) AS lifetime_paid_amount
FROM gold_dim_customers c
LEFT JOIN gold_fact_orders f ON c.customer_id = f.customer_id
GROUP BY c.customer_id, c.name, c.city, c.state
ORDER BY lifetime_paid_amount DESC;
