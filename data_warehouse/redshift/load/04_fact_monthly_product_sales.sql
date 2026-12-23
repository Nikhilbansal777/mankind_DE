INSERT INTO sales_analytics.fact_monthly_product_sales (
    month_key,
    month_start,
    product_id,
    category_id,
    units_sold,
    gross_item_revenue,
    order_count
)
SELECT
    CAST(TO_CHAR(DATE_TRUNC('month', o.created_at), 'YYYYMM') AS INTEGER) AS month_key,
    DATE_TRUNC('month', o.created_at)::DATE AS month_start,
    oi.product_id,
    p.category_id,
    SUM(oi.quantity) AS units_sold,
    SUM(oi.subtotal) AS gross_item_revenue,
    COUNT(DISTINCT oi.order_id) AS order_count
FROM src.order_items oi
JOIN src.orders o
    ON o.id = oi.order_id
LEFT JOIN src.products p
    ON p.id = oi.product_id
WHERE o.payment_status = 'CONFIRMED'
  AND o.created_at IS NOT NULL
  AND oi.product_id IS NOT NULL
GROUP BY 1, 2, 3, 4;
