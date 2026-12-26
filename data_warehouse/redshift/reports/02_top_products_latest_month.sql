-- Top 10 products by revenue in the latest loaded month.
SELECT
    p.product_name,
    p.category_name,
    f.units_sold,
    f.gross_item_revenue
FROM sales_analytics.fact_monthly_product_sales f
JOIN sales_analytics.dim_product p
    ON p.product_id = f.product_id
WHERE f.month_start = (SELECT MAX(month_start) FROM sales_analytics.fact_monthly_product_sales)
ORDER BY f.gross_item_revenue DESC
LIMIT 10;
