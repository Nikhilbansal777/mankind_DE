-- Category performance by month.
SELECT
    f.month_start,
    COALESCE(p.category_name, 'Uncategorized') AS category_name,
    SUM(f.units_sold) AS units_sold,
    SUM(f.gross_item_revenue) AS gross_item_revenue
FROM sales_analytics.fact_monthly_product_sales f
LEFT JOIN sales_analytics.dim_product p
    ON p.product_id = f.product_id
GROUP BY 1, 2
ORDER BY f.month_start, gross_item_revenue DESC;
