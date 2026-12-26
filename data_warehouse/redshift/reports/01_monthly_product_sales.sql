-- Monthly revenue and units for every product.
SELECT
    f.month_start,
    m.month_name,
    m.calendar_year,
    p.product_name,
    p.brand,
    p.category_name,
    f.units_sold,
    f.gross_item_revenue,
    f.order_count
FROM sales_analytics.fact_monthly_product_sales f
JOIN sales_analytics.dim_product p
    ON p.product_id = f.product_id
JOIN sales_analytics.dim_month m
    ON m.month_key = f.month_key
ORDER BY f.month_start, f.gross_item_revenue DESC;
