-- Run all load scripts in numeric order on the same Redshift connection.
-- Confirmed orders only; sale month comes from orders.created_at.
-- Revenue is the sum of order_items.subtotal; units are the sum of quantity.

BEGIN;

TRUNCATE TABLE sales_analytics.dim_month;
TRUNCATE TABLE sales_analytics.dim_product;
TRUNCATE TABLE sales_analytics.fact_monthly_product_sales;
