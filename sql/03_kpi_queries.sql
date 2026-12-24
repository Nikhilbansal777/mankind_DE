-- ============================================================
-- Cart Abandonment Rate Analysis
-- 03_kpi_queries.sql
-- Every KPI shown on the Tableau dashboard, as SQL.
-- Definitions:
--   Cart abandonment rate = carts not fully purchased / all carts
--   Item abandonment rate = abandoned items / all cart items
--   Conversion rate       = purchased items / all cart items
-- ============================================================

-- KPI 1: headline numbers (dashboard KPI cards)
WITH carts AS (
    SELECT cart_id, MAX(cart_status) AS cart_status
    FROM cart_items_clean
    GROUP BY cart_id
)
SELECT
    (SELECT COUNT(*) FROM carts)                                   AS total_carts,
    (SELECT COUNT(*) FROM carts WHERE cart_status = 'completed')   AS completed_carts,
    (SELECT COUNT(*) FROM carts WHERE cart_status = 'partial')     AS partial_carts,
    (SELECT COUNT(*) FROM carts WHERE cart_status = 'abandoned')   AS abandoned_carts,
    ROUND(100.0 * (SELECT COUNT(*) FROM carts WHERE cart_status <> 'completed')
          / (SELECT COUNT(*) FROM carts), 2)                       AS cart_abandonment_rate_pct,
    COUNT(*)                                                       AS total_cart_items,
    SUM(purchased)                                                 AS purchased_items,
    SUM(abandoned)                                                 AS abandoned_items,
    ROUND(100.0 * AVG(abandoned), 2)                               AS item_abandonment_rate_pct,
    ROUND(100.0 * AVG(purchased), 2)                               AS conversion_rate_pct,
    SUM(line_value)                                                AS total_cart_value,
    SUM(revenue)                                                   AS revenue,
    SUM(abandoned_value)                                           AS abandoned_value,
    ROUND(100.0 * SUM(revenue) / SUM(line_value), 2)               AS revenue_capture_rate_pct,
    COUNT(DISTINCT user_id)                                        AS unique_users
FROM cart_items_clean;

-- KPI 2: abandonment by product (dashboard bar chart)
SELECT
    product_id,
    product_name,
    category,
    COUNT(*)                                  AS cart_items,
    SUM(purchased)                            AS purchased_items,
    SUM(abandoned)                            AS abandoned_items,
    ROUND(100.0 * AVG(abandoned), 2)          AS abandonment_rate_pct,
    SUM(revenue)                              AS revenue,
    SUM(abandoned_value)                      AS abandoned_value
FROM cart_items_clean
GROUP BY product_id, product_name, category
ORDER BY abandonment_rate_pct DESC;

-- KPI 3: abandonment by category (dashboard bar chart)
SELECT
    category,
    COUNT(*)                                  AS cart_items,
    SUM(purchased)                            AS purchased_items,
    SUM(abandoned)                            AS abandoned_items,
    ROUND(100.0 * AVG(abandoned), 2)          AS abandonment_rate_pct,
    SUM(revenue)                              AS revenue,
    SUM(abandoned_value)                      AS abandoned_value
FROM cart_items_clean
GROUP BY category
ORDER BY abandonment_rate_pct DESC;

-- KPI 4: daily trend (dashboard line chart)
SELECT
    cart_date,
    COUNT(DISTINCT cart_id)                   AS carts,
    COUNT(*)                                  AS cart_items,
    ROUND(100.0 * AVG(abandoned), 2)          AS item_abandonment_rate_pct,
    SUM(revenue)                              AS revenue,
    SUM(abandoned_value)                      AS abandoned_value
FROM cart_items_clean
GROUP BY cart_date
ORDER BY cart_date;

-- KPI 5: average order value on completed carts
SELECT ROUND(AVG(cart_revenue), 2) AS average_order_value
FROM (
    SELECT cart_id, SUM(revenue) AS cart_revenue
    FROM cart_items_clean
    WHERE cart_status = 'completed'
    GROUP BY cart_id
) completed;

-- KPI 6: top abandoned value products (where the money is lost)
SELECT
    product_name,
    category,
    SUM(abandoned_value) AS abandoned_value,
    ROUND(100.0 * SUM(abandoned_value)
          / (SELECT SUM(abandoned_value) FROM cart_items_clean), 2)
        AS share_of_abandoned_value_pct
FROM cart_items_clean
GROUP BY product_name, category
ORDER BY abandoned_value DESC;
