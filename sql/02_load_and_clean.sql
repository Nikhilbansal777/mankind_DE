-- ============================================================
-- Cart Abandonment Rate Analysis
-- 02_load_and_clean.sql
-- Run after 01_create_tables.sql.
--
-- Step 1 loads the raw CSV. Adjust the file path to your machine.
-- PostgreSQL example (run from psql):
--   \copy cart_items_raw FROM 'data/raw/cart_data.csv' CSV HEADER
-- MySQL example:
--   LOAD DATA INFILE 'data/raw/cart_data.csv' INTO TABLE cart_items_raw
--   FIELDS TERMINATED BY ',' ENCLOSED BY '"' LINES TERMINATED BY '\n'
--   IGNORE 1 ROWS;
-- ============================================================

-- Step 2: build the clean table from raw.
-- Cleaning rules mirror python/clean_cart_data.py:
--   * trim text columns
--   * keep only valid purchased flags (0/1)
--   * remove exact duplicate rows (DISTINCT)
--   * add line_value / abandoned / revenue / abandoned_value
--   * derive cart_status per cart
TRUNCATE TABLE cart_items_clean;

INSERT INTO cart_items_clean (
    cart_id, cart_date, user_id, product_id, product_name, category,
    quantity, unit_price, purchased, abandoned,
    line_value, revenue, abandoned_value, cart_status
)
WITH deduped AS (
    SELECT DISTINCT
        TRIM(cart_id)      AS cart_id,
        cart_date,
        TRIM(user_id)      AS user_id,
        TRIM(product_id)   AS product_id,
        TRIM(product_name) AS product_name,
        TRIM(category)     AS category,
        quantity,
        unit_price,
        purchased
    FROM cart_items_raw
    WHERE purchased IN (0, 1)
      AND quantity > 0
      AND unit_price >= 0
),
cart_flags AS (
    SELECT
        cart_id,
        MIN(purchased) AS min_purchased,
        MAX(purchased) AS max_purchased
    FROM deduped
    GROUP BY cart_id
)
SELECT
    d.cart_id,
    d.cart_date,
    d.user_id,
    d.product_id,
    d.product_name,
    d.category,
    d.quantity,
    d.unit_price,
    d.purchased,
    1 - d.purchased                       AS abandoned,
    d.quantity * d.unit_price             AS line_value,
    d.quantity * d.unit_price * d.purchased       AS revenue,
    d.quantity * d.unit_price * (1 - d.purchased) AS abandoned_value,
    CASE
        WHEN f.min_purchased = 1 THEN 'completed'
        WHEN f.max_purchased = 0 THEN 'abandoned'
        ELSE 'partial'
    END                                   AS cart_status
FROM deduped d
JOIN cart_flags f ON f.cart_id = d.cart_id;

-- Step 3: sanity checks (expected for the Nov 2026 extract:
-- raw = 1103 rows, clean = 1103 rows, 800 carts, 0 nulls).
SELECT COUNT(*) AS raw_rows   FROM cart_items_raw;
SELECT COUNT(*) AS clean_rows FROM cart_items_clean;
SELECT COUNT(DISTINCT cart_id) AS total_carts FROM cart_items_clean;
SELECT cart_status, COUNT(DISTINCT cart_id) AS carts
FROM cart_items_clean
GROUP BY cart_status
ORDER BY cart_status;
