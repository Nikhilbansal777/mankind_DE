-- ============================================================
-- Cart Abandonment Rate Analysis
-- 01_create_tables.sql
-- Target: PostgreSQL (also runs on most ANSI SQL engines with
-- minor type changes). Run this file first.
-- ============================================================

DROP TABLE IF EXISTS cart_items_clean;
DROP TABLE IF EXISTS cart_items_raw;

-- Raw landing table: exactly as received in data/raw/cart_data.csv
CREATE TABLE cart_items_raw (
    cart_id      VARCHAR(20)  NOT NULL,
    cart_date    DATE         NOT NULL,
    user_id      VARCHAR(20)  NOT NULL,
    product_id   VARCHAR(20)  NOT NULL,
    product_name VARCHAR(100) NOT NULL,
    category     VARCHAR(50)  NOT NULL,
    quantity     INTEGER      NOT NULL CHECK (quantity > 0),
    unit_price   NUMERIC(12, 2) NOT NULL CHECK (unit_price >= 0),
    purchased    SMALLINT     NOT NULL CHECK (purchased IN (0, 1))
);

-- Clean table: raw columns + derived measures used by every KPI.
-- cart_status: completed = all items purchased,
--              abandoned = no item purchased,
--              partial   = mixed cart.
CREATE TABLE cart_items_clean (
    cart_id         VARCHAR(20)  NOT NULL,
    cart_date       DATE         NOT NULL,
    user_id         VARCHAR(20)  NOT NULL,
    product_id      VARCHAR(20)  NOT NULL,
    product_name    VARCHAR(100) NOT NULL,
    category        VARCHAR(50)  NOT NULL,
    quantity        INTEGER      NOT NULL,
    unit_price      NUMERIC(12, 2) NOT NULL,
    purchased       SMALLINT     NOT NULL CHECK (purchased IN (0, 1)),
    abandoned       SMALLINT     NOT NULL CHECK (abandoned IN (0, 1)),
    line_value      NUMERIC(14, 2) NOT NULL,
    revenue         NUMERIC(14, 2) NOT NULL,
    abandoned_value NUMERIC(14, 2) NOT NULL,
    cart_status     VARCHAR(20)  NOT NULL
        CHECK (cart_status IN ('completed', 'partial', 'abandoned'))
);

CREATE INDEX idx_cart_items_clean_cart_id   ON cart_items_clean (cart_id);
CREATE INDEX idx_cart_items_clean_cart_date ON cart_items_clean (cart_date);
CREATE INDEX idx_cart_items_clean_category  ON cart_items_clean (category);
CREATE INDEX idx_cart_items_clean_product   ON cart_items_clean (product_id);
