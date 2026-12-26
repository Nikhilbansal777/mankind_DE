CREATE TABLE IF NOT EXISTS sales_analytics.dim_product (
    product_id    BIGINT        NOT NULL,
    sku           VARCHAR(128),
    product_name  VARCHAR(512),
    brand         VARCHAR(256),
    category_id   BIGINT,
    category_name VARCHAR(256)
)
DISTSTYLE ALL
SORTKEY (product_id);
