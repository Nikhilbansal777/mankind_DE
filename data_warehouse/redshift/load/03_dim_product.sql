INSERT INTO sales_analytics.dim_product (
    product_id,
    sku,
    product_name,
    brand,
    category_id,
    category_name
)
SELECT
    p.id AS product_id,
    p.sku,
    p.name AS product_name,
    p.brand,
    p.category_id,
    c.name AS category_name
FROM src.products p
LEFT JOIN src.category c
    ON c.id = p.category_id;
