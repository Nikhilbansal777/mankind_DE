CREATE TABLE IF NOT EXISTS sales_analytics.fact_monthly_product_sales (
    month_key          INTEGER        NOT NULL,
    month_start        DATE           NOT NULL,
    product_id         BIGINT         NOT NULL,
    category_id        BIGINT,
    units_sold         BIGINT         NOT NULL,
    gross_item_revenue DECIMAL(18, 2) NOT NULL,
    order_count        INTEGER        NOT NULL,
    loaded_at          TIMESTAMP      NOT NULL DEFAULT GETDATE()
)
DISTSTYLE KEY
DISTKEY (product_id)
SORTKEY (month_start, product_id);
