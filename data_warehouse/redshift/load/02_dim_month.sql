INSERT INTO sales_analytics.dim_month (
    month_key,
    month_start,
    month_end,
    calendar_year,
    month_number,
    month_name
)
SELECT
    CAST(TO_CHAR(month_start, 'YYYYMM') AS INTEGER) AS month_key,
    month_start,
    LAST_DAY(month_start) AS month_end,
    EXTRACT(YEAR FROM month_start)::INTEGER AS calendar_year,
    EXTRACT(MONTH FROM month_start)::INTEGER AS month_number,
    TO_CHAR(month_start, 'Month') AS month_name
FROM (
    SELECT DISTINCT DATE_TRUNC('month', created_at)::DATE AS month_start
    FROM src.orders
    WHERE created_at IS NOT NULL
) months;
