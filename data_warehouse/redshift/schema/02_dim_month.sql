CREATE TABLE IF NOT EXISTS sales_analytics.dim_month (
    month_key     INTEGER      NOT NULL,
    month_start   DATE         NOT NULL,
    month_end     DATE         NOT NULL,
    calendar_year INTEGER      NOT NULL,
    month_number  INTEGER      NOT NULL,
    month_name    VARCHAR(20)  NOT NULL
)
DISTSTYLE ALL
SORTKEY (month_start);
