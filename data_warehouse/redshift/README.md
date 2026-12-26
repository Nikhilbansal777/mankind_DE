# Redshift sales analytics

Run the schema scripts once, in numeric order, to create the `sales_analytics`
schema and its tables.

Before loading, copy `mankind_matrix_db.orders`, `order_items`, `products`, and
`category` into the Redshift `src` schema. Then execute the files in `load/` in
numeric order, using the same Redshift connection for the entire sequence. The
first file starts a transaction and truncates the target tables; the final file
retains the original `COMMIT`.

Redshift `TRUNCATE` commits implicitly, so the complete refresh is not atomic
and the truncation cannot be rolled back. If a load step fails, roll back any
active transaction and restart the sequence from `01_begin_and_truncate.sql`.

Each file in `reports/` is an independent query and can be run on its own.

## Files

- `schema/`: schema and table definitions.
- `load/`: ordered dimension and fact table refresh.
- `reports/`: independent business reports.
