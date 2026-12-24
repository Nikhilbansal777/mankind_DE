# Cart Abandonment Rate Analysis

Analysis of e-commerce cart abandonment for November 2026: how many
carts and items are abandoned, which products and categories lose the
most shoppers, and how much revenue is left in abandoned carts.
Built with Python (cleaning), SQL (KPI queries), and Tableau
(dashboard).

## Headline KPIs (1–30 Nov 2026)

| KPI | Value |
|---|---|
| Total carts | 800 (259 completed, 118 partial, 423 fully abandoned) |
| **Cart abandonment rate** | **67.63%** |
| Total cart items | 1,103 (423 purchased, 680 abandoned) |
| **Item abandonment rate** | **61.65%** |
| Conversion rate | 38.35% |
| Revenue | $954,881 |
| Abandoned value | $6,475,740 |
| Revenue capture rate | 12.85% |
| Average order value (completed carts) | $2,673.36 |
| Unique users | 308 |

Definitions: cart abandonment rate = carts not fully purchased / all
carts. Item abandonment rate = abandoned items / all cart items.

## Key findings

- **QuantumMind Systems** ($149,000) abandons at **91.89%** and alone
  accounts for **$5,066,000 (78.23%)** of all abandoned value.
- **ThunderCore AI GPU** abandons at 84.42%; **CloudSphere
  Accelerator** at 73.91%. High-ticket items abandon the most.
- By category, **Data Center (73.91%)** and **GPUs (72.32%)** abandon
  most; **Semiconductors (47.86%)** convert best.
- **FlashCore DRAM** is the only product converting above 50%
  (56.52% conversion, 43.48% abandonment).

## Project structure

```
cart-abandonment-rate/
├── README.md
├── data/
│   ├── raw/
│   │   └── cart_data.csv            # source extract (1,103 rows)
│   └── processed/
│       ├── cart_data_clean.csv      # cleaned data + derived columns
│       ├── kpi_summary.csv          # headline KPIs
│       ├── kpi_by_product.csv
│       ├── kpi_by_category.csv
│       └── kpi_by_date.csv
├── python/
│   └── clean_cart_data.py           # cleaning + KPI pipeline
├── sql/
│   ├── 01_create_tables.sql         # raw + clean table DDL
│   ├── 02_load_and_clean.sql        # load CSV, build clean table
│   └── 03_kpi_queries.sql           # every dashboard KPI as SQL
├── tableau/
│   ├── cart_abandonment_dashboard.twbx  # packaged workbook (open this)
│   ├── cart_abandonment_dashboard.twb
│   ├── cart_data_clean.hyper        # Tableau extract, 1,103 rows
│   ├── calculated_fields.md         # Tableau formulas
│   ├── dashboard_spec.md            # layout, worksheets, insights
│   └── dashboard_preview.png
└── docs/
    └── data_quality_report.md
```

## How to run

Python pipeline (regenerates all processed files):

```bash
pip install pandas
python python/clean_cart_data.py
```

SQL (PostgreSQL): run the files in order —

```bash
psql -f sql/01_create_tables.sql
psql -c "\copy cart_items_raw FROM 'data/raw/cart_data.csv' CSV HEADER"
psql -f sql/02_load_and_clean.sql
psql -f sql/03_kpi_queries.sql
```

Tableau: open `tableau/cart_abandonment_dashboard.twbx` — the packaged
workbook with the Hyper extract and all KPI calculated fields inside.
No Excel/CSV connection needed. Calculated fields and the
dashboard layout are documented in `tableau/calculated_fields.md`
and `tableau/dashboard_spec.md`.

## Data notes

- Source: `cart_data.csv`, 1,103 cart-item rows, 800 carts,
  308 users, 10 products, 6 categories, 1–30 Nov 2026.
- No nulls, no exact duplicates, one price per product, one user and
  one date per cart. `quantity` is 1 on every row in this extract.
- `purchased`: 1 = item purchased, 0 = item abandoned.
- Cart status: completed (all items purchased), partial (mixed),
  abandoned (no item purchased). See `docs/data_quality_report.md`.
