# Tableau Dashboard Specification — Cart Abandonment Rate

**Workbook:** `cart_abandonment_dashboard.twb`
**Data source:** `data/processed/cart_data_clean.csv` (1,103 rows, 1–30 Nov 2026)
**Preview:** `dashboard_preview.png`

## KPI cards (top row)

| KPI | Value (Nov 2026) |
|---|---|
| Cart Abandonment Rate | 67.63% (541 of 800 carts not fully purchased) |
| Item Abandonment Rate | 61.65% (680 of 1,103 items) |
| Conversion Rate | 38.35% |
| Revenue | $954,881 |
| Abandoned Value | $6,475,740 |
| Revenue Capture Rate | 12.85% |
| Average Order Value (completed carts) | $2,673.36 |

## Worksheets

1. **Abandonment by Product** — horizontal bar, Product Name vs
   Item Abandonment Rate, sorted descending, colour by rate.
   Worst: QuantumMind Systems 91.89%, ThunderCore AI GPU 84.42%.
2. **Abandonment by Category** — horizontal bar, Category vs
   Item Abandonment Rate. Worst: Data Center 73.91%, GPUs 72.32%.
   Best: Semiconductors 47.86%.
3. **Daily Trend** — line chart, Cart Date (day) vs Item Abandonment
   Rate with a 61.65% average reference line.
4. **Abandoned Value by Product** — horizontal bar, Product Name vs
   Abandoned Value. QuantumMind Systems alone is $5,066,000
   (78.23% of all abandoned value).
5. **Cart Status Split** — completed 259 / partial 118 / abandoned 423.

## Filters

Category, Product Name, Cart Date (range), Cart Status — applied to
all worksheets.

## Key insights

- High-ticket items drive abandonment: the three most expensive
  products (QuantumMind $149,000, NeuraX $12,000, ThunderCore $9,500)
  all abandon above 69%.
- Semiconductors convert best (52.14%); FlashCore DRAM is the only
  product converting above 50% (56.52%).
- Only 12.85% of total cart value becomes revenue, because abandoned
  value is concentrated in a few very expensive items.

## Final layout (matched to past CLV project format)

- Title zone: "Cart Abandonment Dashboard", bold red (#e15759), Benton Sans
- 2x2 chart grid: Abandonment by Product | Daily Trend /
  Abandonment by Category | Abandoned Value by Product
- Filter column on the right: Category, Cart Date
- KPI sheets (separate tabs, same file): KPI - Cart Abandonment Rate,
  KPI - Item Abandonment Rate, KPI - Conversion Rate, KPI - Revenue,
  KPI - Abandoned Value, KPI - Average Order Value
