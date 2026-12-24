# Tableau Calculated Fields

Connect Tableau to `data/processed/cart_data_clean.csv`
(or to the SQL table `cart_items_clean`), then create these fields.

| Field name | Formula |
|---|---|
| Abandoned Items | `SUM([Abandoned])` |
| Purchased Items | `SUM([Purchased])` |
| Item Abandonment Rate | `SUM([Abandoned]) / COUNT([Cart Id])` |
| Conversion Rate | `SUM([Purchased]) / COUNT([Cart Id])` |
| Total Carts | `COUNTD([Cart Id])` |
| Completed Carts | `COUNTD(IF [Cart Status] = "completed" THEN [Cart Id] END)` |
| Cart Abandonment Rate | `1 - [Completed Carts] / [Total Carts]` |
| Revenue | `SUM([Revenue])` |
| Abandoned Value | `SUM([Abandoned Value])` |
| Revenue Capture Rate | `SUM([Revenue]) / SUM([Line Value])` |
| Average Order Value | `SUM(IF [Cart Status] = "completed" THEN [Revenue] END) / [Completed Carts]` |

Format the rate fields as Percentage with 2 decimals, and the value
fields as Currency (USD, 0 decimals).
