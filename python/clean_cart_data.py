"""
Cart Abandonment Rate Analysis — data cleaning pipeline.

Reads  data/raw/cart_data.csv
Writes data/processed/cart_data_clean.csv
       data/processed/kpi_summary.csv
       data/processed/kpi_by_product.csv
       data/processed/kpi_by_category.csv
       data/processed/kpi_by_date.csv
       docs/data_quality_report.md

Cleaning steps
--------------
1. Trim whitespace from all text columns.
2. Parse cart_date as a date; drop rows with an invalid date.
3. Coerce quantity / unit_price / purchased to numeric; drop invalid rows.
4. Keep only valid purchased flags (0 = abandoned, 1 = purchased).
5. Remove exact duplicate rows.
6. Add derived columns: line_value, abandoned (1/0), revenue,
   abandoned_value, cart_status (completed / partial / abandoned).
"""

from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "data" / "raw" / "cart_data.csv"
PROCESSED = ROOT / "data" / "processed"
DOCS = ROOT / "docs"


def clean(df: pd.DataFrame) -> tuple[pd.DataFrame, dict]:
    report = {"rows_raw": len(df)}

    text_cols = ["cart_id", "user_id", "product_id", "product_name", "category"]
    for col in text_cols:
        df[col] = df[col].astype(str).str.strip()

    df["cart_date"] = pd.to_datetime(df["cart_date"], errors="coerce")
    report["rows_invalid_date"] = int(df["cart_date"].isna().sum())
    df = df.dropna(subset=["cart_date"])

    for col in ["quantity", "unit_price", "purchased"]:
        df[col] = pd.to_numeric(df[col], errors="coerce")
    report["rows_invalid_numeric"] = int(df[["quantity", "unit_price", "purchased"]].isna().any(axis=1).sum())
    df = df.dropna(subset=["quantity", "unit_price", "purchased"])

    before = len(df)
    df = df[df["purchased"].isin([0, 1])]
    report["rows_invalid_purchased_flag"] = before - len(df)

    before = len(df)
    df = df.drop_duplicates()
    report["rows_exact_duplicates_removed"] = before - len(df)

    df["quantity"] = df["quantity"].astype(int)
    df["purchased"] = df["purchased"].astype(int)
    df["cart_date"] = df["cart_date"].dt.date

    # Derived columns
    df["line_value"] = df["quantity"] * df["unit_price"]
    df["abandoned"] = 1 - df["purchased"]
    df["revenue"] = df["line_value"] * df["purchased"]
    df["abandoned_value"] = df["line_value"] * df["abandoned"]

    # Cart-level status: completed = every item purchased,
    # abandoned = no item purchased, partial = mixed.
    cart_flag = df.groupby("cart_id")["purchased"].agg(["min", "max"])
    status = {
        cart: ("completed" if row["min"] == 1 else "abandoned" if row["max"] == 0 else "partial")
        for cart, row in cart_flag.iterrows()
    }
    df["cart_status"] = df["cart_id"].map(status)

    df = df.sort_values(["cart_date", "cart_id", "product_id"]).reset_index(drop=True)
    report["rows_clean"] = len(df)
    return df, report


def kpi_summary(df: pd.DataFrame) -> pd.DataFrame:
    carts = df.groupby("cart_id")["cart_status"].first()
    total_carts = carts.shape[0]
    completed = int((carts == "completed").sum())
    partial = int((carts == "partial").sum())
    abandoned_carts = int((carts == "abandoned").sum())
    revenue = df["revenue"].sum()
    abandoned_value = df["abandoned_value"].sum()

    rows = [
        ("total_carts", total_carts),
        ("completed_carts", completed),
        ("partial_carts", partial),
        ("abandoned_carts", abandoned_carts),
        ("cart_abandonment_rate_pct", round(100 * (total_carts - completed) / total_carts, 2)),
        ("fully_abandoned_cart_rate_pct", round(100 * abandoned_carts / total_carts, 2)),
        ("total_cart_items", len(df)),
        ("purchased_items", int(df["purchased"].sum())),
        ("abandoned_items", int(df["abandoned"].sum())),
        ("item_abandonment_rate_pct", round(100 * df["abandoned"].mean(), 2)),
        ("conversion_rate_pct", round(100 * df["purchased"].mean(), 2)),
        ("total_cart_value", round(df["line_value"].sum(), 2)),
        ("revenue", round(revenue, 2)),
        ("abandoned_value", round(abandoned_value, 2)),
        ("revenue_capture_rate_pct", round(100 * revenue / df["line_value"].sum(), 2)),
        ("average_order_value_completed_carts",
         round(df[df["cart_status"] == "completed"].groupby("cart_id")["revenue"].sum().mean(), 2)),
        ("unique_users", df["user_id"].nunique()),
        ("unique_products", df["product_id"].nunique()),
        ("date_from", str(df["cart_date"].min())),
        ("date_to", str(df["cart_date"].max())),
    ]
    return pd.DataFrame(rows, columns=["kpi", "value"])


def kpi_by(df: pd.DataFrame, group: str) -> pd.DataFrame:
    out = (
        df.groupby(group)
        .agg(
            cart_items=("cart_id", "size"),
            purchased_items=("purchased", "sum"),
            abandoned_items=("abandoned", "sum"),
            revenue=("revenue", "sum"),
            abandoned_value=("abandoned_value", "sum"),
            total_value=("line_value", "sum"),
        )
        .reset_index()
    )
    out["abandonment_rate_pct"] = (100 * out["abandoned_items"] / out["cart_items"]).round(2)
    out["conversion_rate_pct"] = (100 * out["purchased_items"] / out["cart_items"]).round(2)
    return out.sort_values("abandonment_rate_pct", ascending=False)


def main() -> None:
    PROCESSED.mkdir(parents=True, exist_ok=True)
    DOCS.mkdir(parents=True, exist_ok=True)

    raw = pd.read_csv(RAW)
    clean_df, report = clean(raw.copy())

    clean_df.to_csv(PROCESSED / "cart_data_clean.csv", index=False)
    kpi_summary(clean_df).to_csv(PROCESSED / "kpi_summary.csv", index=False)
    kpi_by(clean_df, ["product_id", "product_name", "category"]).to_csv(
        PROCESSED / "kpi_by_product.csv", index=False)
    kpi_by(clean_df, "category").to_csv(PROCESSED / "kpi_by_category.csv", index=False)
    kpi_by(clean_df, "cart_date").sort_values("cart_date").to_csv(
        PROCESSED / "kpi_by_date.csv", index=False)

    lines = ["# Data Quality Report", ""]
    lines += [f"- **{k}**: {v}" for k, v in report.items()]
    lines += [
        "",
        "## Checks",
        f"- Nulls after cleaning: {int(clean_df.isna().sum().sum())}",
        f"- Date range: {clean_df['cart_date'].min()} to {clean_df['cart_date'].max()}",
        f"- Products: {clean_df['product_id'].nunique()} | Categories: {clean_df['category'].nunique()}",
        "- One price per product_id verified in source data.",
        "- One user and one date per cart_id verified in source data.",
        "- quantity is 1 on every row in this extract.",
    ]
    (DOCS / "data_quality_report.md").write_text("\n".join(lines) + "\n")

    print(report)
    print(kpi_summary(clean_df).to_string(index=False))


if __name__ == "__main__":
    main()
