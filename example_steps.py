"""The steps of the example pipeline (pipeline.yaml): a small daily sales reporting chain.

Each function is an ordinary Python function. The orchestrator calls it with the 'params' from the
YAML, plus a 'context' that knows the task's declared input and output files. A step that fails
simply raises an exception; whatever it returns is shown as a one-line result in the run tree.

    extract_orders      combine the monthly order extracts into one staging file
    extract_table       copy a master file (customers, products) into staging, checking its columns
    fetch_targets       read the sales targets from a "shared drive" that is flaky (seeded failures)
    validate_orders     split orders into valid rows and rejected rows, each rejection with a reason
    transform           join orders to products and customers, compute amounts (pandas)
    load_warehouse      load the fact and dimension tables into SQLite
    build_summary_excel region-vs-target, category and month sheets plus the rejected rows
    build_top_customers top customers by revenue as CSV
    email_report        write the report e-mail (with the workbook attached) to an outbox folder

Author : Swaminathan Narayanan
Repo   : https://github.com/Swami529796/mini-pipeline-orchestrator
"""
from __future__ import annotations

import random
import sqlite3
import time
from email.message import EmailMessage

import pandas as pd

ORDER_COLUMNS = ["order_id", "order_date", "customer_id", "product_code", "qty", "unit_price_rs"]


def _require(frame: pd.DataFrame, columns: list[str], source: str) -> None:
    missing = [c for c in columns if c not in frame.columns]
    if missing:
        raise ValueError(f"{source} is missing required column(s): {', '.join(missing)} "
                         f"(found: {', '.join(frame.columns)})")


def extract_orders(context, required_columns=ORDER_COLUMNS):
    files = context.input_files("orders")
    if not files:
        raise FileNotFoundError(f"no files match {context.inputs['orders']}")
    frames = []
    for path in files:
        frame = pd.read_csv(path, dtype=str)
        _require(frame, required_columns, path.name)
        frames.append(frame.assign(source_file=path.name))
    orders = pd.concat(frames, ignore_index=True)
    orders.to_csv(context.output("orders"), index=False)
    return f"{len(orders):,} rows from {len(files)} files"


def extract_table(context, required_columns):
    frame = pd.read_csv(context.input("source"), dtype=str)
    _require(frame, required_columns, context.input("source").name)
    frame.to_csv(context.output("table"), index=False)
    return f"{len(frame):,} rows"


def fetch_targets(context, seed=7, failure_rate=0.5, latency_s=0.4):
    """Stand-in for a download from a slow, unreliable source.

    Whether an attempt fails is decided by random.Random(seed, attempt number), so the same
    attempts fail on every run: the retry behaviour is reproducible, not left to chance.
    """
    time.sleep(latency_s)
    if random.Random(f"{seed}:{context.attempt}").random() < failure_rate:
        raise ConnectionError(r"\\fileserver\finance\targets did not respond (simulated outage)")
    targets = pd.read_csv(context.input("targets"))
    _require(targets, ["region", "month", "target_rs"], "sales_targets.csv")
    targets.to_csv(context.output("targets"), index=False)
    return f"{len(targets)} region-month targets"


def validate_orders(context):
    orders = pd.read_csv(context.input("orders"), dtype=str)
    customers = set(pd.read_csv(context.input("customers"), dtype=str)["customer_id"])
    products = set(pd.read_csv(context.input("products"), dtype=str)["product_code"])

    qty = pd.to_numeric(orders["qty"], errors="coerce")
    price = pd.to_numeric(orders["unit_price_rs"], errors="coerce")
    when = pd.to_datetime(orders["order_date"], format="%Y-%m-%d", errors="coerce")
    checks = [                                     # first failing check is the reason given
        (orders["order_id"].duplicated(), "duplicate order_id (already in an earlier row)"),
        (when.isna(), "order_date is not a valid date"),
        (qty.isna() | (qty <= 0), "qty is zero, negative or not a number"),
        (price.isna() | (price <= 0), "unit_price_rs is missing or not positive"),
        (~orders["product_code"].isin(products), "product_code not in the product master"),
        (~orders["customer_id"].isin(customers), "customer_id not in the customer master"),
    ]
    reason = pd.Series("", index=orders.index)
    for failed, text in checks:
        reason = reason.mask(failed & (reason == ""), text)
    rejected = orders[reason != ""].assign(reject_reason=reason[reason != ""])
    valid = orders[reason == ""]
    valid.to_csv(context.output("valid"), index=False)
    rejected.to_csv(context.output("rejected"), index=False)
    return f"{len(valid):,} valid, {len(rejected)} rejected with a reason"


def transform(context):
    orders = pd.read_csv(context.input("orders"), parse_dates=["order_date"])
    products = pd.read_csv(context.input("products"))
    customers = pd.read_csv(context.input("customers"))
    fact = (orders.merge(products[["product_code", "category", "list_price_rs"]], on="product_code", how="left")
                  .merge(customers[["customer_id", "region"]], on="customer_id", how="left"))
    fact["amount_rs"] = (fact["qty"] * fact["unit_price_rs"]).round(2)
    fact["discount_rs"] = ((fact["list_price_rs"] - fact["unit_price_rs"]) * fact["qty"]).round(2)
    fact["month"] = fact["order_date"].dt.strftime("%Y-%m")
    fact.to_csv(context.output("fact"), index=False)
    return f"{len(fact):,} rows, Rs {fact['amount_rs'].sum():,.0f} of sales"


def load_warehouse(context):
    target = context.output("db")
    tables = {"fact_sales": context.input("fact"), "dim_customer": context.input("customers"),
              "dim_product": context.input("products")}
    with sqlite3.connect(target) as conn:
        for table, path in tables.items():
            pd.read_csv(path).to_sql(table, conn, if_exists="replace", index=False)
        conn.execute("CREATE INDEX IF NOT EXISTS ix_fact_customer ON fact_sales (customer_id)")
        rows = conn.execute("SELECT COUNT(*) FROM fact_sales").fetchone()[0]
    conn.close()
    return f"{rows:,} fact rows and 2 dimensions"


def build_summary_excel(context):
    with sqlite3.connect(context.input("db")) as conn:
        by_region_month = pd.read_sql(
            "SELECT region, month, ROUND(SUM(amount_rs), 0) AS sales_rs, COUNT(*) AS orders "
            "FROM fact_sales GROUP BY region, month", conn)
        by_category = pd.read_sql(
            "SELECT category, ROUND(SUM(amount_rs), 0) AS sales_rs, ROUND(SUM(discount_rs), 0) AS discount_rs, "
            "SUM(qty) AS units FROM fact_sales GROUP BY category ORDER BY sales_rs DESC", conn)
    conn.close()
    targets = pd.read_csv(context.input("targets"))
    vs_target = by_region_month.merge(targets, on=["region", "month"], how="left")
    vs_target["achieved_pct"] = (100 * vs_target["sales_rs"] / vs_target["target_rs"]).round(1)
    rejected = pd.read_csv(context.input("rejected"))

    with pd.ExcelWriter(context.output("excel"), engine="openpyxl") as writer:
        for sheet, frame in {"Region vs Target": vs_target, "By Category": by_category,
                             "Rejected Orders": rejected}.items():
            frame.to_excel(writer, sheet_name=sheet, index=False)
            ws = writer.sheets[sheet]
            ws.freeze_panes = "A2"
            for column in ws.columns:
                width = max(len(str(c.value or "")) for c in column[:200]) + 2
                ws.column_dimensions[column[0].column_letter].width = min(width, 50)
                for cell in column[1:]:
                    if column[0].value and str(column[0].value).endswith("_rs"):
                        cell.number_format = "#,##0"
    below = vs_target[vs_target["achieved_pct"] < 100]
    return f"3 sheets; {len(below)} of {len(vs_target)} region-months below target"


def build_top_customers(context, top_n=20):
    with sqlite3.connect(context.input("db")) as conn:
        top = pd.read_sql(
            "SELECT c.customer_id, c.customer_name, c.region, ROUND(SUM(f.amount_rs), 0) AS sales_rs, "
            "COUNT(*) AS orders FROM fact_sales f JOIN dim_customer c USING (customer_id) "
            "GROUP BY c.customer_id ORDER BY sales_rs DESC LIMIT ?", conn, params=(top_n,))
    conn.close()
    top.to_csv(context.output("csv"), index=False)
    return f"top {len(top)} customers"


def email_report(context, to, subject):
    """Build the e-mail and save it as an .eml file. Nothing is sent: there is no network step here."""
    workbook = context.input("excel")
    top = pd.read_csv(context.input("top_customers"))
    message = EmailMessage()
    message["From"] = "reporting@example.com"
    message["To"] = to
    message["Subject"] = subject
    message.set_content(
        "Good morning,\n\nThe daily sales summary is attached.\n"
        f"Largest customer this period: {top.iloc[0]['customer_name']} (Rs {top.iloc[0]['sales_rs']:,.0f}).\n\n"
        "Reporting team\n")
    message.add_attachment(workbook.read_bytes(), maintype="application",
                           subtype="vnd.openxmlformats-officedocument.spreadsheetml.sheet", filename=workbook.name)
    context.output("eml").write_bytes(bytes(message))
    return f"saved for {to} (not sent)"
