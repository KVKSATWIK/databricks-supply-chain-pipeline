# Databricks notebook source
# MAGIC %md
# MAGIC # 06. Incremental ingestion and safe batch replay
# MAGIC The published supply-chain pipeline reloads the full CSV on each run. This lab
# MAGIC uses four synthetic order items to test a different approach: load only new files
# MAGIC and verify that a retry doesn't double-count sales.
# MAGIC
# MAGIC **Run:** Attach Python serverless compute and select **Run all**. Change
# MAGIC `CATALOG` and `SCHEMA` below only if needed. Use a Unity Catalog schema
# MAGIC where you can create a managed volume and a Delta table.
# MAGIC
# MAGIC Each full run creates one new test volume and one new test table. It does not
# MAGIC read the original DataCo CSV or modify the existing Bronze, Silver, Gold,
# MAGIC dashboard, or Lakeflow job. The CSV files contain only synthetic data.

# COMMAND ----------

import re
from decimal import Decimal
from uuid import uuid4

CATALOG = "workspace"
SCHEMA = "default"

for name in (CATALOG, SCHEMA):
    if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name) is None:
        raise ValueError("Use a simple Unity Catalog catalog and schema name.")

run_id = uuid4().hex[:12]
volume_name = f"inc_lab_files_{run_id}"
table_name = f"inc_lab_items_{run_id}"
volume = f"{CATALOG}.{SCHEMA}.{volume_name}"
table = f"{CATALOG}.{SCHEMA}.{table_name}"
landing_path = f"/Volumes/{CATALOG}/{SCHEMA}/{volume_name}/incoming"

# No IF NOT EXISTS: an unexpected name collision must fail, not reuse old data.
spark.sql(f"CREATE VOLUME {volume}")
spark.sql(f"""
    CREATE TABLE {table} (
        order_item_id BIGINT NOT NULL,
        order_id BIGINT NOT NULL,
        sales_amount DECIMAL(12, 2) NOT NULL
    ) USING DELTA
""")
dbutils.fs.mkdirs(landing_path)

print(f"Test volume: {volume}")
print(f"Test table:  {table}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Load the first two deliveries
# MAGIC Treat each CSV as an immutable delivery: give each new batch its own file name.
# MAGIC `COPY INTO` checks the same landing folder each time and skips files already
# MAGIC loaded into this target table.

# COMMAND ----------

header = "order_item_id,order_id,sales_amount\n"
batch_01 = "101,5001,80.00\n102,5001,45.50\n"
batch_02 = "103,5002,120.25\n104,5003,40.00\n"


def deliver_file(filename, csv_rows):
    path = f"{landing_path}/{filename}"
    if not dbutils.fs.put(path, header + csv_rows, False):
        raise RuntimeError(f"Couldn't write the test file: {path}")


def load_incoming():
    # Collect the command result before reading the target.
    return spark.sql(f"""
        COPY INTO {table}
        FROM (
            SELECT CAST(order_item_id AS BIGINT) AS order_item_id,
                   CAST(order_id AS BIGINT) AS order_id,
                   CAST(sales_amount AS DECIMAL(12, 2)) AS sales_amount
            FROM '{landing_path}/'
        )
        FILEFORMAT = CSV
        FORMAT_OPTIONS ('header' = 'true')
    """).collect()


def snapshot():
    rows = spark.sql(f"""
        SELECT order_item_id, order_id, sales_amount
        FROM {table}
        ORDER BY order_item_id
    """).collect()
    metrics = spark.sql(f"""
        SELECT COUNT(*) AS item_count,
               COUNT(DISTINCT order_item_id) AS unique_item_count,
               SUM(sales_amount) AS sales_total
        FROM {table}
    """).collect()[0]
    return [tuple(row) for row in rows], tuple(metrics)


def check(label, actual, expected_rows, expected_total):
    rows, metrics = actual
    expected_metrics = (
        len(expected_rows), len(expected_rows), Decimal(expected_total)
    )
    assert rows == expected_rows, f"{label}: unexpected rows {rows!r}"
    assert metrics == expected_metrics, f"{label}: unexpected metrics {metrics!r}"
    print(f"{label}: {metrics[0]} items, {metrics[1]} unique, sales {metrics[2]:.2f}")


expected_01 = [
    (101, 5001, Decimal("80.00")),
    (102, 5001, Decimal("45.50")),
]
expected_02 = expected_01 + [
    (103, 5002, Decimal("120.25")),
    (104, 5003, Decimal("40.00")),
]

deliver_file("batch_01.csv", batch_01)
load_incoming()
check("Batch 1", snapshot(), expected_01, "125.50")

# Batch 1 stays in the folder. Only batch 2 should contribute new rows.
deliver_file("batch_02.csv", batch_02)
load_incoming()
before_retry = snapshot()
check("Batch 2", before_retry, expected_02, "285.75")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Simulate a retry after the write succeeded
# MAGIC Run the exact same load again, against the same folder and table. Both input
# MAGIC files remain in place. The rows and the sales total must not change.

# COMMAND ----------

load_incoming()
after_retry = snapshot()
check("Retry", after_retry, expected_02, "285.75")
assert after_retry == before_retry, "Retry changed the target."
print("PASS: no added or changed rows, no duplicate IDs, and no double-counted sales.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## What this proves
# MAGIC - Batch 1: **2 items / 125.50**. Batch 2: **4 items / 285.75**.
# MAGIC   Retry: **still 4 items / 285.75**.
# MAGIC - This tests retries at the **file level**, on one Delta target. It does not
# MAGIC   deduplicate an order item resent under a different filename or apply
# MAGIC   corrections. For that, use a separate record-level test keyed on
# MAGIC   `order_item_id`, not `order_id` (one order can contain multiple items).
# MAGIC - To clean up, use Catalog Explorer to delete only the lab table and volume
# MAGIC   printed in the setup cell. No cleanup runs automatically.
# MAGIC
# MAGIC [Azure Databricks COPY INTO reference](https://learn.microsoft.com/en-us/azure/databricks/sql/language-manual/delta-copy-into)
