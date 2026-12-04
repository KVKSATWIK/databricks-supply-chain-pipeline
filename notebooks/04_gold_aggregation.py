# Databricks notebook source
# MAGIC %md
# MAGIC # Gold Layer - Business Aggregations
# MAGIC
# MAGIC ## 1. Overview
# MAGIC
# MAGIC The Gold layer transforms cleaned Silver data into
# MAGIC business-oriented aggregated tables for analytics,
# MAGIC reporting and dashboard visualization.
# MAGIC
# MAGIC ### Objectives
# MAGIC - Analyze delivery performance.
# MAGIC - Summarize shipping efficiency.
# MAGIC - Analyze product category sales.
# MAGIC - Calculate monthly sales trends.
# MAGIC - Analyze order status distribution.
# MAGIC - Validate aggregated data.
# MAGIC

# COMMAND ----------

## 2. Library Imports
from pyspark.sql import functions as F

# COMMAND ----------

## 3. Read Silver Table
silver_table = "workspace.default.silver_supply_chain"

silver_df = spark.table(silver_table)

print("Total Rows:", silver_df.count())
print("Total Columns:", len(silver_df.columns))

# COMMAND ----------

## 4. Delta Table Creation Function
def save_gold_table(df, table_name):
    full_table_name = f"workspace.default.{table_name}"

    assert df.count() > 0, "Aggregation is empty!"

    writer = df.write.format("delta").mode("overwrite")

    if table_name == "gold_category_sales":
        writer = writer.option("overwriteSchema", "true")

    writer.saveAsTable(full_table_name)

    print(f"{table_name} refreshed successfully!")

# COMMAND ----------

## 5. Delivery Performance
gold_delivery = (
    silver_df
    .groupBy("shipping_mode", "delivery_status")
    .agg(
        F.count("*").alias("order_item_rows"),
        F.round(
            F.avg("actual_shipping_days"), 2
        ).alias("avg_actual_shipping_days"),
        F.round(
            F.avg("days_for_shipment_scheduled"), 2
        ).alias("avg_scheduled_shipping_days")
    )
)

save_gold_table(gold_delivery, "gold_delivery_performance")

display(
    gold_delivery.orderBy("shipping_mode", "delivery_status")
)

# COMMAND ----------

## 6. Shipping Summary
gold_shipping_summary = (
    silver_df
    .groupBy("shipping_mode")
    .agg(
        F.count("*").alias("total_rows"),
        F.sum(
            F.when(
                F.col("delivery_status") == "Late delivery", 1
            ).otherwise(0)
        ).alias("late_delivery_rows"),
        F.round(
            F.avg(
                F.when(
                    F.col("delivery_status") == "Late delivery", 1.0
                ).otherwise(0.0)
            ) * 100, 2
        ).alias("late_delivery_percentage"),
        F.round(
            F.avg("actual_shipping_days"), 2
        ).alias("avg_actual_shipping_days")
    )
)

save_gold_table(gold_shipping_summary, "gold_shipping_summary")

display(
    gold_shipping_summary.orderBy(
        F.desc("late_delivery_percentage")
    )
)

# COMMAND ----------

## 7. Category Sales
gold_category_sales = (
    silver_df
    .withColumn(
        "category_name_clean",
        F.trim(F.col("category_name"))
    )
    .groupBy("category_name_clean")
    .agg(
        F.count("*").alias("order_item_rows"),
        F.sum("order_item_quantity").alias("units_sold"),
        F.round(F.sum("sales"), 2).alias("total_sales"),
        F.round(F.avg("product_price"), 2).alias("avg_product_price")
    )
    .withColumnRenamed("category_name_clean", "category_name")
)

save_gold_table(gold_category_sales, "gold_category_sales")

display(gold_category_sales.orderBy(F.desc("total_sales")))

# COMMAND ----------

## 8. Monthly Sales
gold_monthly_sales = (
    silver_df
    .withColumn(
        "order_month",
        F.date_trunc("month", F.col("order_date"))
    )
    .groupBy("order_month")
    .agg(
        F.count("*").alias("order_item_rows"),
        F.sum("order_item_quantity").alias("units_sold"),
        F.round(F.sum("sales"), 2).alias("total_sales"),
        F.countDistinct("order_id").alias("unique_orders")
    )
    .orderBy("order_month")
)

save_gold_table(gold_monthly_sales, "gold_monthly_sales")

display(gold_monthly_sales)

# COMMAND ----------

## 9. Order Status
gold_order_status = (
    silver_df
    .withColumn(
        "order_status",
        F.coalesce(F.col("order_status"), F.lit("Unknown"))
    )
    .groupBy("order_status")
    .agg(
        F.countDistinct("order_id").alias("total_orders")
    )
)

save_gold_table(gold_order_status, "gold_order_status")

display(gold_order_status.orderBy(F.desc("total_orders")))

# COMMAND ----------

## 10. Gold Table Validation
silver_count = silver_df.count()

validation_tables = {
    "gold_delivery_performance": "order_item_rows",
    "gold_shipping_summary": "total_rows",
    "gold_category_sales": "order_item_rows",
    "gold_monthly_sales": "order_item_rows"
}

for table_name, count_column in validation_tables.items():

    gold_df = spark.table(f"workspace.default.{table_name}")

    gold_count = gold_df.agg(F.sum(count_column)).first()[0]

    print(f"{table_name}: {gold_count}")

    assert gold_count == silver_count, \
        f"Row count mismatch in {table_name}"

print("Gold row count validation passed!")

# COMMAND ----------

## 11. Gold Layer Summary
display(spark.sql("SHOW TABLES IN workspace.default"))

# COMMAND ----------

