# Databricks notebook source
# MAGIC %md
# MAGIC # Silver Layer - Data Transformation
# MAGIC
# MAGIC ## 1. Overview
# MAGIC The Silver layer transforms Bronze data into a cleaned,
# MAGIC validated and structured dataset for downstream analytics.
# MAGIC
# MAGIC ### Objectives
# MAGIC - Read data from the Bronze Delta table.
# MAGIC - Convert date columns into timestamps.
# MAGIC - Calculate actual shipping duration.
# MAGIC - Validate shipping dates and durations.
# MAGIC - Add data quality flags.
# MAGIC - Store transformed data as a Silver Delta table.

# COMMAND ----------

## 2. Library Imports
from pyspark.sql import functions as F

# COMMAND ----------

## 3. Read Bronze Table
bronze_table = "workspace.default.bronze_supply_chain"

bronze_df = spark.table(bronze_table)

print("Total Rows:", bronze_df.count())
print("Total Columns:", len(bronze_df.columns))

bronze_df.printSchema()

# COMMAND ----------

## 4. Date Column Inspection
bronze_df.select(
    "order_date_dateorders",
    "shipping_date_dateorders"
).show(10, truncate=False)

bronze_df.select(
    "order_date_dateorders",
    "shipping_date_dateorders"
).printSchema()

# COMMAND ----------

## 5. Timestamp Conversion
silver_df = (
    bronze_df
    .withColumn(
        "order_date",
        F.to_timestamp("order_date_dateorders", "M/d/yyyy H:mm")
    )
    .withColumn(
        "shipping_date",
        F.to_timestamp("shipping_date_dateorders", "M/d/yyyy H:mm")
    )
    .drop(
        "order_date_dateorders",
        "shipping_date_dateorders"
    )
)

silver_df.select(
    "order_date",
    "shipping_date"
).show(10, truncate=False)

# COMMAND ----------

## 6. Missing Date Validation
silver_df.select(
    F.sum(
        F.when(F.col("order_date").isNull(), 1).otherwise(0)
    ).alias("missing_order_dates"),

    F.sum(
        F.when(F.col("shipping_date").isNull(), 1).otherwise(0)
    ).alias("missing_shipping_dates")
).show()

# COMMAND ----------

## 7. Actual Shipping Duration Calculation
checked_df = silver_df.withColumn(
    "actual_shipping_days",
    F.datediff(
        F.to_date("shipping_date"),
        F.to_date("order_date")
    )
)

# COMMAND ----------

## 8. Shipping Duration Validation
checked_df.select(
    F.count("*").alias("total_rows"),

    F.sum(
        F.when(
            F.col("shipping_date") < F.col("order_date"), 1
        ).otherwise(0)
    ).alias("shipping_before_order"),

    F.sum(
        F.when(
            F.col("actual_shipping_days") < 0, 1
        ).otherwise(0)
    ).alias("negative_shipping_days"),

    F.sum(
        F.when(
            F.col("actual_shipping_days").isNull(), 1
        ).otherwise(0)
    ).alias("missing_shipping_duration")
).show()

# COMMAND ----------

## 9. Data Quality Flag
silver_candidate_df = checked_df.withColumn(
    "shipping_duration_status",
    F.when(
        F.col("actual_shipping_days") < 0,
        "invalid"
    ).otherwise("valid")
)

# COMMAND ----------

## 10. Silver Delta Table Creation
silver_table = "workspace.default.silver_supply_chain"

assert silver_candidate_df.count() == bronze_df.count(), \
    "Row count mismatch!"

(
    silver_candidate_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(silver_table)
)

print("Silver Delta table refreshed successfully!")

# COMMAND ----------

## 11. Silver Table Validation
silver_df = spark.table(silver_table)

print("Silver Rows:", silver_df.count())
print("Silver Columns:", len(silver_df.columns))

display(
    silver_df.select(
        "order_date",
        "shipping_date",
        "actual_shipping_days",
        "shipping_duration_status"
    ).limit(10)
)

# COMMAND ----------

## 12. Final Data Validation
bronze_count = bronze_df.count()
candidate_count = silver_candidate_df.count()
silver_count = silver_df.count()

print("Bronze Records:", bronze_count)
print("Silver Records:", silver_count)

assert bronze_count == candidate_count == silver_count, \
    "Row count mismatch!"

print("Row count validation passed!")
print("Silver Layer Completed Successfully!")