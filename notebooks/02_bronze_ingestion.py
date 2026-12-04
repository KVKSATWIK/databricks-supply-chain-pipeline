# Databricks notebook source
# MAGIC %md
# MAGIC #Bronze Layer - Raw Data Ingestion
# MAGIC
# MAGIC ## 1. Overview
# MAGIC
# MAGIC The Bronze layer represents the initial stage of the Medallion Architecture.
# MAGIC
# MAGIC In this stage, raw supply chain data is ingested into Databricks with minimal transformations while preserving the original data structure.
# MAGIC
# MAGIC ### Objectives
# MAGIC - Access the raw dataset from Databricks Volumes.
# MAGIC - Load the CSV file using PySpark.
# MAGIC - Inspect the dataset schema and records.
# MAGIC - Store the ingested data as a Delta table.
# MAGIC - Validate the Bronze table.

# COMMAND ----------

##2. Library Imports

# COMMAND ----------

import re
from pyspark.sql import functions as F

# COMMAND ----------

dataset_path = "/Volumes/workspace/default/raw_data/DataCoSupplyChainDataset.csv"

# COMMAND ----------

## 3. Read Raw Dataset
raw_df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .option("mode", "PERMISSIVE")
    .csv(dataset_path)
)

print("Dataset loaded successfully!")
print("Total columns:", len(raw_df.columns))

# COMMAND ----------

## 4. Initial Data Inspection
print("Total Rows:", raw_df.count())

print("Total Columns:", len(raw_df.columns))

print("Dataset Schema:")
raw_df.printSchema()

display(
    raw_df.select(
        "Delivery Status",
        "Late_delivery_risk",
        "Days for shipping (real)",
        "Days for shipment (scheduled)"
    ).limit(10)
)

# COMMAND ----------

## 5. Missing Value Analysis
missing_counts = raw_df.select([
    F.sum(
        F.when(
            F.col(c).isNull() |
            (F.trim(F.col(c).cast("string")) == ""),
            1
        ).otherwise(0)
    ).alias(c)
    for c in raw_df.columns
])

display(missing_counts)

# COMMAND ----------

## 6. Duplicate Record Check
total_records = raw_df.count()
distinct_records = raw_df.distinct().count()

print("Total Records:", total_records)
print("Distinct Records:", distinct_records)
print("Duplicate Records:", total_records - distinct_records)

# COMMAND ----------

## 7. Sensitive Column Removal
sensitive_columns = [
    "Customer Email",
    "Customer Fname",
    "Customer Lname",
    "Customer Password",
    "Customer Street"
]

bronze_candidate_df = raw_df.drop(*sensitive_columns)

print("Original Columns:", len(raw_df.columns))
print("Remaining Columns:", len(bronze_candidate_df.columns))
print("Removed Columns:", len(raw_df.columns) - len(bronze_candidate_df.columns))

# COMMAND ----------

## 8. Column Name Standardization

def clean_column_name(name):
    name = name.strip().lower()
    name = re.sub(r"[^a-z0-9]+", "_", name)
    return name.strip("_")

bronze_candidate_df = bronze_candidate_df.toDF(
    *[clean_column_name(c) for c in bronze_candidate_df.columns]
)

bronze_candidate_df.printSchema()


# COMMAND ----------

## 9. Bronze Delta Table Creation
bronze_table = "workspace.default.bronze_supply_chain"

assert bronze_candidate_df.count() > 0, "Source dataset is empty!"

(
    bronze_candidate_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(bronze_table)
)

print("Bronze Delta table refreshed successfully!")

# COMMAND ----------

## 10. Bronze Table Validation
bronze_df = spark.table(bronze_table)

print("Bronze Table Records:", bronze_df.count())
print("Bronze Table Columns:", len(bronze_df.columns))

bronze_df.printSchema()

display(
    bronze_df.select(
        "delivery_status",
        "late_delivery_risk",
        "days_for_shipping_real"
    ).limit(10)
)

# COMMAND ----------

## 11. Data Validation
source_count = raw_df.count()
candidate_count = bronze_candidate_df.count()
bronze_count = bronze_df.count()

assert source_count == candidate_count == bronze_count, \
    "Row count mismatch!"

print("Row count validation passed!")

# COMMAND ----------

## 12. Bronze Layer Summary
source_count = raw_df.count()
bronze_count = bronze_df.count()

print("========== BRONZE LAYER SUMMARY ==========")
print("Source: DataCoSupplyChainDataset.csv")
print("Target: bronze_supply_chain")
print("Source Records:", source_count)
print("Bronze Records:", bronze_count)
print("Total Columns:", len(bronze_df.columns))
print("Storage Format: Delta")
print("Row Count Match:", source_count == bronze_count)

assert source_count == bronze_count, "Row count mismatch!"

print("Status: Bronze Layer Validation Completed")