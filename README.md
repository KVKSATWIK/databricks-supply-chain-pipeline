# Databricks Supply Chain Analytics Pipeline

An end-to-end automated Data Engineering project built using Databricks, Apache Spark, PySpark, Delta Lake and SQL. The project implements Medallion Architecture to transform raw supply chain data into curated, analytics-ready datasets through an orchestrated full-refresh batch processing pipeline.

## Project Overview

This project demonstrates the complete Data Engineering lifecycle, from raw data ingestion and transformation to business analytics, visualization and pipeline automation.

The pipeline processes **180,519 supply chain order-item records** and generates business insights related to sales performance, shipping efficiency, delivery delays, product categories and order distribution.

## Architecture

![Project Architecture](architecture/supply_chain_architecture.png)

The project follows a three-layer Medallion Architecture within the Databricks Lakehouse environment.

## Technology Stack

| Technology | Purpose |
|---|---|
| Databricks | Unified Data Engineering platform |
| Apache Spark | Distributed data processing |
| PySpark | Data ingestion and transformation |
| Python | Pipeline development |
| Delta Lake | Persistent table storage and versioning |
| Unity Catalog | Data storage and governance |
| SQL | Business analytics and data validation |
| Lakeflow Jobs | Pipeline orchestration and scheduling |
| Serverless Compute | Managed compute execution |
| Databricks Dashboards | Business intelligence and visualization |

## Dataset

**Dataset:** DataCo Supply Chain Dataset

- Source format: CSV
- Total records: 180,519
- Original columns: 53
- Sensitive columns removed: 5
- Unique orders: 65,752
- Total units sold: 384,079

The dataset contains information related to customer orders, products, sales, shipping operations, delivery performance and geographical markets.

The raw dataset is not included in this repository to avoid exposing sensitive customer information.

## Medallion Architecture

### Bronze Layer — Data Ingestion

- Ingested raw CSV data from Unity Catalog Volumes.
- Inspected dataset schema and data types.
- Performed missing-value and duplicate-record analysis.
- Removed unnecessary sensitive customer information.
- Standardized column names using snake_case.
- Persisted the processed data as a Delta table.
- Validated source-to-target row counts.

**Output:** `bronze_supply_chain`

### Silver Layer — Data Transformation

- Read data from the Bronze Delta table.
- Converted order and shipping dates into timestamps.
- Calculated actual shipping duration.
- Validated missing dates and negative shipping durations.
- Created shipping duration quality flags.
- Preserved record counts across transformation stages.

**Output:** `silver_supply_chain`

### Gold Layer — Business Aggregations

Created five analytics-ready Delta tables.

| Gold Table | Purpose |
|---|---|
| `gold_delivery_performance` | Actual and scheduled shipping performance |
| `gold_shipping_summary` | Shipping efficiency and late delivery rates |
| `gold_category_sales` | Category-level sales and units sold |
| `gold_monthly_sales` | Monthly sales and order trends |
| `gold_order_status` | Unique order distribution by status |

## Pipeline Orchestration and Automation

The pipeline is orchestrated using **Databricks Lakeflow Jobs**, with sequential task dependencies.

![Pipeline Workflow](screenshot/pipeline_workflow.png)

### Execution Order

1. Environment Check
2. Bronze Ingestion
3. Silver Transformations
4. Gold Aggregations
5. SQL Analytics

### Automation Features

- Sequential task dependency management
- Serverless notebook execution
- Retry configuration
- Task duration monitoring
- Failure handling through task dependencies
- Manual and scheduled trigger configuration
- Full-refresh batch processing
- Delta table version tracking

The pipeline reprocesses the source dataset and refreshes the Bronze, Silver and Gold tables during execution.

## Successful Pipeline Execution

![Successful Pipeline Execution](screenshot/Job_runs.png)

The automated workflow was successfully executed and verified across all five notebook tasks.

## Data Quality and Validation

Multiple validation techniques were implemented throughout the pipeline.

| Validation | Result |
|---|---|
| Source record count | 180,519 |
| Bronze record count | 180,519 |
| Silver record count | 180,519 |
| Duplicate source records | 0 |
| Shipping before order date | 0 |
| Negative shipping durations | 0 |
| Missing shipping durations | 0 |
| Units reconciliation difference | 0 |
| Category sales reconciliation difference | -0.02 |

The small sales reconciliation difference is consistent with rounding at different aggregation levels.

### End-to-End Testing

- Sequential notebook execution testing
- Fresh pipeline execution using an isolated test schema
- Schema and record-level comparisons
- Bidirectional data comparison using `EXCEPT ALL`
- Automated workflow execution testing
- Full-refresh verification using Delta table history
- Obsolete schema column correction

All seven recreated tables were verified against their original counterparts. An obsolete, entirely null profit column was identified and subsequently removed from the original category sales table.

## Business Analytics and Dashboard

An interactive Databricks dashboard was developed to visualize business performance using curated pipeline datasets.

![Supply Chain Analytics Dashboard](screenshot/analytics_dashboard.png)

### Key Performance Indicators

| Metric | Value |
|---|---:|
| Total Sales | 36.78M |
| Total Units Sold | 384,079 |
| Unique Orders | 65,752 |
| Order-Item Records | 180,519 |

### Key Business Insights

- First Class shipping recorded a late delivery rate of approximately 95.32%.
- Second Class shipping recorded a late delivery rate of approximately 76.63%.
- Standard Class shipping recorded a comparatively lower late delivery rate of 38.07%.
- Fishing was the highest-performing product category by total sales.
- Standard Class accounted for the largest shipping volume by order-item records.

The dashboard also explores monthly sales trends, regional sales, customer segmentation, product performance and order status distribution.

## Repository Structure

```text
databricks-supply-chain-pipeline/
│
├── architecture/
│   └── supply_chain_architecture.png
│
├── notebooks/
│   ├── 01_environment_setup.py
│   ├── 02_bronze_ingestion.py
│   ├── 03_silver_transformations.py
│   ├── 04_gold_aggregations.py
│   ├── 05_sql_analytics.sql
│   └── 06_incremental_ingestion_replay.py  # Standalone lab
│
├── screenshot/
│   ├── analytics_dashboard.png
│   ├── pipeline_workflow.png
│   └── Job_runs.png
│
├── .gitignore
└── README.md
```

## How to Reproduce the Project

1. Create a Databricks workspace with Serverless compute.
2. Create a Unity Catalog Volume for raw data storage.
3. Obtain and upload the DataCo Supply Chain Dataset.
4. Import the five pipeline notebook source files (01 through 05).
5. Configure dataset paths and table references for your workspace.
6. Execute the notebooks in their numerical order.
7. Create a Lakeflow Job and configure sequential task dependencies.
8. Run the automated pipeline and verify the validation results.
9. Create a dashboard using the curated Silver and Gold tables.

## Incremental Ingestion and Replay Test

The [standalone replay notebook](notebooks/06_incremental_ingestion_replay.py) uses Databricks `COPY INTO` to load two synthetic CSV deliveries into a separate Delta table. The second run loads only the new file. A third run retries the same load with both files still in the landing folder.

| Run | Order items | Unique item IDs | Sales total |
| --- | ---: | ---: | ---: |
| First delivery | 2 | 2 | 125.50 |
| Second delivery | 4 | 4 | 285.75 |
| Retry, no new files | 4 | 4 | 285.75 |

The test passed in Databricks: the retry changed neither the rows nor the sales total. This verifies file-level replay safety, not deduplication of the same order item across different filenames.

To reproduce the test, import the notebook separately and select **Run all** on Python serverless compute. Use a Unity Catalog schema where you can create a managed volume and Delta table. The notebook generates its own test data. The scheduled Lakeflow job still runs the original five-notebook full-refresh pipeline.

## Future Enhancements

- Integrate incremental ingestion and processing into the scheduled pipeline
- Parameterized notebook execution
- File arrival-based pipeline triggers
- Automated data-quality monitoring
- CI/CD integration
- Integration with external cloud storage

## Project Outcome

Successfully developed an end-to-end, reproducible and orchestrated batch Data Engineering pipeline that transforms raw supply chain data into analytics-ready datasets using the Databricks Lakehouse platform.
