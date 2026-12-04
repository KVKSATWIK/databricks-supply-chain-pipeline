-- Databricks notebook source
-- MAGIC %md
-- MAGIC
-- MAGIC # SQL Analytics - Supply Chain Analytics
-- MAGIC
-- MAGIC ## 1. Overview
-- MAGIC
-- MAGIC This notebook uses SQL to analyze the Gold and Silver
-- MAGIC layers and generate actionable business insights.
-- MAGIC
-- MAGIC ### Objectives
-- MAGIC - Analyze sales performance.
-- MAGIC - Evaluate shipping and delivery efficiency.
-- MAGIC - Analyze order status distribution.
-- MAGIC - Perform data quality checks.
-- MAGIC - Reconcile metrics across pipeline layers.
-- MAGIC - Support dashboard visualizations.
-- MAGIC

-- COMMAND ----------

SHOW TABLES IN workspace.default;

-- COMMAND ----------

SELECT * FROM workspace.default.gold_monthly_sales ORDER BY order_month;

-- COMMAND ----------

SELECT
    shipping_mode,
    total_rows,
    late_delivery_rows,
    ROUND(late_delivery_percentage, 2) AS late_delivery_percentage,
    ROUND(avg_actual_shipping_days, 2) AS avg_shipping_days
FROM workspace.default.gold_shipping_summary
ORDER BY late_delivery_percentage DESC;

-- COMMAND ----------

SELECT
    category_name,
    units_sold,
    ROUND(total_sales, 2) AS total_sales,
    ROUND(avg_product_price, 2) AS avg_product_price
FROM workspace.default.gold_category_sales
ORDER BY total_sales DESC
LIMIT 10;

-- COMMAND ----------

SELECT 'Bronze' AS layer, COUNT(*) AS row_count
FROM workspace.default.bronze_supply_chain

UNION ALL

SELECT 'Silver', COUNT(*)
FROM workspace.default.silver_supply_chain

UNION ALL

SELECT 'Gold - Delivery Performance', SUM(order_item_rows)
FROM workspace.default.gold_delivery_performance

UNION ALL

SELECT 'Gold - Shipping Summary', SUM(total_rows)
FROM workspace.default.gold_shipping_summary

UNION ALL

SELECT 'Gold - Category Sales', SUM(order_item_rows)
FROM workspace.default.gold_category_sales

UNION ALL

SELECT 'Gold - Monthly Sales', SUM(order_item_rows)
FROM workspace.default.gold_monthly_sales;

-- COMMAND ----------

WITH silver_totals AS (
    SELECT
        ROUND(SUM(sales), 2) AS silver_total_sales,
        SUM(order_item_quantity) AS silver_units_sold
    FROM workspace.default.silver_supply_chain
),
gold_totals AS (
    SELECT
        ROUND(SUM(total_sales), 2) AS gold_total_sales,
        SUM(units_sold) AS gold_units_sold
    FROM workspace.default.gold_category_sales
)
SELECT
    silver_total_sales,
    gold_total_sales,
    silver_units_sold,
    gold_units_sold,
    ROUND(gold_total_sales - silver_total_sales, 2)
        AS sales_difference,
    gold_units_sold - silver_units_sold
        AS units_difference
FROM silver_totals
CROSS JOIN gold_totals;

-- COMMAND ----------

SELECT
    SUM(CASE
        WHEN order_item_quantity IS NULL
          OR order_item_quantity <= 0
        THEN 1 ELSE 0
    END) AS invalid_quantity_rows,

    SUM(CASE
        WHEN product_price IS NULL
          OR product_price < 0
        THEN 1 ELSE 0
    END) AS invalid_price_rows,

    SUM(CASE
        WHEN sales IS NULL
          OR sales < 0
        THEN 1 ELSE 0
    END) AS invalid_sales_rows,

    SUM(CASE
        WHEN actual_shipping_days IS NULL
          OR actual_shipping_days < 0
        THEN 1 ELSE 0
    END) AS invalid_shipping_duration_rows,

    SUM(CASE
        WHEN order_date IS NULL
          OR shipping_date IS NULL
        THEN 1 ELSE 0
    END) AS missing_or_invalid_date_rows

FROM workspace.default.silver_supply_chain;

-- COMMAND ----------

SELECT
    shipping_duration_status,
    COUNT(*) AS row_count
FROM workspace.default.silver_supply_chain
GROUP BY shipping_duration_status;

-- COMMAND ----------

SELECT
    DATE_FORMAT(order_month, 'yyyy-MM') AS month,
    order_item_rows,
    unique_orders,
    units_sold,
    ROUND(total_sales, 2) AS total_sales,
    ROUND(total_sales / NULLIF(unique_orders, 0), 2)
        AS sales_per_order
FROM workspace.default.gold_monthly_sales
ORDER BY order_month;

-- COMMAND ----------

SELECT
    order_status AS orderStatus,
    total_orders AS totalOrders
FROM workspace.default.gold_order_status
ORDER BY total_orders DESC;

-- COMMAND ----------

