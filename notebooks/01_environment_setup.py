# Databricks notebook source
# Supply Chain Analytics Lakehouse

# COMMAND ----------

## 1. Project Overview

# COMMAND ----------

## 2. Environment Configuration

# COMMAND ----------

import sys

print("Python Version:", sys.version)
print("Python Executable:", sys.executable)

print("Spark Version:", spark.version)

# COMMAND ----------


import pandas as pd
import numpy as np

print("Pandas Version:", pd.__version__)
print("NumPy Version:", np.__version__)
print("Environment checks completed successfully!")


# COMMAND ----------

## 3. Library Imports

# COMMAND ----------


import os
import sys

import pandas as pd
import numpy as np

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *


# COMMAND ----------

## 4. Spark Session Initialization

# COMMAND ----------

spark = SparkSession.builder.getOrCreate()

print("Spark Session initialized successfully!")
print("Spark Version:", spark.version)

# COMMAND ----------

## 5. Dataset Paths and Configuration

# COMMAND ----------

# Display available Databricks volumes
display(dbutils.fs.ls("/Volumes/workspace/default/raw_data"))

# COMMAND ----------

## 6. Environment Verification

# COMMAND ----------


print("Python:", sys.version.split()[0])
print("Spark:", spark.version)
print("Pandas:", pd.__version__)
print("NumPy:", np.__version__)

print("Environment setup completed successfully!")


# COMMAND ----------

