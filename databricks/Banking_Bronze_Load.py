# Databricks notebook source
storage_path = "****************"
print(storage_path)

# COMMAND ----------

storage_account = "***********"

spark.conf.set(
    f" fs.azure.account.key.{storage_account}.dfs.core.windows.net",
    "*****"
)

# COMMAND ----------

display(dbutils.fs.ls(storage_path))

# COMMAND ----------

run_path = "***************"

display(dbutils.fs.ls(run_path))

# COMMAND ----------

import json
from pyspark.sql.functions import *

# COMMAND ----------

dbutils.widgets.text('batch_id', '')
dbutils.widgets.text('batch_info', '[]')
dbutils.widgets.text('container', 'landing')

# COMMAND ----------

dbutils.widgets.getAll()

# COMMAND ----------

dbutils.widgets.text(
    'container',
    'container'
)

dbutils.widgets.text(
    'batch_id',
    'be1f2564-d99b-419a-a20f-e40872991db5'
)

# COMMAND ----------

batch_id = dbutils.widgets.get('batch_id')

batch_info = json.loads(
    dbutils.widgets.get('batch_info')
)

container = dbutils.widgets.get('container')

# COMMAND ----------

dbutils.widgets.removeAll()

dbutils.widgets.text(
    'batch_id',
    'be1f2564-d99b-419a-a20f-e40872991db5'
)

dbutils.widgets.text(
    'batch_info',
    '[]'
)

dbutils.widgets.text(
    'container',
    'container'
)

# COMMAND ----------

print(dbutils.widgets.getAll())

# COMMAND ----------

container = "container"
batch_id = "be1f2564-d99b-419a-a20f-e40872991db5"

print(container)
print(batch_id)

# COMMAND ----------

# DBTITLE 1,Define source and bronze paths
storage_account = "stbankingmonitoring2026"

source_root = (
    f"abfss://{container}@{storage_account}.dfs.core.windows.net/"
    f"landing/sql/{batch_id}"
)
bronze_root = f"abfss://{container}@{storage_account}.dfs.core.windows.net/bronze"

print(source_root)

# COMMAND ----------

branches_path = f"{source_root}/branches"

branches_df = spark.read.parquet(branches_path)

display(branches_df)

# COMMAND ----------

branches_path = f"{source_root}/branches"
print(branches_path)

# COMMAND ----------

from pyspark.sql.functions import (
    lit,
    col,
    current_timestamp
)

# COMMAND ----------

branches_df = spark.read.parquet(branches_path)

bronze_df = branches_df.select(
    "*",
    lit(batch_id).alias("batch_id"),
    col("_metadata.file_path").alias("source"),
    current_timestamp().alias("ingestion_time")
)

display(bronze_df)

# COMMAND ----------

display(bronze_df)

# COMMAND ----------

spark.sql("""
CREATE SCHEMA IF NOT EXISTS bronze
""")

# COMMAND ----------

display(spark.sql("SELECT * FROM bronze.branches"))

# COMMAND ----------

table_names = [
    "customers",
    "accounts",
    "kyc_history",
    "business_calendar",
    "transactions"
]

print(table_names)

# COMMAND ----------

for table_name in table_names:

    # 1. Create the source path
    table_path = f"{source_root}/{table_name}"

    # 2. Read Parquet data
    df = spark.read.parquet(table_path)

    # 3. Add metadata columns
    bronze_df = df.select(
        "*",
        lit(batch_id).alias("batch_id"),
        col("_metadata.file_path").alias("source"),
        current_timestamp().alias("ingestion_time")
    )

    # 4. Create the target table name
    target = f"bronze.{table_name}"

    # 5. Save as Delta table
    bronze_df.write \
        .format("delta") \
        .mode("append") \
        .saveAsTable(target)

    print(f"Loaded: {target}")

# COMMAND ----------

for table_name in [
    "branches",
    "customers",
    "accounts",
    "kyc_history",
    "business_calendar",
    "transactions"
]:
    print(f"\nTable: bronze.{table_name}")

    df = spark.table(f"bronze.{table_name}")

    print("Total records:", df.count())

# COMMAND ----------

spark.sql("DESCRIBE DETAIL bronze.branches").select(
    "location",
    "format"
).show(truncate=False)

# COMMAND ----------

for table_name in [
    "branches",
    "customers",
    "accounts",
    "kyc_history",
    "business_calendar",
    "transactions"
]:
    print(f"Checking: bronze.{table_name}")
    spark.sql(
        f"DESCRIBE DETAIL bronze.{table_name}"
    ).select("location").show(truncate=False)

# COMMAND ----------

storage_account = "stbankingmonitoring2026"
container = "container"

bronze_root = (
    f"abfss://{container}@{storage_account}.dfs.core.windows.net/"
    f"bronze"
)

print(bronze_root)

# COMMAND ----------

storage_account = "stbankingmonitoring2026"

storage_key = "*****"

spark.conf.set(
    f"fs.azure.account.key.{storage_account}.dfs.core.windows.net",
    storage_key.strip()
)

print("Storage key configured")

# COMMAND ----------

dbutils.fs.ls(
    "abfss://container@stbankingmonitoring2026.dfs.core.windows.net/"
)

# COMMAND ----------

display(
    dbutils.fs.ls(
        "abfss://container@stbankingmonitoring2026.dfs.core.windows.net/"
    )
)

# COMMAND ----------

# DBTITLE 1,Copy bronze tables to bronze_root
table_names = [
    "branches",
    "customers",
    "accounts",
    "kyc_history",
    "business_calendar",
    "transactions"
]

for table_name in table_names:

    source_table = f"bronze.{table_name}"
    target_path = f"{bronze_root}/{table_name}"

    df = spark.table(source_table)

    df.write \
        .format("delta") \
        .mode("overwrite") \
        .save(target_path)

    print(f"Successfully copied: {table_name}")

# COMMAND ----------

storage_account = "stbankingmonitoring2026"
container = "container"

bronze_root = (
    f"abfss://{container}@{storage_account}.dfs.core.windows.net/bronze"
)

print(bronze_root)

# COMMAND ----------

table_names = [
    "branches",
    "customers",
    "accounts",
    "kyc_history",
    "business_calendar",
    "transactions"
]

for table_name in table_names:

    source_table = f"bronze.{table_name}"
    target_path = f"{bronze_root}/{table_name}"

    df = spark.table(source_table)

    df.write \
        .format("delta") \
        .mode("overwrite") \
        .save(target_path)

    print(f"Successfully copied: {table_name}")

# COMMAND ----------

for table_name in table_names:

    path = f"{bronze_root}/{table_name}"

    print(f"Checking: {table_name}")

    df = spark.read.format("delta").load(path)

    print("Rows:", df.count())

# COMMAND ----------

table_names = [
    "branches",
    "customers",
    "accounts",
    "kyc_history",
    "business_calendar",
    "transactions"
]

for table_name in table_names:
    path = f"{bronze_root}/{table_name}"
    df = spark.read.format("delta").load(path)

    print(f"{table_name}: {df.count()} rows")

# COMMAND ----------

print(gold_root)

for table in gold_tables:
    print(table)