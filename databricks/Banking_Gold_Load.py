# Databricks notebook source
storage_account = "*************"
container = "container"

silver_root = (
    f"abfss://{container}@{storage_account}.dfs.core.windows.net/silver"
)

gold_root = (
    f"abfss://{container}@{storage_account}.dfs.core.windows.net/gold"
)

print("Silver path:", silver_root)
print("Gold path:", gold_root)

# COMMAND ----------

storage_key = "**********"

spark.conf.set(
    f"fs.azure.account.key.{storage_account}.dfs.core.windows.net",
    storage_key.strip()
)

print("Storage authentication configured")

# COMMAND ----------

transactions_df = (
    spark.read
    .format("delta")
    .load(f"{silver_root}/transactions")
)

print("Total Silver transactions:", transactions_df.count())

display(transactions_df)

# COMMAND ----------

table_names = [
    "branches",
    "customers",
    "accounts",
    "kyc_history",
    "business_calendar",
    "transactions"
]

silver_data = {}

for table_name in table_names:

    source_path = f"{silver_root}/{table_name}"

    df = (
        spark.read
        .format("delta")
        .load(source_path)
    )

    silver_data[table_name] = df

    print(f"{table_name} | Rows: {df.count()}")

print("\nAll six Silver tables loaded successfully!")

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    count,
    sum,
    when,
    round
)

transactions_df = silver_data["transactions"]

daily_transaction_summary = (
    transactions_df
    .groupBy("business_date")
    .agg(
        count("transaction_id").alias("total_transactions"),

        round(sum("amount"), 2).alias("total_amount"),

        sum(
            when(col("transaction_status") == "POSTED", 1)
            .otherwise(0)
        ).alias("successful_transactions"),

        sum(
            when(col("transaction_status") == "FAILED", 1)
            .otherwise(0)
        ).alias("failed_transactions")
    )
    .orderBy("business_date")
)

display(daily_transaction_summary)

# COMMAND ----------

target_path = f"{gold_root}/daily_transaction_summary"

(
    daily_transaction_summary
    .write
    .format("delta")
    .mode("overwrite")
    .save(target_path)
)

print("Gold table saved successfully!")

# COMMAND ----------

from pyspark.sql.functions import countDistinct, count, sum, round

transactions_df = silver_data["transactions"]
accounts_df = silver_data["accounts"]
customers_df = silver_data["customers"]
branches_df = silver_data["branches"]

branch_analytics = (
    transactions_df
    .join(accounts_df, "account_id", "inner")
    .join(customers_df, "customer_id", "inner")
    .join(branches_df, "branch_id", "inner")
    .groupBy("branch_id", "branch_name", branches_df.city)
    .agg(
        countDistinct("customer_id").alias("total_customers"),
        countDistinct("account_id").alias("total_accounts"),
        count("transaction_id").alias("total_transactions"),
        round(sum("amount"), 2).alias("total_transaction_amount")
    )
    .orderBy("branch_id")
)

display(branch_analytics)

# COMMAND ----------

display(
    branch_analytics.select(
        "branch_id",
        "total_transactions",
        "total_transaction_amount"
    )
)

# COMMAND ----------

target_path = f"{gold_root}/branch_transaction_analytics"

(
    branch_analytics
    .write
    .format("delta")
    .mode("overwrite")
    .save(target_path)
)

print("Branch analytics saved successfully!")

# COMMAND ----------

from pyspark.sql.functions import col, count, sum, round

failed_transactions = (
    transactions_df
    .filter(col("transaction_status") == "FAILED")
    .join(accounts_df, "account_id", "inner")
    .join(customers_df, "customer_id", "inner")
    .join(branches_df, "branch_id", "inner")
)

failed_transaction_summary = (
    failed_transactions
    .groupBy("branch_id", "branch_name", branches_df["city"])
    .agg(
        count("transaction_id").alias("failed_transaction_count"),
        round(sum("amount"), 2).alias("failed_transaction_amount")
    )
    .orderBy("branch_id")
)

display(failed_transaction_summary)

# COMMAND ----------

display(
    failed_transaction_summary.select(
        "branch_id",
        "branch_name",
        "failed_transaction_count",
        "failed_transaction_amount"
    )
)

# COMMAND ----------

target_path = f"{gold_root}/failed_transaction_summary"

(
    failed_transaction_summary
    .write
    .format("delta")
    .mode("overwrite")
    .save(target_path)
)

print("Failed transaction summary saved successfully!")

# COMMAND ----------

from pyspark.sql.functions import col, count, sum, round

t = transactions_df.alias("t")
a = accounts_df.alias("a")
c = customers_df.alias("c")
b = branches_df.alias("b")

customer_analytics = (
    t.join(a, col("t.account_id") == col("a.account_id"), "inner")
     .join(c, col("a.customer_id") == col("c.customer_id"), "inner")
     .join(b, col("a.branch_id") == col("b.branch_id"), "inner")
     .select(
         col("c.customer_id").alias("customer_id"),
         col("c.customer_name").alias("customer_name"),
         col("c.city").alias("customer_city"),
         col("b.branch_name").alias("branch_name"),
         col("b.city").alias("branch_city"),
         col("t.transaction_id").alias("transaction_id"),
         col("t.amount").alias("amount")
     )
     .groupBy(
         "customer_id",
         "customer_name",
         "customer_city",
         "branch_name",
         "branch_city"
     )
     .agg(
         count("transaction_id").alias("total_transactions"),
         round(sum("amount"), 2).alias("total_transaction_amount")
     )
     .orderBy(col("total_transaction_amount").desc())
)

display(customer_analytics)

# COMMAND ----------

print("Silver transactions:", transactions_df.count())
print("Customer analytics transactions:",
      customer_analytics.agg(
          sum("total_transactions")
      ).first()[0])

# COMMAND ----------

target_path = f"{gold_root}/customer_transaction_analytics"

(
    customer_analytics
    .write
    .format("delta")
    .mode("overwrite")
    .save(target_path)
)

print("Customer analytics saved successfully!")

# COMMAND ----------

kyc_df = silver_data["kyc_history"]

display(
    kyc_df.select(
        "kyc_version_id",
        "customer_id",
        "kyc_status",
        "risk_level",
        "effective_from",
        "effective_to"
    )
)

# COMMAND ----------

display(
    kyc_df.select(
        "customer_id",
        "kyc_status",
        "risk_level",
        "effective_from",
        "effective_to",
        "updated_at"
    ).orderBy(
        "customer_id",
        "effective_from"
    )
)

# COMMAND ----------

current_kyc = kyc_df.filter(
    col("effective_to").isNull()
)

print("Current KYC records:", current_kyc.count())

display(
    current_kyc.select(
        "customer_id",
        "kyc_status",
        "risk_level",
        "effective_from"
    ).orderBy("customer_id")
)

# COMMAND ----------

from pyspark.sql.functions import col

c = customers_df.alias("c")
a = accounts_df.alias("a")
b = branches_df.alias("b")
k = current_kyc.alias("k")

customer_kyc_risk = (
    c.join(
        a,
        col("c.customer_id") == col("a.customer_id"),
        "inner"
    )
    .join(
        b,
        col("a.branch_id") == col("b.branch_id"),
        "inner"
    )
    .join(
        k,
        col("c.customer_id") == col("k.customer_id"),
        "left"
    )
    .select(
        col("c.customer_id"),
        col("c.customer_name"),
        col("c.city").alias("customer_city"),
        col("b.branch_name"),
        col("k.kyc_status"),
        col("k.risk_level"),
        col("k.effective_from")
    )
    .orderBy("customer_id")
)

display(customer_kyc_risk)

# COMMAND ----------

from pyspark.sql.functions import (
    col, collect_set, concat_ws
)

customer_kyc_risk = (
    c.join(
        a,
        col("c.customer_id") == col("a.customer_id"),
        "inner"
    )
    .join(
        b,
        col("a.branch_id") == col("b.branch_id"),
        "inner"
    )
    .join(
        k,
        col("c.customer_id") == col("k.customer_id"),
        "left"
    )
    .groupBy(
        col("c.customer_id"),
        col("c.customer_name"),
        col("c.city"),
        col("k.kyc_status"),
        col("k.risk_level"),
        col("k.effective_from")
    )
    .agg(
        concat_ws(", ", collect_set(col("b.branch_name")))
        .alias("branches")
    )
    .orderBy("customer_id")
)

display(customer_kyc_risk)

# COMMAND ----------

target_path = f"{gold_root}/customer_kyc_risk"

(
    customer_kyc_risk
    .write
    .format("delta")
    .mode("overwrite")
    .save(target_path)
)

print("Customer KYC risk saved successfully!")

# COMMAND ----------

from pyspark.sql.functions import col, count, sum, round

t = transactions_df.alias("t")
a = accounts_df.alias("a")
c = customers_df.alias("c")
b = branches_df.alias("b")

account_analytics = (
    a.join(
        c,
        col("a.customer_id") == col("c.customer_id"),
        "inner"
    )
    .join(
        b,
        col("a.branch_id") == col("b.branch_id"),
        "inner"
    )
    .join(
        t,
        col("a.account_id") == col("t.account_id"),
        "left"
    )
    .select(
        col("a.account_id"),
        col("c.customer_name"),
        col("a.account_type"),
        col("a.account_status"),
        col("b.branch_name"),
        col("b.city").alias("branch_city"),
        col("t.transaction_id"),
        col("t.amount")
    )
    .groupBy(
        "account_id",
        "customer_name",
        "account_type",
        "account_status",
        "branch_name",
        "branch_city"
    )
    .agg(
        count("transaction_id").alias("total_transactions"),
        round(sum("amount"), 2).alias("total_transaction_amount")
    )
    .orderBy("account_id")
)

display(account_analytics)

# COMMAND ----------

print("Total accounts:", account_analytics.count())

print(
    "Total transactions:",
    account_analytics.agg(
        sum("total_transactions")
    ).first()[0]
)

print(
    "Total transaction amount:",
    account_analytics.agg(
        sum("total_transaction_amount")
    ).first()[0]
)

display(account_analytics)

# COMMAND ----------

target_path = f"{gold_root}/account_analytics"

(
    account_analytics
    .write
    .format("delta")
    .mode("overwrite")
    .save(target_path)
)

print("Account analytics saved successfully!")

# COMMAND ----------

gold_tables = [
    "daily_transaction_summary",
    "branch_transaction_analytics",
    "failed_transaction_summary",
    "customer_transaction_analytics",
    "customer_kyc_risk",
    "account_analytics"
]

for table_name in gold_tables:

    target_path = f"{gold_root}/{table_name}"

    df = spark.read.format("delta").load(target_path)

    print(
        f"{table_name} | Rows: {df.count()} | Format: Delta"
    )

print("\nAll Gold tables verified!")

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS banking_gold;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS banking_gold;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN banking_gold;

# COMMAND ----------

storage_account = "***********"
container = "container"

gold_root = (
    f"abfss://{container}@{storage_account}.dfs.core.windows.net/gold"
)

print(gold_root)

# COMMAND ----------

spark.sql("SHOW SCHEMAS").show(truncate=False)

# COMMAND ----------

spark.sql("SHOW TABLES IN banking_gold").show(truncate=False)

# COMMAND ----------

gold_root

# COMMAND ----------

storage_key = "**********************************"

spark.conf.set(
    "************************",
    storage_key.strip()
)

# COMMAND ----------

display(dbutils.fs.ls(gold_root))

# COMMAND ----------

spark.sql("""
CREATE SCHEMA IF NOT EXISTS banking_catalog.banking_gold
""")

# COMMAND ----------

spark.sql("SHOW TABLES IN banking_catalog.banking_gold").show()

# COMMAND ----------

spark.sql("""
CREATE TABLE banking_catalog.banking_gold.daily_transaction_summary
USING DELTA
LOCATION 'abfss://container@stbankingmonitoring2026.dfs.core.windows.net/gold/daily_transaction_summary'
""")

# COMMAND ----------

spark.sql("""
SHOW TABLES IN banking_catalog.banking_gold
""").show(truncate=False)

# COMMAND ----------

gold_tables = [
    "branch_transaction_analytics",
    "failed_transaction_summary",
    "customer_transaction_analytics",
    "customer_kyc_risk",
    "account_analytics"
]

for table_name in gold_tables:
    path = f"{gold_root}/{table_name}"

    spark.sql(f"""
        CREATE TABLE banking_catalog.banking_gold.{table_name}
        USING DELTA
        LOCATION '{path}'
    """)

    print(f"Registered: {table_name}")

# COMMAND ----------

spark.sql("""
SHOW TABLES IN banking_catalog.banking_gold
""").show(truncate=False)