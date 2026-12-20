# Databricks notebook source
storage_account = "*********"
container = "container"

storage_key = "*******"

spark.conf.set(
    f"fs.azure.account.key.{storage_account}.dfs.core.windows.net",
    storage_key.strip()
)

print("ADLS connection configured")

# COMMAND ----------

storage_account = "stbankingmonitoring2026"
container = "container"

print("Storage account:", storage_account)
print("Container:", container)

# COMMAND ----------

storage_key = "*******"

spark.conf.set(
    "************",
    storage_key.strip()
)

print("Storage authentication configured")

# COMMAND ----------

storage_account = "************"
container = "container"

print("Storage account:", storage_account)
print("Container:", container)

# COMMAND ----------

bronze_root = (
    f"abfss://{container}@{storage_account}.dfs.core.windows.net/bronze"
)

silver_root = (
    f"abfss://{container}@{storage_account}.dfs.core.windows.net/silver"
)

print("Bronze:", bronze_root)
print("Silver:", silver_root)

# COMMAND ----------

transactions_df = spark.read.format("delta").load(
    f"{bronze_root}/transactions"
)

print("Total transactions:", transactions_df.count())

display(transactions_df)

# COMMAND ----------

transactions_df.printSchema()

# COMMAND ----------

from pyspark.sql.functions import col

valid_amount = transactions_df.filter(
    col("amount") > 0
)

invalid_amount = transactions_df.filter(
    col("amount").isNull() | (col("amount") <= 0)
)

print("Valid amount records:", valid_amount.count())
print("Invalid amount records:", invalid_amount.count())

# COMMAND ----------

valid_currency = valid_amount.filter(
    col("currency") == "INR"
)

invalid_currency = valid_amount.filter(
    col("currency").isNull() | (col("currency") != "INR")
)

print("Valid currency records:", valid_currency.count())
print("Invalid currency records:", invalid_currency.count())

# COMMAND ----------

valid_status = valid_currency.filter(
    col("transaction_status").isin("POSTED", "FAILED")
)

invalid_status = valid_currency.filter(
    col("transaction_status").isNull() |
    (~col("transaction_status").isin("POSTED", "FAILED"))
)

print("Valid status records:", valid_status.count())
print("Invalid status records:", invalid_status.count())

# COMMAND ----------

valid_types = valid_status.filter(
    col("transaction_type").isin(
        "CASH_DEPOSIT",
        "TRANSFER_OUT",
        "REVERSAL"
    )
)

invalid_types = valid_status.filter(
    col("transaction_type").isNull() |
    (~col("transaction_type").isin(
        "CASH_DEPOSIT",
        "TRANSFER_OUT",
        "REVERSAL"
    ))
)

print("Valid transaction types:", valid_types.count())
print("Invalid transaction types:", invalid_types.count())

# COMMAND ----------

valid_channels = valid_types.filter(
    col("channel").isin("BRANCH", "MOBILE")
)

invalid_channels = valid_types.filter(
    col("channel").isNull() |
    (~col("channel").isin("BRANCH", "MOBILE"))
)

print("Valid channel records:", valid_channels.count())
print("Invalid channel records:", invalid_channels.count())

# COMMAND ----------

from pyspark.sql.functions import count

duplicate_references = (
    valid_channels
    .groupBy("payment_reference")
    .agg(count("*").alias("record_count"))
    .filter(col("record_count") > 1)
)

display(duplicate_references)

# COMMAND ----------

duplicate_references = (
    valid_channels
    .filter(col("payment_reference").isNotNull())
    .groupBy("payment_reference")
    .agg(count("*").alias("record_count"))
    .filter(col("record_count") > 1)
)

display(duplicate_references)

# COMMAND ----------

display(
    valid_channels.filter(
        col("payment_reference") == "P1007"
    )
)

# COMMAND ----------

from pyspark.sql.window import Window
from pyspark.sql.functions import count

reference_window = Window.partitionBy("payment_reference")

transactions_flagged = valid_channels.withColumn(
    "reference_count",
    count("payment_reference").over(reference_window)
).withColumn(
    "duplicate_reference_flag",
    (col("payment_reference").isNotNull()) &
    (col("reference_count") > 1)
)

display(
    transactions_flagged.filter(
        col("payment_reference") == "P1007"
    )
)

# COMMAND ----------

display(
    transactions_flagged
    .filter(col("payment_reference") == "P1007")
    .select(
        "transaction_id",
        "payment_reference",
        "reference_count",
        "duplicate_reference_flag"
    )
)

# COMMAND ----------

active_transactions = transactions_flagged.filter(
    col("is_deleted") == False
)

deleted_transactions = transactions_flagged.filter(
    col("is_deleted") == True
)

print("Active transactions:", active_transactions.count())
print("Deleted transactions:", deleted_transactions.count())

# COMMAND ----------

display(
    deleted_transactions.select(
        "transaction_id",
        "account_id",
        "transaction_type",
        "amount",
        "transaction_status",
        "is_deleted"
    )
)

# COMMAND ----------

silver_transactions = active_transactions

print("Silver transaction count:", silver_transactions.count())

# COMMAND ----------

display(
    silver_transactions.filter(
        col("transaction_id") == "T032"
    )
)

# COMMAND ----------

from pyspark.sql.functions import count

duplicate_ids = (
    silver_transactions
    .groupBy("transaction_id")
    .agg(count("*").alias("record_count"))
    .filter(
        col("transaction_id").isNull() |
        (col("record_count") > 1)
    )
)

display(duplicate_ids)

# COMMAND ----------

accounts_df = spark.read.format("delta").load(
    f"{bronze_root}/accounts"
)

invalid_accounts = silver_transactions.join(
    accounts_df.select("account_id"),
    on="account_id",
    how="left_anti"
)

print("Invalid account references:", invalid_accounts.count())
display(invalid_accounts)

# COMMAND ----------

accounts_df.printSchema()

# COMMAND ----------

customers_df = spark.read.format("delta").load(
    f"{bronze_root}/customers"
)

invalid_customers = accounts_df.join(
    customers_df.select("customer_id"),
    on="customer_id",
    how="left_anti"
)

print("Accounts with invalid customers:", invalid_customers.count())
display(invalid_customers)

# COMMAND ----------

branches_df = spark.read.format("delta").load(
    f"{bronze_root}/branches"
)

invalid_branches = accounts_df.join(
    branches_df.select("branch_id"),
    on="branch_id",
    how="left_anti"
)

print("Accounts with invalid branches:", invalid_branches.count())
display(invalid_branches)

# COMMAND ----------

display(
    accounts_df
    .groupBy("account_status")
    .count()
    .orderBy("account_status")
)

# COMMAND ----------

invalid_account_status = accounts_df.filter(
    col("account_status").isNull() |
    (~col("account_status").isin("ACTIVE", "INACTIVE", "CLOSED", "BLOCKED"))
)

print("Invalid account statuses:", invalid_account_status.count())
display(invalid_account_status)

# COMMAND ----------

from pyspark.sql.functions import current_date

invalid_opened_dates = accounts_df.filter(
    col("opened_date").isNull() |
    (col("opened_date") > current_date())
)

print("Invalid opening dates:", invalid_opened_dates.count())
display(invalid_opened_dates)

# COMMAND ----------

customers_df.printSchema()

# COMMAND ----------

duplicate_customer_ids = (
    customers_df
    .groupBy("customer_id")
    .count()
    .filter(
        col("customer_id").isNull() |
        (col("count") > 1)
    )
)

print("Invalid customer IDs:", duplicate_customer_ids.count())
display(duplicate_customer_ids)

# COMMAND ----------

invalid_customer_names = customers_df.filter(
    col("customer_name").isNull() |
    (col("customer_name") == "")
)

print("Invalid customer names:", invalid_customer_names.count())
display(invalid_customer_names)

# COMMAND ----------

invalid_customer_city = customers_df.filter(
    col("city").isNull() |
    (col("city") == "")
)

print("Invalid customer cities:", invalid_customer_city.count())
display(invalid_customer_city)

# COMMAND ----------

from pyspark.sql.functions import col, current_timestamp
invalid_customer_dates = customers_df.filter(
    col("created_at").isNull() |
    (col("created_at") > current_timestamp())
)

print("Invalid customer dates:", invalid_customer_dates.count())
display(invalid_customer_dates)

# COMMAND ----------

display(
    customers_df
    .groupBy("is_deleted")
    .count()
    .orderBy("is_deleted")
)

# COMMAND ----------

silver_customers = customers_df.filter(
    col("is_deleted") == False
)

print("Active customers:", silver_customers.count())

# COMMAND ----------

branches_df.printSchema()

# COMMAND ----------

duplicate_branch_ids = (
    branches_df
    .groupBy("branch_id")
    .count()
    .filter(
        col("branch_id").isNull() |
        (col("count") > 1)
    )
)

print("Invalid branch IDs:", duplicate_branch_ids.count())
display(duplicate_branch_ids)

# COMMAND ----------

display(
    branches_df
    .filter(col("branch_id").isin("B001", "B002", "B003"))
    .orderBy("branch_id", "ingestion_time")
)

# COMMAND ----------

display(
    branches_df
    .filter(col("branch_id").isin("B001", "B002", "B003"))
    .select(
        "branch_id",
        "branch_name",
        "city",
        "region",
        "updated_at",
        "batch_id",
        "source",
        "ingestion_time"
    )
    .orderBy("branch_id", "ingestion_time")
)

# COMMAND ----------

silver_branches = branches_df.dropDuplicates([
    "branch_id",
    "branch_name",
    "city",
    "region",
    "updated_at",
    "batch_id"
])

print("Bronze branch count:", branches_df.count())
print("Silver branch count:", silver_branches.count())

display(silver_branches.orderBy("branch_id"))

# COMMAND ----------

table_names = [
    "branches",
    "customers",
    "accounts",
    "kyc_history",
    "business_calendar",
    "transactions"
]

print("Total tables to process:", len(table_names))

for table_name in table_names:
    print("Ready:", table_name)

# COMMAND ----------

from pyspark.sql.functions import col

def process_silver_table(table_name):

    source_path = f"{bronze_root}/{table_name}"

    # Read Bronze Delta table
    df = spark.read.format("delta").load(source_path)

    bronze_count = df.count()

    # Remove exact duplicate rows
    df = df.dropDuplicates()

    # Exclude soft-deleted records where applicable
    if "is_deleted" in df.columns:
        df = df.filter(col("is_deleted") == False)

    silver_count = df.count()

    print(
        f"{table_name} | Bronze: {bronze_count} | Silver: {silver_count}"
    )

    return df

# COMMAND ----------

silver_data = {}

for table_name in table_names:

    silver_df = process_silver_table(table_name)

    silver_data[table_name] = silver_df

print("\nAll six tables processed successfully!")

# COMMAND ----------

for table_name in ["kyc_history", "business_calendar"]:
    print(f"\n--- {table_name} ---")
    silver_data[table_name].printSchema()

# COMMAND ----------

business_keys = {
    "branches": ["branch_id"],
    "customers": ["customer_id"],
    "accounts": ["account_id"],
    "kyc_history": ["kyc_version_id"],
    "business_calendar": ["calendar_date"],
    "transactions": ["transaction_id"]
}

print("Business keys configured successfully!")

for table_name, keys in business_keys.items():
    print(table_name, "->", keys)

# COMMAND ----------

from pyspark.sql.window import Window
from pyspark.sql.functions import row_number, col

def process_silver_table(table_name):

    source_path = f"{bronze_root}/{table_name}"

    df = spark.read.format("delta").load(source_path)

    bronze_count = df.count()

    keys = business_keys[table_name]

    # Select latest record for each business key
    if "updated_at" in df.columns:
        window_spec = (
            Window.partitionBy(*keys)
            .orderBy(col("updated_at").desc_nulls_last())
        )

        df = (
            df.withColumn("_row_num", row_number().over(window_spec))
            .filter(col("_row_num") == 1)
            .drop("_row_num")
        )
    else:
        df = df.dropDuplicates(keys)

    # Exclude soft-deleted records
    if "is_deleted" in df.columns:
        df = df.filter(col("is_deleted") == False)

    silver_count = df.count()

    print(
        f"{table_name} | Bronze: {bronze_count} | Silver: {silver_count}"
    )

    return df

# COMMAND ----------

silver_data = {}

for table_name in table_names:
    silver_df = process_silver_table(table_name)
    silver_data[table_name] = silver_df

print("\nAll six tables processed successfully!")

# COMMAND ----------

for table_name, silver_df in silver_data.items():

    target_path = f"{silver_root}/{table_name}"

    silver_df.write \
        .format("delta") \
        .mode("overwrite") \
        .save(target_path)

    print(f"Saved Silver table: {table_name}")

# COMMAND ----------

for table_name in table_names:

    target_path = f"{silver_root}/{table_name}"

    df = spark.read.format("delta").load(target_path)

    print(
        f"{table_name} | Rows: {df.count()} | Format: Delta"
    )