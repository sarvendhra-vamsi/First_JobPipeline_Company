# ============================================================
# SILVER LAYER — Cleaning, Deduplication and Join
# Job: comapy_pipeline (task: silver_layer, depends on bronze)
# Source: company.bronze.orders, company.bronze.customers
# Target: company.silver.orders, company.silver.customers
# ============================================================

from pyspark.sql import functions as F

# Read the raw Bronze snapshots
orders = spark.table("company.bronze.orders")
customers = spark.table("company.bronze.customers")

# ---- Clean customers ----
# - cast the key to int
# - standardise names (trim + initcap) and cities (trim + upper)
# - drop rows with a NULL customer_id, then keep one row per customer_id
customers_clean = (
    customers
    .withColumn("customer_id", F.col("customer_id").cast("int"))
    .withColumn("customer_name", F.initcap(F.trim("customer_name")))
    .withColumn("city", F.upper(F.trim("city")))
    .dropna(subset=["customer_id"])
    .dropDuplicates(["customer_id"])
    .drop("load_time")
)

# ---- Clean orders ----
# - cast typed columns
# - parse order_date to a proper date
# - standardise status casing (" completed" -> "COMPLETED")
# - drop rows with NULL order_id or customer_id (unusable keys)
# - keep only positive quantities (rejects 0 and -2)
# - keep one row per order_id (duplicate removal)
# - derive the order line amount
orders_clean = (
    orders
    .withColumn("order_id", F.col("order_id").cast("int"))
    .withColumn("customer_id", F.col("customer_id").cast("int"))
    .withColumn("order_date", F.to_date("order_date", "yyyy-MM-dd"))
    .withColumn("quantity", F.col("quantity").cast("int"))
    .withColumn("unit_price", F.col("unit_price").cast("double"))
    .withColumn("status", F.upper(F.trim("status")))
    .dropna(subset=["order_id", "customer_id"])
    .filter(F.col("quantity") > 0)
    .dropDuplicates(["order_id"])
    .withColumn("total_amount", F.col("quantity") * F.col("unit_price"))
    .drop("load_time")
)

# ---- Join orders to customer attributes ----
# Left join keeps every valid order even if the customer is missing
# (e.g. customer_id 99 does not exist in customers.csv)
orders_final = orders_clean.join(customers_clean, on="customer_id", how="left")

# Persist the Silver tables (full rebuild on every run)
customers_clean.write.mode("overwrite").saveAsTable("company.silver.customers")
orders_final.write.mode("overwrite").saveAsTable("company.silver.orders")

print("Silver done")
