# ============================================================
# BRONZE LAYER — Raw Ingestion
# Job: comapy_pipeline (task: bronze)
# Source: company.bronze.raw_files volume (customers.csv, orders.csv)
# Target: company.bronze.orders, company.bronze.customers
# ============================================================

# Source file paths in the Unity Catalog Volume
customers_path = "/Volumes/company/bronze/raw_files/customers.csv"
orders_path = "/Volumes/company/bronze/raw_files/orders.csv"

# Read the raw CSV files exactly as delivered — no cleaning at this layer
orders = spark.read.csv(orders_path, header=True, inferSchema=True)
customers = spark.read.csv(customers_path, header=True, inferSchema=True)

# Persist raw snapshots into the Bronze schema (full rebuild on every run)
orders.write.mode("overwrite").saveAsTable("company.bronze.orders")
customers.write.mode("overwrite").saveAsTable("company.bronze.customers")

print(f"Bronze done: {orders.count()} orders, {customers.count()} customers")
