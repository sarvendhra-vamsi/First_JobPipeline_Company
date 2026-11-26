# ============================================================
# GOLD LAYER — Business Analytics Aggregates
# Job: comapy_pipeline (task: gold_layer, depends on silver_layer)
# Source: company.silver.orders (COMPLETED orders only)
# Target: company.gold.daily_sales, city_sales, top_customers
# ============================================================

from pyspark.sql import functions as F

# Only COMPLETED orders contribute to revenue analytics
orders = spark.table("company.silver.orders").filter(F.col("status") == "COMPLETED")

# Daily revenue and order count
daily_sales = (
    orders.groupBy("order_date")
    .agg(F.sum("total_amount").alias("revenue"),
         F.count("order_id").alias("num_orders"))
)

# Revenue by customer city
city_sales = orders.groupBy("city").agg(F.sum("total_amount").alias("revenue"))

# Highest-spending customers
top_customers = (
    orders.groupBy("customer_id", "customer_name")
    .agg(F.sum("total_amount").alias("total_spent"))
    .orderBy(F.desc("total_spent"))
)

# Persist the Gold tables (full rebuild on every run)
daily_sales.write.mode("overwrite").saveAsTable("company.gold.daily_sales")
city_sales.write.mode("overwrite").saveAsTable("company.gold.city_sales")
top_customers.write.mode("overwrite").saveAsTable("company.gold.top_customers")

print("Gold done")
