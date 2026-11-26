-- ============================================================
-- Validation queries — Company E-Commerce Sales Medallion Pipeline
-- Run each block in a Databricks SQL editor after the job completes.
-- Expected counts below are from the delivered synthetic dataset;
-- they will change if the source CSVs are replaced.
-- ============================================================

-- 1. Layer row counts
-- Expected: bronze orders 41 | silver orders 35 | bronze customers 17 | silver customers 15
SELECT
  (SELECT COUNT(*) FROM company.bronze.orders)      AS bronze_orders,
  (SELECT COUNT(*) FROM company.silver.orders)      AS silver_orders,
  (SELECT COUNT(*) FROM company.bronze.customers)   AS bronze_customers,
  (SELECT COUNT(*) FROM company.silver.customers)   AS silver_customers;

-- 2. Orders reconciliation
-- Expected: bronze 41 = clean 35 + null keys 2 + invalid quantity 2 + duplicates 2
SELECT
  (SELECT COUNT(*) FROM company.bronze.orders) AS bronze_orders,
  (SELECT COUNT(*) FROM company.silver.orders) AS silver_clean_orders,
  (SELECT COUNT(*) FROM company.bronze.orders
    WHERE order_id IS NULL OR customer_id IS NULL) AS null_key_rows,
  (SELECT COUNT(*) FROM company.bronze.orders
    WHERE quantity <= 0) AS invalid_quantity_rows,
  (SELECT COUNT(*) - COUNT(DISTINCT order_id)
    FROM company.bronze.orders) AS duplicate_order_rows;

-- 3. Customers reconciliation
-- Expected: bronze 17 = clean 15 + NULL customer_id 1 + duplicates 1
SELECT
  (SELECT COUNT(*) FROM company.bronze.customers) AS bronze_customers,
  (SELECT COUNT(*) FROM company.silver.customers) AS silver_clean_customers,
  (SELECT COUNT(*) FROM company.bronze.customers
    WHERE customer_id IS NULL) AS null_id_customers,
  (SELECT COUNT(*) - COUNT(DISTINCT customer_id)
    FROM company.bronze.customers) AS duplicate_customer_rows;

-- 4. Order status distribution in Silver
-- Expected: COMPLETED 29, CANCELLED 3, PENDING 3
SELECT status, COUNT(*) AS n
FROM company.silver.orders
GROUP BY status
ORDER BY n DESC;

-- 5. Gold layer counts and headline figures
-- Expected: 21 daily rows, 7 cities, 16 customers, total revenue 44539.50
SELECT
  (SELECT COUNT(*) FROM company.gold.daily_sales)    AS gold_daily_rows,
  (SELECT COUNT(*) FROM company.gold.city_sales)     AS gold_city_rows,
  (SELECT COUNT(*) FROM company.gold.top_customers)  AS gold_customer_rows,
  (SELECT CAST(SUM(revenue) AS DECIMAL(12,2))
    FROM company.gold.daily_sales) AS total_completed_revenue;

-- 6. Orders with no matching customer (kept in Silver with NULL customer attributes)
SELECT order_id, customer_id, total_amount
FROM company.silver.orders
WHERE customer_name IS NULL;

-- 7. Top 5 customers by spend
SELECT customer_id, customer_name, CAST(total_spent AS DECIMAL(12,2)) AS total_spent
FROM company.gold.top_customers
ORDER BY total_spent DESC
LIMIT 5;

-- 8. Revenue by city
SELECT city, CAST(revenue AS DECIMAL(12,2)) AS revenue
FROM company.gold.city_sales
ORDER BY revenue DESC;
