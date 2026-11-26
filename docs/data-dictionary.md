# Data Dictionary

The source dataset is a small synthetic learning dataset of e-commerce orders and customers in India during January 2026, loaded from the Unity Catalog Volume `company.bronze.raw_files`.

## Source files

| File | Rows | Grain |
|---|---|---|
| `orders.csv` | 41 | One row per order |
| `customers.csv` | 17 | One row per customer |

`order_id` is the unique order key. `customer_id` is the join key between orders and customers.

## orders.csv

| Column | Type | Description |
|---|---|---|
| `order_id` | int | Unique order identifier; used for duplicate detection |
| `customer_id` | int | Customer who placed the order; join key to customers |
| `order_date` | date | Date the order was placed (January 2026) |
| `quantity` | int | Number of units ordered; must be positive |
| `unit_price` | double | Price per unit in the order currency |
| `status` | string | Order status: COMPLETED, PENDING or CANCELLED (mixed casing in source) |

## customers.csv

| Column | Type | Description |
|---|---|---|
| `customer_id` | int | Unique customer identifier |
| `customer_name` | string | Customer name (mixed casing and extra spaces in source) |
| `email` | string | Customer email address |
| `city` | string | Customer city (mixed casing and leading spaces in source) |

## Derived and business definitions

- `total_amount` (Silver orders): `quantity * unit_price` — the source CSV has no line amount.
- `revenue` (Gold): `SUM(total_amount)` over COMPLETED orders only, grouped by `order_date` (daily) or `city`.
- `num_orders` (Gold daily_sales): `COUNT(order_id)` of COMPLETED orders per date.
- `total_spent` (Gold top_customers): `SUM(total_amount)` of COMPLETED orders per customer, ordered descending.
- Only **COMPLETED** orders contribute to Gold; PENDING and CANCELLED orders are excluded from all revenue metrics.
