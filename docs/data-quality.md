# Data Quality

This document lists the data quality issues present in the raw source files and how each one is handled by the pipeline.

## Issues and treatment

| # | Issue found in raw data | Example | Treatment (layer) |
|---|---|---|---|
| 1 | Duplicate `order_id` rows | orders 1010 and 1024 each appear twice | `dropDuplicates(["order_id"])` (Silver) |
| 2 | Duplicate `customer_id` rows, including case variants | `KIRAN RAO` and `Kiran Rao`, both id 5 | `dropDuplicates(["customer_id"])` after standardising text (Silver) |
| 3 | Extra spaces in names | `  anil reddy  `, `  pooja gupta` | `trim` + `initcap` (Silver) |
| 4 | Mixed name casing | `ravi kumar`, `meena iyer` | `initcap` (Silver) |
| 5 | City casing and leading spaces | `bangalore`, ` mumbai`, `  Hyderabad` | `trim` + `upper` — all cities standardised to upper case (Silver) |
| 6 | Order status casing | `completed`, ` Completed`, `COMPLETED` | `trim` + `upper` (Silver) |
| 7 | Missing `order_id` | one order row with NULL `order_id` | Row dropped via `dropna` (Silver) |
| 8 | Missing `customer_id` in orders | order 1018 has NULL `customer_id` | Row dropped via `dropna` (Silver) |
| 9 | Missing `customer_id` in customers | `Unknown Person` with NULL id | Row dropped via `dropna` (Silver) |
| 10 | Zero or negative quantity | order 1012 (qty 0), order 1017 (qty -2) | Row dropped via `filter(quantity > 0)` (Silver) |
| 11 | Order referencing a non-existent customer | order 1021 with `customer_id` 99 | Kept in Silver via left join with NULL customer attributes (documented, not dropped) |

## Reconciliation

Row counts observed in the delivered dataset:

```text
Orders:    Bronze 41 = Silver clean 35 + null keys 2 + invalid quantity 2 + duplicates 2
Customers: Bronze 17 = Silver clean 15 + NULL customer_id 1 + duplicates 1
```

Silver orders by status: COMPLETED 29, CANCELLED 3, PENDING 3.

Gold aggregates are built from the 29 COMPLETED orders: 21 daily sales rows, 7 cities, 16 customers, total completed revenue 44,539.50.

## Design decisions

- **Rebuild, not incremental:** every layer is written in `overwrite` mode, so each job run fully rebuilds Bronze → Silver → Gold from the volume. Simple and reproducible; not incremental.
- **Left join preserves orders:** an order whose customer is missing still counts in order-level analytics, but appears with NULL `customer_name` and `city`. This makes the referential-integrity gap visible in the data instead of silently dropping revenue.
- **Status cleaning before filtering:** status values are standardised in Silver so the Gold filter `status = 'COMPLETED'` reliably matches all case variants.
- **Gold excludes non-completed orders:** PENDING and CANCELLED orders never inflate revenue or customer spend.
