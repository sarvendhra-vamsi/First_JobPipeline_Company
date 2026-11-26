# Company E-Commerce Sales — Medallion Pipeline (First Lakeflow Job)

![Databricks](https://img.shields.io/badge/Databricks-FF3621?logo=databricks&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-E25A1C?logo=apachespark&logoColor=white)
![Lakeflow Jobs](https://img.shields.io/badge/Lakeflow_Jobs-0B2026)
![Unity Catalog](https://img.shields.io/badge/Unity_Catalog-1B3139)
![Architecture](https://img.shields.io/badge/Architecture-Medallion-D4A017)

An end-to-end **Medallion Architecture (Bronze → Silver → Gold)** data engineering pipeline built with **PySpark on Databricks** and orchestrated as a multi-task **Lakeflow Job** (`comapy_pipeline`). It ingests a synthetic e-commerce customers-and-orders dataset from a Unity Catalog Volume, cleans and deduplicates it, joins customers to their orders, and builds Gold analytics tables for daily sales, city revenue and top customers.

> **Dataset note:** The source dataset is a small synthetic learning dataset representing e-commerce orders and customers in India during January 2026. It is intended for learning and demonstration, not real-world sales reporting.

---

## Table of Contents

1. [Business Problem](#business-problem)
2. [Dataset](#dataset)
3. [Architecture](#architecture)
4. [Tech Stack](#tech-stack)
5. [Repository Structure](#repository-structure)
6. [Pipeline Layers](#pipeline-layers)
7. [Gold Tables](#gold-tables)
8. [Data Quality and Business Rules](#data-quality-and-business-rules)
9. [Reconciliation](#reconciliation)
10. [How to Run](#how-to-run)
11. [Validation Queries](#validation-queries)
12. [Implementation Notes](#implementation-notes)
13. [Author](#author)

---

## Business Problem

An e-commerce company needs reliable reporting on daily revenue, sales by city and its highest-spending customers.

Raw exports can contain duplicate order records, missing identifiers, invalid quantities, inconsistent status casing and messy customer text (extra spaces, mixed casing, unstandardised city names). If these issues are not handled consistently, reports can double-count revenue or attribute sales to the wrong customers and cities.

This project implements a repeatable Databricks job that:

- Preserves the raw source data in Bronze.
- Cleans, deduplicates and standardises orders and customers in Silver.
- Joins orders to customer attributes and derives a `total_amount` line value.
- Builds Gold aggregates for daily sales, city revenue and top customers (completed orders only).
- Runs the three layers as sequential tasks of a single Lakeflow Job, so Bronze always finishes before Silver and Silver before Gold.

## Dataset

Two CSV files are loaded from the Unity Catalog Volume `company.bronze.raw_files`:

| File | Rows | Grain |
|---|---|---|
| `orders.csv` | 41 | One row per order |
| `customers.csv` | 17 | One row per customer |

`order_id` is the unique order key used for duplicate detection; `customer_id` is the join key between the two datasets.

**Order status values** (after cleaning, in Silver): `COMPLETED` (29), `CANCELLED` (3), `PENDING` (3).

See [`docs/data-dictionary.md`](docs/data-dictionary.md) for the full column descriptions and metric definitions.

## Architecture

```mermaid
flowchart LR
    A["CSVs in UC Volume<br/>company.bronze.raw_files"] --> B["BRONZE<br/>bronze.orders<br/>bronze.customers"]
    B --> C["SILVER<br/>silver.customers (clean)<br/>silver.orders (clean + join)"]
    C --> D["GOLD<br/>daily_sales"]
    C --> E["GOLD<br/>city_sales"]
    C --> F["GOLD<br/>top_customers"]
```

The three layers are executed as sequential notebook tasks of the Lakeflow Job **`comapy_pipeline`**:

```text
bronze (bronze_layer)  →  silver_layer  →  gold_layer
```

## Tech Stack

- **Databricks** — data platform and job execution environment
- **PySpark** — ingestion, transformation and aggregation logic (Spark DataFrame API)
- **Unity Catalog** — governed catalog, schemas and volume for the `company` data domain
- **Lakeflow Jobs** — multi-task orchestration with task dependencies
- **Medallion Architecture** — Bronze, Silver and Gold data layers

## Repository Structure

```text
First_JobPipeline_Company/
├── README.md
├── LICENSE
├── .gitignore
├── pipelines/
│   ├── 01_bronze/
│   │   └── bronze_layer.py
│   ├── 02_silver/
│   │   └── silver_layer.py
│   └── 03_gold/
│       └── gold_layer.py
├── sql/
│   └── validation_queries.sql
└── docs/
    ├── data-dictionary.md
    └── data-quality.md
```

The Python files in `pipelines/` are the layer logic copied from the Databricks notebooks that the job runs. The validation queries and supporting documentation are repository documentation; they do not replace the pipeline source.

## Pipeline Layers

### Bronze: Raw Ingestion

[`pipelines/01_bronze/bronze_layer.py`](pipelines/01_bronze/bronze_layer.py)

- Reads `customers.csv` and `orders.csv` from the Unity Catalog Volume with `spark.read.csv(..., header=True, inferSchema=True)`.
- Writes the raw snapshots to `company.bronze.orders` and `company.bronze.customers` in **overwrite** mode — no cleaning at this layer.

### Silver: Cleaning, Deduplication and Join

[`pipelines/02_silver/silver_layer.py`](pipelines/02_silver/silver_layer.py)

| Object | Purpose |
|---|---|
| `company.silver.customers` | Cast `customer_id`, `initcap`/`trim` names, upper-case cities, drop null IDs, deduplicate by `customer_id` |
| `company.silver.orders` | Cast typed columns, standardise dates and status, drop null key rows, keep only positive quantities, deduplicate by `order_id`, derive `total_amount`, left-join customer attributes |

Cleaning logic includes:

- `trim()` and `initcap()` for customer names; `trim()` and `upper()` for cities and order status.
- `to_date(..., "yyyy-MM-dd")` for order dates.
- `dropna` on the primary keys (`customer_id` for customers; `order_id` and `customer_id` for orders).
- `dropDuplicates` on `customer_id` and `order_id` for duplicate removal.
- `filter(quantity > 0)` to reject invalid quantities (zero or negative).
- `total_amount = quantity * unit_price` derived at order level.
- Left join so every valid order is kept even when its `customer_id` has no matching customer (see [Implementation Notes](#implementation-notes)).

### Gold: Business Analytics

[`pipelines/03_gold/gold_layer.py`](pipelines/03_gold/gold_layer.py)

Only **COMPLETED** orders contribute to Gold. Three aggregate tables are rebuilt in overwrite mode. See [Gold Tables](#gold-tables).

## Gold Tables

| Table | Grain | What it answers |
|---|---|---|
| `company.gold.daily_sales` | Order date (21 dates) | What are the daily revenue and number of completed orders? |
| `company.gold.city_sales` | City (7 cities) | Which cities generate the most revenue? |
| `company.gold.top_customers` | Customer (16 customers) | Who are the highest-spending customers, ranked by `total_spent`? |

Example results from the delivered dataset:

| Metric | Value |
|---|---|
| Total completed revenue | 44,539.50 |
| Top city by revenue | HYDERABAD (12,930.00) |
| Top customer | Arjun Singh (customer_id 7, 7,597.00) |

## Data Quality and Business Rules

The pipeline implements the following rules (full detail in [`docs/data-quality.md`](docs/data-quality.md)):

| Condition | Treatment |
|---|---|
| Repeated `order_id` | `dropDuplicates(["order_id"])` keeps one row per order |
| Repeated `customer_id` (incl. case variants like `KIRAN RAO` / `Kiran Rao`) | `dropDuplicates(["customer_id"])` after standardising text |
| Extra spaces / mixed casing in names | `trim` + `initcap` |
| Inconsistent city casing (`bangalore`, ` mumbai`, `  Hyderabad`) | `trim` + `upper` |
| Mixed order status casing (`completed`, ` Completed`, `COMPLETED`) | `trim` + `upper` |
| Missing `order_id` or `customer_id` | Row dropped (`dropna` on keys) |
| Zero or negative quantity (0, −2) | Row dropped (`quantity > 0`) |
| Order referencing a customer that does not exist (`customer_id` 99) | Kept in Silver via left join with NULL customer attributes |
| Customer row with NULL `customer_id` ("Unknown Person") | Dropped from Silver |

## Reconciliation

Row counts observed in the delivered dataset:

```text
Orders:    Bronze 41 = Silver clean 35 + null keys 2 + invalid quantity 2 + duplicates 2
Customers: Bronze 17 = Silver clean 15 + NULL customer_id 1 + duplicates 1
```

Status distribution in Silver orders: COMPLETED 29, CANCELLED 3, PENDING 3 (35 total).

Gold is built from the 29 COMPLETED orders only.

## How to Run

1. **One-time setup** (run once in a SQL editor):

```sql
CREATE CATALOG IF NOT EXISTS company;
CREATE SCHEMA IF NOT EXISTS company.bronze;
CREATE SCHEMA IF NOT EXISTS company.silver;
CREATE SCHEMA IF NOT EXISTS company.gold;
CREATE VOLUME IF NOT EXISTS company.bronze.raw_files;
```

2. Upload `customers.csv` and `orders.csv` to the volume path `/Volumes/company/bronze/raw_files/`.
3. Create three notebooks (`bronze_layer`, `silver_layer`, `gold_layer`) with the code from the `pipelines/` folder of this repository.
4. Create a Lakeflow Job with three **notebook tasks** in this order, each depending on the previous:
   - `bronze` → runs `bronze_layer`
   - `silver_layer` → runs `silver_layer`
   - `gold_layer` → runs `gold_layer`
5. Run the job. Bronze, Silver and Gold tables are rebuilt on every run (overwrite mode).

## Validation Queries

[`sql/validation_queries.sql`](sql/validation_queries.sql) contains ready-to-run checks for layer counts, reconciliation, status distribution, unmatched customers and Gold aggregates.

## Implementation Notes

- This pipeline is a **notebook-based Lakeflow Job** (imperative PySpark, task per layer), unlike a Spark Declarative Pipeline where datasets are declared and managed by the pipeline engine. It was built as a first introduction to job orchestration with task dependencies.
- Tables are written in **overwrite** mode, so each job run fully rebuilds every layer from the volume. This keeps results reproducible but means the job is not incremental.
- `total_amount` is derived as `quantity * unit_price` — the source CSV has no line amount.
- One Silver order (`customer_id` 99) has no matching customer and therefore carries NULL customer attributes (`customer_name`, `city`). It is included in order-level counts but excluded from `top_customers` grouping and shows as NULL city in city analytics.
- Gold metrics are computed only over COMPLETED orders so PENDING and CANCELLED orders never inflate revenue.

## Author

**Bodigadla Sarvendhra Vamsi** — [GitHub](https://github.com/sarvendhra-vamsi)
