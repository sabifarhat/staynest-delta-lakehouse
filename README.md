# StayNest Delta Lakehouse

A small, production-style lakehouse for **StayNest**, a hotel booking platform, built with **PySpark, Spark SQL and Delta Lake on Databricks (Free Edition, serverless)**.

The goal: take raw booking data and make it **fast to query, safe to change, easy to recover when something goes wrong, and organised so every table has a clear job**, ending with a daily incremental load.

---

## Architecture

```
Raw CSV files (Unity Catalog Volume)
        │
        ▼
 BRONZE  bronze_bookings      raw bookings, unchanged + ingested_at audit column
        │  filter + enrich
        ▼
 SILVER  silver_bookings      completed bookings joined with hotel details
        │  aggregate
        ▼
 GOLD    gold_city_revenue    bookings and revenue per city, highest revenue first

 bookings_delta               Delta table used for history, time travel, RESTORE,
                              OPTIMIZE / ZORDER and the daily MERGE
```

All tables are **managed Delta tables** in `workspace.default`, governed by Unity Catalog.

---

## Data

| Dataset | Rows | Description |
| --- | --- | --- |
| `bookings.csv` | 12,000 | One row per hotel booking (booking_id, customer_id, hotel_id, booking_date, city, nights, amount, status) |
| `hotels.csv` | 200 | Hotel dimension (hotel_id, hotel_name, city, category, star_rating) |
| `customers.csv` | 2,000 | Customer dimension |
| `bookings_updates.csv` | 200 | Daily change batch: 150 changed bookings + 50 new bookings |

---

## What the notebook does

### 1. Query plans and broadcast join
Joined bookings (12,000 rows) to hotels (200 rows, ~7.5 KB) and compared Spark's chosen plan with a forced broadcast join using `explain()`.

- Both plans used a **BroadcastHashJoin**: hotels is below Spark's 10 MB auto-broadcast limit, so Catalyst chose it automatically; `broadcast()` makes the intent explicit.
- The small table is copied to every executor, so the large bookings table is joined locally and **never shuffled**.
- The plan also shows **predicate pushdown** (`PushedFilters: [IsNotNull(hotel_id)]`), **column pruning** (hotels read without `city`) and **AQE** (`AdaptiveSparkPlan`).

### 2. Delta table and history
Wrote bookings as a managed Delta table, then changed it:

| Version | Operation | Rows affected |
| --- | --- | --- |
| 0 | CREATE (write) | 12,000 |
| 1 | UPDATE pending → completed | 903 |
| 2 | DELETE cancelled | 1,437 |

`DESCRIBE HISTORY` shows each change as a separate versioned commit, with the operation, condition used, timestamp and metrics: a built-in audit trail from the Delta transaction log.

### 3. Time travel and RESTORE
- `VERSION AS OF 0` → **12,000** rows (before the update and delete)
- Version just before restore → **10,563** rows
- `RESTORE TABLE ... TO VERSION AS OF 0` → back to **12,000** rows

RESTORE is **non-destructive**: it adds a new version that matches version 0 instead of deleting later versions, so the full history is kept.

### 4. OPTIMIZE and ZORDER
- `OPTIMIZE` compacts many small files into fewer, larger ones so reads stay fast as writes pile up.
- `OPTIMIZE ... ZORDER BY (city)` also co-locates rows by city, so queries filtering on city can **skip files** (data skipping).
- **City** is a good ZORDER column: it is used in filters and joins and has many distinct values. **Status** is a poor choice: with only a few values, sorting by it barely helps skipping.

### 5. Bronze: raw layer
Raw bookings saved unchanged as `bronze_bookings` with an `ingested_at` timestamp. All **12,000** rows kept, so Silver and Gold can always be rebuilt from raw.

### 6. Silver: cleaned and enriched layer
From Bronze: kept only `completed` bookings (**12,000 → 9,660**) and joined the hotel dimension to add `hotel_name`, `category` and `star_rating`, keeping a single `city` column. The count stayed 9,660 after the join, so every booking matched a hotel.

### 7. Gold: business layer
From Silver: bookings and revenue per city, ordered by revenue (stored as `decimal(18,2)`).

| City | Revenue (INR) | Bookings |
| --- | ---: | ---: |
| Goa | 44,596,701.79 | 2,546 |
| Mumbai | 36,241,221.12 | 1,715 |
| Delhi | 26,314,281.54 | 1,174 |
| Jaipur | 24,436,853.13 | 979 |
| Bengaluru | 22,670,136.97 | 1,318 |
| Udaipur | 12,094,427.42 | 691 |
| Rishikesh | 8,606,121.58 | 407 |
| Manali | 6,235,480.68 | 480 |
| Munnar | 3,979,216.11 | 244 |
| Anantapur | 2,257,080.65 | 106 |

Bookings add up to **9,660**, matching Silver, so no rows were lost. Goa leads on both bookings and revenue.

### 8. Incremental load with MERGE
Loaded the daily batch with a single `MERGE` matched on `booking_id`:

| Metric | Value |
| --- | ---: |
| Rows before | 12,000 |
| Updated | 150 |
| Inserted | 50 |
| Rows after | 12,050 |

Updated bookings replace their old versions instead of being duplicated, so the count grows only by the 50 new bookings. A plain append would have created 150 duplicates; an overwrite would have lost every booking not in the batch.

---

## Key learnings

- **Catalyst plans queries; Delta keeps tables reliable.** Catalyst optimizes the plan before running; OPTIMIZE / ZORDER tidy the stored files.
- **The Delta log is the foundation**: every write is a commit, which enables ACID, history, time travel and RESTORE.
- **Schema enforcement is real**: changing `total_revenue` from double to decimal was rejected until `overwriteSchema` was set.
- **Medallion layers each have one job**: Bronze keeps raw data, Silver cleans and enriches, Gold answers a business question.
- **MERGE is the right tool for daily batches**: update what exists, insert what's new, in one commit.

## In production

The daily batch would flow through every layer: **appended** to Bronze, **MERGEd** into Silver, and Gold **recomputed** from Silver, with OPTIMIZE scheduled regularly and external tables for full control of the data.

---

## How to run

1. Upload the four CSV files to a Unity Catalog Volume, e.g. `/Volumes/workspace/default/staynest/`.
2. Import `StayNest_delta_lakehouse.ipynb` into Databricks.
3. Set `BASE`, `CATALOG` and `SCHEMA` in the first code cell to match your workspace.
4. Attach to **Serverless** compute and run the cells top to bottom. The first cell should print `bookings: 12000, hotels: 200, updates: 200`.

## Tools

PySpark · Spark SQL · Delta Lake · Unity Catalog · Databricks Free Edition
