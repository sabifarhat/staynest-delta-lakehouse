# StayNest Delta Lakehouse

A small lakehouse for a hotel booking dataset, built with PySpark and Delta Lake on Databricks (Free Edition).

## What it covers
- **Query plans:** reading `explain()` output and forcing a broadcast join
- **Delta table history:** UPDATE, DELETE, `DESCRIBE HISTORY`
- **Time travel and RESTORE:** reading old versions and rolling back safely
- **OPTIMIZE and ZORDER:** compacting files and co-locating rows by city
- **Medallion layers:** Bronze (raw + ingestion timestamp), Silver (completed bookings enriched with hotel details), Gold (bookings and revenue per city)
- **Incremental load:** a single MERGE that updates 150 changed bookings and inserts 50 new ones

## Tools
PySpark, Spark SQL, Delta Lake, Databricks

## File
`StayNest_delta_lakehouse.ipynb`: the notebook, with outputs and notes on each step