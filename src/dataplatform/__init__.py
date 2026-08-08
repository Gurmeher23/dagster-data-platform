"""dagster-data-platform: a Dagster-orchestrated data platform (ingest -> validate ->
aggregate -> DuckDB warehouse) with data-quality ASSET CHECKS for reliability. Mirrors a
Data-Fabric stack: Dagster orchestration, dbt-style transforms, warehouse storage, and
monitoring/SLA-style checks on every asset."""
