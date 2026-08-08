# dagster-data-platform

A **Dagster-orchestrated data platform**: software-defined assets that **ingest -> validate ->
aggregate** meter-reading events into a **DuckDB warehouse**, with **Dagster asset-checks** as the
data-reliability layer (null-key, freshness/SLA, a **blocking** no-negative check, non-negative
totals). It mirrors a *Data-Fabric* stack, orchestration + dbt-style transforms + warehouse storage
+ monitoring/SLA-style checks on every asset.

## Why I built it

My other data repos cover batch ELT ([geo-energy-pipeline](https://github.com/Gurmeher23/geo-energy-pipeline),
dbt star-schema) and incremental streaming
([stream-to-warehouse](https://github.com/Gurmeher23/stream-to-warehouse), watermark + idempotent
upsert). This one adds the piece a modern platform team runs on: **Dagster** as the orchestrator,
with **data quality expressed as first-class, blocking asset checks** so bad data cannot propagate,
the reliability/SLA discipline a data platform lives or dies on.

## What it demonstrates

- **Dagster software-defined assets** with explicit lineage (raw -> validated -> daily model).
- **Data-quality as asset checks** (Dagster's reliability primitive): null-key, **freshness/SLA**,
  a **blocking** no-negative gate, and aggregate sanity, evaluated on every run.
- **Warehouse storage** (DuckDB; swap the resource for Postgres/BigQuery in prod).
- **dbt-ready**: the transform assets map 1:1 to dbt models via `dagster-dbt`.
- **Pure, unit-tested transforms** (validate/aggregate/quality) plus an end-to-end
  `materialize_to_memory` test that asserts all four asset checks pass.

## Run it

```bash
pip install -r requirements.txt
pytest -q
dagster dev -m dataplatform.definitions      # open the Dagster UI, materialize the assets + checks
```

## Tech

Python 3.12 - Dagster (assets + asset checks) - DuckDB warehouse - pandas - dbt-ready
(dagster-dbt) - pytest. Production: swap DuckDB -> Postgres/BigQuery, seed source -> Kafka/PubSub.
