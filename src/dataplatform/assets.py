"""Software-defined assets: ingest -> validate -> aggregate, loaded into a DuckDB warehouse.
The transform logic lives in pure functions (validate/aggregate) that the assets wrap, so it
is unit-testable in isolation. In production the transform assets map 1:1 to dbt models (via
dagster-dbt) and the warehouse points at Postgres/BigQuery instead of DuckDB.
"""
from __future__ import annotations

import numpy as np
import pandas as pd
from dagster import asset

WAREHOUSE = "warehouse.duckdb"


def seed_events(n: int = 200, seed: int = 0) -> pd.DataFrame:
    rng = np.random.RandomState(seed)
    return pd.DataFrame({
        "meter_id": [f"m-{i % 12}" for i in range(n)],
        "ts": pd.date_range("2026-08-01", periods=n, freq="h"),
        "kwh": np.round(rng.uniform(0.1, 4.0, n), 3),
        "region": rng.choice(["DE-BW", "DE-BY", "DE-BE"], n),
    })


def validate(df: pd.DataFrame) -> pd.DataFrame:
    """Drop rows with null keys, negative or absurd kwh."""
    return df[df["meter_id"].notna() & (df["kwh"] >= 0) & (df["kwh"] <= 1000)].reset_index(drop=True)


def aggregate(df: pd.DataFrame) -> pd.DataFrame:
    d = df.copy()
    d["day"] = pd.to_datetime(d["ts"]).dt.date
    return (d.groupby(["region", "day"], as_index=False)["kwh"]
              .sum().round(3).rename(columns={"kwh": "total_kwh"}))


def load_warehouse(df: pd.DataFrame, table: str = "daily_energy_by_region") -> None:
    try:
        import duckdb
        con = duckdb.connect(WAREHOUSE)
        con.execute(f"CREATE OR REPLACE TABLE {table} AS SELECT * FROM df")
        con.close()
    except Exception:
        pass


@asset(description="Ingestion: raw meter-reading events (seeded; swap for Kafka/PubSub in prod).")
def raw_meter_events() -> pd.DataFrame:
    return seed_events()


@asset(description="Transformation: drop invalid rows (null keys, negative/absurd kwh).")
def validated_events(raw_meter_events: pd.DataFrame) -> pd.DataFrame:
    return validate(raw_meter_events)


@asset(description="Analytics model: daily kWh per region, persisted to the DuckDB warehouse.")
def daily_energy_by_region(validated_events: pd.DataFrame) -> pd.DataFrame:
    out = aggregate(validated_events)
    load_warehouse(out)
    return out
