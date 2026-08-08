"""Dagster asset checks = the data-reliability layer (monitoring / SLA / data-quality).
A blocking check that fails stops bad data from propagating downstream."""
from __future__ import annotations

import pandas as pd
from dagster import AssetCheckResult, asset_check

from . import quality
from .assets import daily_energy_by_region, raw_meter_events, validated_events


@asset_check(asset=raw_meter_events, description="No null meter_id in ingested data.")
def raw_keys_not_null(raw_meter_events: pd.DataFrame):
    ok = quality.no_null_keys(raw_meter_events, "meter_id")
    return AssetCheckResult(passed=ok, metadata={"rows": len(raw_meter_events)})


@asset_check(asset=raw_meter_events, description="SLA freshness: newest event within 7 days.")
def raw_is_fresh(raw_meter_events: pd.DataFrame):
    ok = quality.is_fresh(raw_meter_events, "ts", 7, "2026-08-09")
    return AssetCheckResult(passed=ok)


@asset_check(asset=validated_events, blocking=True,
             description="Blocking: no negative kwh survives validation.")
def validated_no_negative(validated_events: pd.DataFrame):
    ok = quality.no_negative(validated_events, "kwh")
    return AssetCheckResult(passed=ok, metadata={"rows": len(validated_events)})


@asset_check(asset=daily_energy_by_region, description="Aggregated totals are non-negative.")
def totals_non_negative(daily_energy_by_region: pd.DataFrame):
    ok = quality.no_negative(daily_energy_by_region, "total_kwh")
    return AssetCheckResult(passed=ok)
