"""Pure data-quality rules (unit-testable), reused by the Dagster asset checks below."""
from __future__ import annotations

import pandas as pd


def no_null_keys(df: pd.DataFrame, key: str) -> bool:
    return bool(df[key].notna().all())


def no_negative(df: pd.DataFrame, col: str) -> bool:
    return bool((df[col] >= 0).all())


def within_range(df: pd.DataFrame, col: str, lo: float, hi: float) -> bool:
    return bool(df[col].between(lo, hi).all())


def is_fresh(df: pd.DataFrame, ts_col: str, max_age_days: int, ref: str) -> bool:
    """SLA-style freshness: newest row is within max_age_days of the reference date."""
    newest = pd.to_datetime(df[ts_col]).max()
    return (pd.Timestamp(ref) - newest).days <= max_age_days
