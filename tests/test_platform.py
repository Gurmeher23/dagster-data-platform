import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

import pandas as pd  # noqa: E402
from dagster import materialize_to_memory  # noqa: E402

from dataplatform import quality  # noqa: E402
from dataplatform.assets import (aggregate, daily_energy_by_region,  # noqa: E402
                                 raw_meter_events, seed_events, validate,
                                 validated_events)
from dataplatform.checks import (raw_is_fresh, raw_keys_not_null,  # noqa: E402
                                 totals_non_negative, validated_no_negative)


def test_quality_rules():
    df = pd.DataFrame({"k": [1, 2], "v": [1.0, -1.0],
                       "ts": pd.to_datetime(["2026-08-08", "2026-08-09"])})
    assert quality.no_null_keys(df, "k")
    assert not quality.no_negative(df, "v")
    assert quality.within_range(pd.DataFrame({"v": [0.5]}), "v", 0, 1)
    assert quality.is_fresh(df, "ts", 7, "2026-08-10")
    assert not quality.is_fresh(df, "ts", 1, "2026-09-01")


def test_validate_drops_bad_rows():
    raw = pd.DataFrame({"meter_id": ["m1", "m2", None],
                        "ts": pd.date_range("2026-08-01", periods=3, freq="h"),
                        "kwh": [1.0, -5.0, 2.0], "region": ["DE", "DE", "DE"]})
    out = validate(raw)
    assert len(out) == 1 and out.iloc[0]["meter_id"] == "m1"


def test_aggregate_sums_per_region_day():
    raw = pd.DataFrame({"meter_id": ["m1", "m2"],
                        "ts": pd.to_datetime(["2026-08-01T00:00", "2026-08-01T01:00"]),
                        "kwh": [1.5, 2.5], "region": ["DE-BW", "DE-BW"]})
    out = aggregate(raw)
    assert float(out.iloc[0]["total_kwh"]) == 4.0


def test_pipeline_materializes_and_all_checks_pass():
    result = materialize_to_memory(
        [raw_meter_events, validated_events, daily_energy_by_region,
         raw_keys_not_null, raw_is_fresh, validated_no_negative, totals_non_negative])
    assert result.success
    evals = result.get_asset_check_evaluations()
    assert len(evals) == 4
    assert all(e.passed for e in evals)
