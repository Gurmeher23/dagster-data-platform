"""The Dagster code location: assets + their data-quality checks, ready for `dagster dev`."""
from dagster import Definitions

from .assets import daily_energy_by_region, raw_meter_events, validated_events
from .checks import (raw_is_fresh, raw_keys_not_null, totals_non_negative,
                     validated_no_negative)

defs = Definitions(
    assets=[raw_meter_events, validated_events, daily_energy_by_region],
    asset_checks=[raw_keys_not_null, raw_is_fresh, validated_no_negative, totals_non_negative],
)
