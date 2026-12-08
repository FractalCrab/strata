"""Strata: a time-travel feature store.

The Rust engine lives in ``strata._core``; this package is the Python SDK
on top of it.
"""

from strata._core import __version__, asof_join, entity_key
from strata.features import FeatureDef, FeatureRegistry, feature, registry
from strata.join import point_in_time_join

__all__ = [
    "__version__",
    "asof_join",
    "entity_key",
    "feature",
    "FeatureDef",
    "FeatureRegistry",
    "registry",
    "point_in_time_join",
]
