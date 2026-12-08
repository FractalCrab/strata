"""Feature definitions as code.

    @feature(group="user_spend", entity="user_id", ttl="30d", version=1)
    def avg_spend_30d(transactions: pl.LazyFrame) -> pl.LazyFrame:
        ...

The decorator records the definition in a registry. Materialisation (phase 3)
runs each definition with Polars and writes the result to Strata, stamping
event and knowledge times, so every value is traceable to the exact code
version that produced it.
"""

from __future__ import annotations

import hashlib
import inspect
import re
from dataclasses import dataclass, field
from typing import Callable

_DURATION = re.compile(r"^(\d+)(us|ms|s|m|h|d)$")
_MICROS = {"us": 1, "ms": 1_000, "s": 1_000_000, "m": 60_000_000, "h": 3_600_000_000, "d": 86_400_000_000}


def parse_duration(text: str) -> int:
    """'30d' -> microseconds."""
    m = _DURATION.match(text.strip())
    if not m:
        raise ValueError(f"bad duration {text!r}; use e.g. '500ms', '15m', '30d'")
    return int(m.group(1)) * _MICROS[m.group(2)]


@dataclass(frozen=True)
class FeatureDef:
    """A registered feature."""

    name: str
    group: str
    entity: str
    version: int
    ttl_micros: int | None
    fn: Callable = field(compare=False, repr=False)
    code_hash: str = ""

    @property
    def ref(self) -> str:
        """Fully qualified name: ``group:name@vN``."""
        return f"{self.group}:{self.name}@v{self.version}"


class FeatureRegistry:
    """Holds feature definitions; refuses silent redefinitions."""

    def __init__(self) -> None:
        self._defs: dict[tuple[str, str, int], FeatureDef] = {}

    def register(self, d: FeatureDef) -> None:
        key = (d.group, d.name, d.version)
        old = self._defs.get(key)
        if old is not None and old.code_hash != d.code_hash:
            raise ValueError(
                f"{d.ref} already registered with different code; bump `version` when logic changes"
            )
        self._defs[key] = d

    def get(self, group: str, name: str, version: int | None = None) -> FeatureDef:
        matches = [d for (g, n, _), d in self._defs.items() if g == group and n == name]
        if version is not None:
            matches = [d for d in matches if d.version == version]
        if not matches:
            raise KeyError(f"{group}:{name}")
        return max(matches, key=lambda d: d.version)

    def __iter__(self):
        return iter(sorted(self._defs.values(), key=lambda d: d.ref))

    def __len__(self) -> int:
        return len(self._defs)


registry = FeatureRegistry()


def feature(
    *,
    group: str,
    entity: str,
    version: int = 1,
    ttl: str | None = None,
    name: str | None = None,
    into: FeatureRegistry | None = None,
):
    """Register a function as a versioned feature definition."""

    def wrap(fn: Callable) -> Callable:
        try:
            source = inspect.getsource(fn)
        except (OSError, TypeError):
            source = fn.__qualname__
        d = FeatureDef(
            name=name or fn.__name__,
            group=group,
            entity=entity,
            version=version,
            ttl_micros=parse_duration(ttl) if ttl else None,
            fn=fn,
            code_hash=hashlib.sha256(source.encode()).hexdigest()[:16],
        )
        (into if into is not None else registry).register(d)
        fn.strata_feature = d
        return fn

    return wrap
