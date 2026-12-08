"""Point-in-time joins on Polars DataFrames, backed by the Rust engine."""

from __future__ import annotations

import datetime as _dt
from typing import TYPE_CHECKING

from strata._core import asof_join
from strata.features import parse_duration

if TYPE_CHECKING:
    import polars as pl

_NAIVE, _AWARE = "naive", "aware"


def _time_kind(dtype: "pl.DataType") -> str | None:
    """'aware' for zoned datetimes, 'naive' for naive ones and dates, None for raw ints."""
    import polars as pl

    if isinstance(dtype, pl.Datetime):
        return _AWARE if dtype.time_zone is not None else _NAIVE
    if dtype == pl.Date:
        return _NAIVE
    return None


def _micros(s: "pl.Series", name: str, *, ceil: bool) -> list[int]:
    """A time column as µs since the epoch, UTC.

    Zoned datetimes are converted by instant (their physical value is UTC),
    never by wall clock. Naive datetimes and dates are taken to be UTC.
    Integers are taken to be µs already. Sub-µs values are rounded up for
    event/knowledge times (``ceil``) and down for spine times, so rounding
    can hide a value for a nanosecond but never reveal one early.
    """
    import polars as pl

    if s.null_count():
        raise ValueError(f"column {name!r} has {s.null_count()} null value(s); every row needs a time")
    dtype = s.dtype
    if isinstance(dtype, pl.Datetime):
        raw = s.to_physical()
        if dtype.time_unit == "ns":
            raw = -((-raw) // 1_000) if ceil else raw // 1_000
        elif dtype.time_unit == "ms":
            raw = raw * 1_000
    elif dtype == pl.Date:
        raw = s.to_physical().cast(pl.Int64) * 86_400_000_000
    elif dtype.is_integer():
        raw = s.cast(pl.Int64)
    else:
        raise TypeError(f"column {name!r} has type {dtype}; expected a datetime, date or integer µs")
    return raw.cast(pl.Int64).to_list()


def _check_time_kinds(columns: dict[str, "pl.DataType"], cutoff) -> None:
    """Refuse to compare zoned with naive times: the offset would be a guess."""
    kinds = {name: k for name, dt in columns.items() if (k := _time_kind(dt)) is not None}
    if isinstance(cutoff, _dt.datetime):
        kinds["knowledge_cutoff"] = _AWARE if cutoff.tzinfo is not None else _NAIVE
    if len(set(kinds.values())) > 1:
        aware = sorted(n for n, k in kinds.items() if k == _AWARE)
        naive = sorted(n for n, k in kinds.items() if k == _NAIVE)
        raise ValueError(
            f"cannot compare time-zone-aware {aware} with naive {naive}; "
            "convert them all to UTC (or all to naive UTC) first"
        )


def _entity_codes(spine: "pl.Series", features: "pl.Series", name: str) -> tuple[list[int], list[int]]:
    """Dense integer codes for entity values, shared by both sides.

    Exact matching on the values themselves: no hashing, so two different
    ids can never collide. Feature rows for entities the spine never asks
    about all get one spare code.
    """
    import polars as pl

    for side, s in (("spine", spine), ("features", features)):
        if s.null_count():
            raise ValueError(f"entity column {name!r} in {side} has {s.null_count()} null value(s)")

    def kind(dtype) -> str:
        if dtype.is_integer():
            return "int"
        if dtype in (pl.String, pl.Categorical) or isinstance(dtype, (pl.Categorical, pl.Enum)):
            return "str"
        return "other"

    ks, kf = kind(spine.dtype), kind(features.dtype)
    if "other" in (ks, kf) or ks != kf:
        raise TypeError(
            f"entity column {name!r} is {spine.dtype} in spine and {features.dtype} in features; "
            "use matching integer or string types"
        )
    target = pl.Int64 if ks == "int" else pl.String
    spine, features = spine.cast(target), features.cast(target)

    uniq = spine.unique().to_frame("v").with_row_index("code")
    spare = uniq.height

    def codes(s: "pl.Series") -> list[int]:
        joined = s.to_frame("v").join(uniq, on="v", how="left", maintain_order="left")
        return joined.get_column("code").fill_null(spare).cast(pl.Int64).to_list()

    return codes(spine), codes(features)


def point_in_time_join(
    spine: "pl.DataFrame",
    features: "pl.DataFrame",
    *,
    entity: str,
    ts: str,
    event_time: str = "event_time",
    knowledge_time: str = "knowledge_time",
    tombstone: str | None = None,
    columns: list[str] | None = None,
    mode: str = "point_in_time",
    knowledge_cutoff=None,
    ttl: str | None = None,
    strict: bool = False,
    allow_leakage: bool = False,
) -> "pl.DataFrame":
    """Attach to each spine row the feature values known at its time.

    ``spine`` has ``entity`` and ``ts`` columns; ``features`` has ``entity``,
    ``event_time``, ``knowledge_time`` and value columns, plus an optional
    boolean ``tombstone`` column marking deletions. Rows with no eligible
    value get nulls.

    Times may be zoned datetimes, naive datetimes (taken as UTC), dates, or
    integer µs since the epoch, but zoned and naive cannot be mixed.

    Leakage guard: ``mode="latest"`` always leaks restatements into the past,
    and ``mode="as_of_knowledge"`` leaks for any spine row earlier than the
    cutoff. Both are refused unless ``allow_leakage=True``.
    """
    import polars as pl

    for frame, cols, side in (
        (spine, [entity, ts], "spine"),
        (features, [entity, event_time, knowledge_time] + ([tombstone] if tombstone else []), "features"),
    ):
        missing = [c for c in cols if c not in frame.columns]
        if missing:
            raise ValueError(f"{side} is missing column(s) {missing}")

    reserved = {entity, event_time, knowledge_time, tombstone}
    value_cols = columns if columns is not None else [c for c in features.columns if c not in reserved]
    bad = [c for c in value_cols if c in reserved or c not in features.columns]
    if bad:
        raise ValueError(f"columns {bad} are not value columns of features")
    clash = [c for c in value_cols if c in spine.columns]
    if clash:
        raise ValueError(f"spine already has column(s) {clash}; rename them or pass columns=[...]")

    _check_time_kinds(
        {
            ts: spine.schema[ts],
            event_time: features.schema[event_time],
            knowledge_time: features.schema[knowledge_time],
        },
        knowledge_cutoff,
    )
    cutoff = None
    if knowledge_cutoff is not None:
        cutoff = _micros(pl.Series("knowledge_cutoff", [knowledge_cutoff]), "knowledge_cutoff", ceil=False)[0]

    tomb = None
    if tombstone is not None:
        t = features.get_column(tombstone)
        if t.dtype != pl.Boolean:
            raise TypeError(f"tombstone column {tombstone!r} must be boolean, got {t.dtype}")
        tomb = t.fill_null(False).to_list()

    spine_codes, feature_codes = _entity_codes(spine.get_column(entity), features.get_column(entity), entity)
    hits = asof_join(
        spine_codes,
        _micros(spine.get_column(ts), ts, ceil=False),
        feature_codes,
        _micros(features.get_column(event_time), event_time, ceil=True),
        _micros(features.get_column(knowledge_time), knowledge_time, ceil=True),
        rec_tombstone=tomb,
        mode=mode,
        knowledge_cutoff=cutoff,
        ttl_micros=parse_duration(ttl) if ttl else None,
        strict=strict,
        allow_leakage=allow_leakage,
    )
    picked = features.select(value_cols).with_row_index("__row")
    idx = pl.DataFrame({"__row": hits}, schema={"__row": pl.UInt32})
    values = idx.join(picked, on="__row", how="left", maintain_order="left").drop("__row")
    return pl.concat([spine, values], how="horizontal")
