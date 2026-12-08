"""Point-in-time joins on Polars DataFrames, backed by the Rust engine."""

from __future__ import annotations

from typing import TYPE_CHECKING

from strata._core import asof_join, entity_key
from strata.features import parse_duration

if TYPE_CHECKING:
    import polars as pl

def _micros(df: "pl.DataFrame", col: str) -> list[int]:
    import polars as pl

    s = df.get_column(col)
    if s.dtype == pl.Datetime or isinstance(s.dtype, pl.Datetime):
        s = s.dt.cast_time_unit("us").dt.replace_time_zone(None).cast(pl.Int64)
    elif s.dtype == pl.Date:
        s = s.cast(pl.Datetime("us")).cast(pl.Int64)
    return s.to_list()


def _keys(df: "pl.DataFrame", col: str) -> list[int]:
    return [entity_key(str(v)) for v in df.get_column(col).to_list()]


def point_in_time_join(
    spine: "pl.DataFrame",
    features: "pl.DataFrame",
    *,
    entity: str,
    ts: str,
    event_time: str = "event_time",
    knowledge_time: str = "knowledge_time",
    columns: list[str] | None = None,
    mode: str = "point_in_time",
    knowledge_cutoff=None,
    ttl: str | None = None,
    strict: bool = False,
    allow_leakage: bool = False,
) -> "pl.DataFrame":
    """Attach to each spine row the feature values known at its time.

    ``spine`` has ``entity`` and ``ts`` columns; ``features`` has ``entity``,
    ``event_time``, ``knowledge_time`` and value columns. Rows with no
    eligible value get nulls.

    Leakage guard: ``mode="latest"`` always leaks restatements into the past,
    and ``mode="as_of_knowledge"`` leaks for any spine row earlier than the
    cutoff. Both are refused unless ``allow_leakage=True``.
    """
    import polars as pl

    cutoff = None
    if knowledge_cutoff is not None:
        cutoff = _micros(pl.DataFrame({"k": [knowledge_cutoff]}), "k")[0]
    spine_ts = _micros(spine, ts)
    if not allow_leakage:
        if mode == "latest":
            raise ValueError("mode 'latest' is not training-safe; pass allow_leakage=True to use it anyway")
        if mode == "as_of_knowledge" and cutoff is not None and any(t < cutoff for t in spine_ts):
            raise ValueError(
                "mode 'as_of_knowledge' is not training-safe for spine rows earlier than the cutoff; "
                "pass allow_leakage=True to use it anyway"
            )

    hits = asof_join(
        _keys(spine, entity),
        spine_ts,
        _keys(features, entity),
        _micros(features, event_time),
        _micros(features, knowledge_time),
        mode=mode,
        knowledge_cutoff=cutoff,
        ttl_micros=parse_duration(ttl) if ttl else None,
        strict=strict,
    )
    value_cols = columns or [c for c in features.columns if c not in (entity, event_time, knowledge_time)]
    picked = features.select(value_cols).with_row_index("__row")
    idx = pl.DataFrame({"__row": hits}, schema={"__row": pl.UInt32})
    values = idx.join(picked, on="__row", how="left", maintain_order="left").drop("__row")
    return pl.concat([spine, values], how="horizontal")
