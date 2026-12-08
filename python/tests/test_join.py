import random
from datetime import datetime

import pytest

import strata

pl = pytest.importorskip("polars")


def brute_force(spine_e, spine_t, rec_e, rec_et, rec_kt):
    """Reference: latest event among records known by t; later write wins ties."""
    out = []
    for e, t in zip(spine_e, spine_t):
        best = None
        for i, (re_, et, kt) in enumerate(zip(rec_e, rec_et, rec_kt)):
            if re_ == e and max(et, kt) <= t:
                if best is None or (et, kt, i) > (rec_et[best], rec_kt[best], best):
                    best = i
        out.append(best)
    return out


def test_engine_matches_brute_force_on_random_data():
    rng = random.Random(0)
    for _ in range(200):
        n, m = rng.randint(0, 40), rng.randint(0, 30)
        rec_e = [rng.randint(0, 4) for _ in range(n)]
        rec_et = [rng.randint(0, 50) for _ in range(n)]
        rec_kt = [et + rng.randint(-5, 30) for et in rec_et]
        spine_e = [rng.randint(0, 5) for _ in range(m)]
        spine_t = [rng.randint(-5, 100) for _ in range(m)]
        got = strata.asof_join(spine_e, spine_t, rec_e, rec_et, rec_kt, buckets=rng.randint(1, 8))
        assert got == brute_force(spine_e, spine_t, rec_e, rec_et, rec_kt)


def test_restated_revenue_point_in_time():
    features = pl.DataFrame(
        {
            "ticker": ["ACME", "ACME"],
            "event_time": [datetime(2026, 9, 30)] * 2,
            "knowledge_time": [datetime(2026, 10, 28), datetime(2026, 12, 1)],
            "revenue": [100.0, 97.0],
        }
    )
    spine = pl.DataFrame(
        {
            "ticker": ["ACME", "ACME", "ACME"],
            "ts": [datetime(2026, 10, 1), datetime(2026, 11, 15), datetime(2026, 12, 2)],
        }
    )
    out = strata.point_in_time_join(spine, features, entity="ticker", ts="ts")
    assert out["revenue"].to_list() == [None, 100.0, 97.0]

    # "What did we believe on Nov 15?" The Oct 1 row now sees a value published
    # Oct 28 (after its own time), so the guard refuses it without opt-in.
    kwargs = dict(entity="ticker", ts="ts", mode="as_of_knowledge", knowledge_cutoff=datetime(2026, 11, 15))
    with pytest.raises(ValueError, match="earlier than the cutoff"):
        strata.point_in_time_join(spine, features, **kwargs)
    belief = strata.point_in_time_join(spine, features, allow_leakage=True, **kwargs)
    assert belief["revenue"].to_list() == [100.0, 100.0, 100.0]


def test_latest_mode_requires_opt_in():
    df = pl.DataFrame({"k": ["a"], "ts": [datetime(2026, 1, 1)]})
    feats = pl.DataFrame(
        {"k": ["a"], "event_time": [datetime(2026, 1, 1)], "knowledge_time": [datetime(2026, 1, 1)], "x": [1.0]}
    )
    with pytest.raises(ValueError, match="not training-safe"):
        strata.point_in_time_join(df, feats, entity="k", ts="ts", mode="latest")
    out = strata.point_in_time_join(df, feats, entity="k", ts="ts", mode="latest", allow_leakage=True)
    assert out["x"].to_list() == [1.0]


def test_feature_registry_refuses_silent_redefinition():
    reg = strata.FeatureRegistry()

    @strata.feature(group="user_spend", entity="user_id", ttl="30d", into=reg)
    def avg_spend_30d(tx):
        return tx

    assert reg.get("user_spend", "avg_spend_30d").ttl_micros == 30 * 86_400_000_000

    with pytest.raises(ValueError, match="bump `version`"):

        @strata.feature(group="user_spend", entity="user_id", into=reg)
        def avg_spend_30d(tx):  # noqa: F811 - same name, different code
            return tx * 2


# --- Regression tests for the input-handling fixes -------------------------

from datetime import timedelta, timezone  # noqa: E402

UTC = timezone.utc


def _one_feature(knowledge, *, entity="ACME"):
    return pl.DataFrame(
        {
            "ticker": [entity],
            "event_time": [knowledge],
            "knowledge_time": [knowledge],
            "x": [1.0],
        }
    )


def test_time_zones_compare_instants_not_wall_clocks():
    # Published 10:00 in New York = 14:00 UTC. A 12:00 UTC row is before it.
    published = pl.Series([datetime(2026, 10, 28, 10)]).dt.replace_time_zone("America/New_York")
    features = _one_feature(datetime(2026, 1, 1)).with_columns(
        event_time=published, knowledge_time=published
    )
    spine = pl.DataFrame({"ticker": ["ACME", "ACME"]}).with_columns(
        ts=pl.Series([datetime(2026, 10, 28, 12), datetime(2026, 10, 28, 15)]).dt.replace_time_zone("UTC")
    )
    out = strata.point_in_time_join(spine, features, entity="ticker", ts="ts")
    assert out["x"].to_list() == [None, 1.0]


def test_mixing_zoned_and_naive_times_is_refused():
    features = _one_feature(datetime(2026, 1, 1, tzinfo=UTC))
    spine = pl.DataFrame({"ticker": ["ACME"], "ts": [datetime(2026, 1, 2)]})
    with pytest.raises(ValueError, match="time-zone-aware"):
        strata.point_in_time_join(spine, features, entity="ticker", ts="ts")


def test_nanoseconds_never_reveal_a_value_early():
    # Known 900 ns after the second; the row is at 500 ns. Truncating both to
    # µs would make them equal and leak the value.
    base = datetime(2026, 1, 1)
    known = pl.Series([base]).dt.cast_time_unit("ns") + pl.duration(nanoseconds=900)
    at = pl.Series([base]).dt.cast_time_unit("ns") + pl.duration(nanoseconds=500)
    features = _one_feature(base).with_columns(event_time=known, knowledge_time=known)
    spine = pl.DataFrame({"ticker": ["ACME"]}).with_columns(ts=at)
    out = strata.point_in_time_join(spine, features, entity="ticker", ts="ts")
    assert out["x"].to_list() == [None]


def test_null_entities_are_refused_not_matched():
    features = pl.DataFrame(
        {
            "ticker": [None],
            "event_time": [datetime(2026, 1, 1)],
            "knowledge_time": [datetime(2026, 1, 1)],
            "x": [1.0],
        },
        schema_overrides={"ticker": pl.String},
    )
    spine = pl.DataFrame({"ticker": [None], "ts": [datetime(2026, 1, 2)]}, schema_overrides={"ticker": pl.String})
    with pytest.raises(ValueError, match="null"):
        strata.point_in_time_join(spine, features, entity="ticker", ts="ts")


def test_entity_types_must_match():
    features = _one_feature(datetime(2026, 1, 1)).with_columns(ticker=pl.lit(1, dtype=pl.Int64))
    spine = pl.DataFrame({"ticker": ["1"], "ts": [datetime(2026, 1, 2)]})
    with pytest.raises(TypeError, match="matching"):
        strata.point_in_time_join(spine, features, entity="ticker", ts="ts")
    # Different integer widths are fine.
    spine_int = pl.DataFrame({"ticker": [1], "ts": [datetime(2026, 1, 2)]}, schema_overrides={"ticker": pl.Int32})
    out = strata.point_in_time_join(spine_int, features, entity="ticker", ts="ts")
    assert out["x"].to_list() == [1.0]


def test_tombstones_hide_deleted_values():
    features = pl.DataFrame(
        {
            "ticker": ["ACME", "ACME"],
            "event_time": [datetime(2026, 1, 10)] * 2,
            "knowledge_time": [datetime(2026, 1, 10), datetime(2026, 2, 1)],
            "x": [1.0, None],
            "deleted": [False, True],
        }
    )
    spine = pl.DataFrame({"ticker": ["ACME", "ACME"], "ts": [datetime(2026, 1, 20), datetime(2026, 2, 2)]})
    out = strata.point_in_time_join(spine, features, entity="ticker", ts="ts", tombstone="deleted")
    assert out["x"].to_list() == [1.0, None]
    assert "deleted" not in out.columns


def test_spine_column_clash_is_reported():
    features = _one_feature(datetime(2026, 1, 1))
    spine = pl.DataFrame({"ticker": ["ACME"], "ts": [datetime(2026, 1, 2)], "x": [0.0]})
    with pytest.raises(ValueError, match="already has"):
        strata.point_in_time_join(spine, features, entity="ticker", ts="ts")


def test_engine_refuses_leaky_modes_itself():
    # The guard lives in Rust, so calling the engine directly is also safe.
    with pytest.raises(ValueError, match="not training-safe"):
        strata.asof_join([1], [10], [1], [5], [5], mode="latest")
    assert strata.asof_join([1], [10], [1], [5], [5], mode="latest", allow_leakage=True) == [0]


def test_many_entities_never_mix():
    n = 5_000
    ids = [f"user_{i}" for i in range(n)]
    features = pl.DataFrame(
        {
            "user": ids,
            "event_time": [datetime(2026, 1, 1)] * n,
            "knowledge_time": [datetime(2026, 1, 1)] * n,
            "x": list(range(n)),
        }
    )
    spine = pl.DataFrame({"user": list(reversed(ids)), "ts": [datetime(2026, 1, 2)] * n})
    out = strata.point_in_time_join(spine, features, entity="user", ts="ts")
    assert out["x"].to_list() == list(reversed(range(n)))
