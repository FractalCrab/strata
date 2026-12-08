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
