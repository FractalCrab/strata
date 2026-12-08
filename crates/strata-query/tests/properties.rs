//! Property tests: on random inputs, every implementation equals the
//! brute-force oracle, and no result ever comes from the future.

use proptest::prelude::*;
use strata_core::{EntityKey, JoinOptions, ReadMode, Record, SpineRow, Timestamp};
use strata_query::{asof_join, asof_join_parallel, oracle::asof_join_bruteforce};

// Small domains on purpose: they force ties, collisions and empty matches.
fn record() -> impl Strategy<Value = Record> {
    (
        0u64..5,
        0i64..50,
        0i64..50,
        any::<bool>(),
        proptest::bool::weighted(0.1),
    )
        .prop_map(|(e, et, delay, late, tomb)| {
            // Most records are known after they happen; some "forecasts" are
            // known before their event time, to exercise known_at = max(..).
            let kt = if late { et + delay } else { et - delay / 5 };
            Record {
                entity: EntityKey(e),
                event_time: Timestamp(et),
                knowledge_time: Timestamp(kt),
                tombstone: tomb,
                row: 0,
            }
        })
}

fn spine_row() -> impl Strategy<Value = SpineRow> {
    (0u64..6, -5i64..110).prop_map(|(e, t)| SpineRow::new(EntityKey(e), Timestamp(t)))
}

fn options() -> impl Strategy<Value = JoinOptions> {
    let mode = prop_oneof![
        Just(ReadMode::PointInTime),
        Just(ReadMode::Latest),
        (0i64..110).prop_map(|k| ReadMode::AsOfKnowledge(Timestamp(k))),
    ];
    (mode, proptest::option::of(0i64..40), any::<bool>()).prop_map(|(mode, ttl_micros, strict)| {
        JoinOptions {
            mode,
            ttl_micros,
            strict,
            allow_leakage: false,
        }
    })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(2000))]

    #[test]
    fn sweep_and_parallel_match_the_oracle(
        records in proptest::collection::vec(record(), 0..60),
        spine in proptest::collection::vec(spine_row(), 0..40),
        opts in options(),
        buckets in 1u16..8,
    ) {
        let expected = asof_join_bruteforce(&spine, &records, &opts);
        prop_assert_eq!(&asof_join(&spine, &records, &opts), &expected);
        prop_assert_eq!(&asof_join_parallel(&spine, &records, &opts, buckets), &expected);
    }

    #[test]
    fn point_in_time_never_returns_the_future(
        records in proptest::collection::vec(record(), 0..60),
        spine in proptest::collection::vec(spine_row(), 0..40),
        strict in any::<bool>(),
    ) {
        let opts = JoinOptions { strict, ..JoinOptions::point_in_time() };
        for (row, hit) in spine.iter().zip(asof_join(&spine, &records, &opts)) {
            if let Some(i) = hit {
                let r = &records[i];
                prop_assert_eq!(r.entity, row.entity);
                prop_assert!(r.known_at() <= row.ts, "leak: known {:?} > t {:?}", r.known_at(), row.ts);
                prop_assert!(r.event_time <= row.ts);
            }
        }
    }
}
