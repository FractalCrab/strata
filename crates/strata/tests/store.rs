//! End-to-end tests of the offline store and point-in-time reads.

use object_store::{ObjectStore, ObjectStoreExt, PutPayload, path::Path};
use proptest::prelude::*;
use std::sync::Arc;
use std::time::Duration;
use strata::arrow::array::{
    ArrayRef, AsArray, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampMicrosecondArray,
};
use strata::arrow::datatypes::{DataType, Float64Type, Int64Type};
use strata::prelude::*;
use strata::query::oracle::asof_join_bruteforce;
use strata::storage::{OfflineStore, ScanFilter};

const DAY: i64 = Timestamp::MICROS_PER_DAY;

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap()
}

fn group(name: &str) -> GroupMeta {
    GroupMeta::new(
        name,
        "ticker",
        4,
        vec![("revenue".into(), DataType::Float64)],
    )
    .unwrap()
}

fn ts(values: Vec<i64>) -> ArrayRef {
    Arc::new(TimestampMicrosecondArray::from(values).with_timezone("UTC"))
}

/// Rows of (ticker, event day, knowledge day, revenue).
fn batch(rows: &[(&str, i64, i64, Option<f64>)]) -> RecordBatch {
    RecordBatch::try_from_iter([
        (
            "ticker",
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.0))) as ArrayRef,
        ),
        ("event_time", ts(rows.iter().map(|r| r.1 * DAY).collect())),
        (
            "knowledge_time",
            ts(rows.iter().map(|r| r.2 * DAY).collect()),
        ),
        (
            "revenue",
            Arc::new(Float64Array::from(
                rows.iter().map(|r| r.3).collect::<Vec<_>>(),
            )) as ArrayRef,
        ),
    ])
    .unwrap()
}

fn spine(rows: &[(&str, i64)]) -> RecordBatch {
    RecordBatch::try_from_iter([
        (
            "ticker",
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.0))) as ArrayRef,
        ),
        ("ts", ts(rows.iter().map(|r| r.1 * DAY).collect())),
    ])
    .unwrap()
}

fn revenue(out: &RecordBatch) -> Vec<Option<f64>> {
    out.column_by_name("revenue")
        .unwrap()
        .as_primitive::<Float64Type>()
        .iter()
        .collect()
}

async fn restated(store: &Strata) {
    store.create_group(group("fundamentals")).await.unwrap();
    // Q3 revenue (day 273) published day 301 as 100, restated day 335 as 97.
    store
        .write(
            "fundamentals",
            &batch(&[("ACME", 273, 301, Some(100.0))]),
            &WriteOptions::default(),
        )
        .await
        .unwrap();
    store
        .write(
            "fundamentals",
            &batch(&[("ACME", 273, 335, Some(97.0))]),
            &WriteOptions::default(),
        )
        .await
        .unwrap();
}

#[test]
fn restatement_end_to_end_on_local_disk() {
    rt().block_on(async {
        let dir = std::env::temp_dir().join(format!("strata-e2e-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        restated(&Strata::open(dir.to_str().unwrap()).unwrap()).await;

        // Reopen: everything comes from disk.
        let store = Strata::open(&format!("file://{}", dir.display())).unwrap();
        let q = spine(&[("ACME", 290), ("ACME", 319), ("ACME", 336), ("OTHER", 336)]);
        let out = store
            .get_historical("fundamentals", &q, &HistoricalOptions::default())
            .await
            .unwrap();
        assert_eq!(revenue(&out), vec![None, Some(100.0), Some(97.0), None]);
        assert_eq!(out.schema().metadata()[strata::SNAPSHOT_METADATA_KEY], "3");

        // The catalog version before the restatement reproduces the old training set.
        let pinned = HistoricalOptions {
            snapshot: Some(2),
            ..Default::default()
        };
        let out = store
            .get_historical("fundamentals", &q, &pinned)
            .await
            .unwrap();
        assert_eq!(revenue(&out), vec![None, Some(100.0), Some(100.0), None]);
        std::fs::remove_dir_all(dir).unwrap();
    });
}

#[test]
fn leaky_modes_need_opt_in() {
    rt().block_on(async {
        let store = Strata::in_memory();
        restated(&store).await;
        let q = spine(&[("ACME", 290)]);
        let latest = HistoricalOptions {
            join: JoinOptions::point_in_time().with_mode(ReadMode::Latest),
            ..Default::default()
        };
        let err = store
            .get_historical("fundamentals", &q, &latest)
            .await
            .unwrap_err();
        assert!(matches!(err, StrataError::LeakageRefused(_)));

        let belief = HistoricalOptions {
            join: JoinOptions::point_in_time()
                .with_mode(ReadMode::AsOfKnowledge(Timestamp(320 * DAY)))
                .allow_leakage(),
            ..Default::default()
        };
        let out = store
            .get_historical("fundamentals", &q, &belief)
            .await
            .unwrap();
        assert_eq!(revenue(&out), vec![Some(100.0)]);
    });
}

#[test]
fn identical_versions_resolve_to_the_later_write_even_after_compaction() {
    rt().block_on(async {
        let store = Strata::in_memory();
        store.create_group(group("g")).await.unwrap();
        for v in [1.0, 2.0, 3.0] {
            store
                .write(
                    "g",
                    &batch(&[("ACME", 10, 10, Some(v))]),
                    &WriteOptions::default(),
                )
                .await
                .unwrap();
        }
        let q = spine(&[("ACME", 10)]);
        let before = store
            .get_historical("g", &q, &HistoricalOptions::default())
            .await
            .unwrap();
        assert_eq!(revenue(&before), vec![Some(3.0)]);

        let report = store.compact("g", 1_000).await.unwrap();
        assert_eq!((report.jobs, report.merged_segments), (1, 3));
        let snap = store.offline().snapshot(None).await.unwrap();
        assert_eq!(snap.segments_of("g").count(), 1);

        // A newer write lands after the compacted segment with the same key.
        store
            .write(
                "g",
                &batch(&[("ACME", 10, 10, Some(4.0))]),
                &WriteOptions::default(),
            )
            .await
            .unwrap();
        let after = store
            .get_historical("g", &q, &HistoricalOptions::default())
            .await
            .unwrap();
        assert_eq!(revenue(&after), vec![Some(4.0)]);
    });
}

#[test]
fn tombstones_and_ttl_through_storage() {
    rt().block_on(async {
        let store = Strata::in_memory();
        store.create_group(group("g")).await.unwrap();
        store
            .write(
                "g",
                &batch(&[("ACME", 10, 10, Some(1.0))]),
                &WriteOptions::default(),
            )
            .await
            .unwrap();
        let mut delete = batch(&[("ACME", 10, 50, None)]);
        delete = RecordBatch::try_from_iter(
            delete
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .zip(delete.columns().iter().cloned())
                .chain([(
                    "tombstone".to_string(),
                    Arc::new(BooleanArray::from(vec![true])) as ArrayRef,
                )]),
        )
        .unwrap();
        store
            .write("g", &delete, &WriteOptions::default())
            .await
            .unwrap();

        let q = spine(&[("ACME", 40), ("ACME", 60)]);
        let out = store
            .get_historical("g", &q, &HistoricalOptions::default())
            .await
            .unwrap();
        assert_eq!(revenue(&out), vec![Some(1.0), None]);

        let ttl = HistoricalOptions {
            join: JoinOptions::point_in_time().with_ttl_micros(20 * DAY),
            ..Default::default()
        };
        let out = store
            .get_historical("g", &spine(&[("ACME", 20), ("ACME", 40)]), &ttl)
            .await
            .unwrap();
        assert_eq!(revenue(&out), vec![Some(1.0), None]);
    });
}

#[test]
fn integer_entity_ids_match_their_decimal_strings() {
    rt().block_on(async {
        let store = Strata::in_memory();
        let meta = GroupMeta::new("u", "user_id", 4, vec![("x".into(), DataType::Int64)]).unwrap();
        store.create_group(meta).await.unwrap();
        let data = RecordBatch::try_from_iter([
            (
                "user_id",
                Arc::new(Int64Array::from(vec![42, 7])) as ArrayRef,
            ),
            (
                "event_time",
                Arc::new(Int64Array::from(vec![5, 5])) as ArrayRef,
            ),
            (
                "knowledge_time",
                Arc::new(Int64Array::from(vec![5, 5])) as ArrayRef,
            ),
            ("x", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef),
        ])
        .unwrap();
        store
            .write("u", &data, &WriteOptions::default())
            .await
            .unwrap();
        let q = RecordBatch::try_from_iter([
            (
                "user_id",
                Arc::new(StringArray::from(vec!["7", "42"])) as ArrayRef,
            ),
            ("ts", Arc::new(Int64Array::from(vec![10, 10])) as ArrayRef),
        ])
        .unwrap();
        let out = store
            .get_historical("u", &q, &HistoricalOptions::default())
            .await
            .unwrap();
        let x: Vec<_> = out
            .column_by_name("x")
            .unwrap()
            .as_primitive::<Int64Type>()
            .iter()
            .collect();
        assert_eq!(x, vec![Some(2), Some(1)]);
    });
}

#[test]
fn bad_writes_and_queries_are_rejected() {
    rt().block_on(async {
        let store = Strata::in_memory();
        store.create_group(group("g")).await.unwrap();
        let w = WriteOptions::default();
        let good = batch(&[("ACME", 1, 1, Some(1.0))]);
        let with = |name: &str, col: ArrayRef| {
            let mut fields: Vec<(String, ArrayRef)> = good
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .zip(good.columns().iter().cloned())
                .filter(|(n, _)| n != name)
                .collect();
            fields.push((name.to_string(), col));
            RecordBatch::try_from_iter(fields).unwrap()
        };
        let without = |name: &str| {
            let idx = good.schema().index_of(name).unwrap();
            let mut b = good.clone();
            b.remove_column(idx);
            b
        };
        // Typo'd feature column.
        let typo = with("revnue", Arc::new(Float64Array::from(vec![1.0])));
        assert!(matches!(
            store.write("g", &typo, &w).await,
            Err(StrataError::SchemaMismatch(_))
        ));
        // Missing feature.
        assert!(store.write("g", &without("revenue"), &w).await.is_err());
        // Missing knowledge time.
        assert!(
            store
                .write("g", &without("knowledge_time"), &w)
                .await
                .is_err()
        );
        // Null entity.
        let nulls = with("ticker", Arc::new(StringArray::from(vec![None::<&str>])));
        assert!(store.write("g", &nulls, &w).await.is_err());
        // Lossy type.
        let text = with("revenue", Arc::new(StringArray::from(vec!["1.0"])));
        assert!(matches!(
            store.write("g", &text, &w).await,
            Err(StrataError::SchemaMismatch(_))
        ));
        // Unknown group.
        assert!(matches!(
            store.write("nope", &good, &w).await,
            Err(StrataError::NotFound(_))
        ));
        // Nothing was committed by any of these.
        assert_eq!(store.offline().snapshot(None).await.unwrap().version, 1);

        // A spine that already has a feature's name.
        store.write("g", &good, &w).await.unwrap();
        let clash = RecordBatch::try_from_iter([
            (
                "ticker",
                Arc::new(StringArray::from(vec!["ACME"])) as ArrayRef,
            ),
            ("ts", ts(vec![DAY])),
            (
                "revenue",
                Arc::new(Float64Array::from(vec![0.0])) as ArrayRef,
            ),
        ])
        .unwrap();
        assert!(
            store
                .get_historical("g", &clash, &HistoricalOptions::default())
                .await
                .is_err()
        );
        // A spine with a null time.
        let null_ts = RecordBatch::try_from_iter([
            (
                "ticker",
                Arc::new(StringArray::from(vec!["ACME"])) as ArrayRef,
            ),
            (
                "ts",
                Arc::new(TimestampMicrosecondArray::from(vec![None])) as ArrayRef,
            ),
        ])
        .unwrap();
        assert!(
            store
                .get_historical("g", &null_ts, &HistoricalOptions::default())
                .await
                .is_err()
        );
    });
}

#[test]
fn write_ids_make_retries_idempotent() {
    rt().block_on(async {
        let store = Strata::in_memory();
        store.create_group(group("g")).await.unwrap();
        let opts = WriteOptions {
            write_id: Some("job-2026-12-08".into()),
        };
        let data = batch(&[("ACME", 1, 1, Some(1.0)), ("BETA", 1, 1, Some(2.0))]);
        let first = store.write("g", &data, &opts).await.unwrap();
        assert!(!first.duplicate);
        let again = store.write("g", &data, &opts).await.unwrap();
        assert!(again.duplicate);
        // Still a duplicate after compaction merged the segments.
        store.compact("g", 1_000).await.unwrap();
        assert!(store.write("g", &data, &opts).await.unwrap().duplicate);
        let scanned = store
            .offline()
            .scan(
                &store.offline().snapshot(None).await.unwrap(),
                "g",
                &ScanFilter::default(),
            )
            .await
            .unwrap();
        assert_eq!(scanned.num_rows(), 2);
    });
}

#[test]
fn concurrent_writers_all_land() {
    rt().block_on(async {
        let store = Strata::in_memory();
        store.create_group(group("g")).await.unwrap();
        let tasks: Vec<_> = (0..12)
            .map(|i| {
                let store = store.clone();
                tokio::spawn(async move {
                    let name = format!("T{i}");
                    let data = batch(&[(name.as_str(), i, i, Some(i as f64))]);
                    store
                        .write("g", &data, &WriteOptions::default())
                        .await
                        .unwrap()
                })
            })
            .collect();
        let mut versions = Vec::new();
        for t in tasks {
            versions.push(t.await.unwrap().version);
        }
        versions.sort_unstable();
        versions.dedup();
        assert_eq!(versions.len(), 12, "every write got its own commit");
        let snap = store.offline().snapshot(None).await.unwrap();
        let scanned = store
            .offline()
            .scan(&snap, "g", &ScanFilter::default())
            .await
            .unwrap();
        assert_eq!(scanned.num_rows(), 12);
    });
}

#[test]
fn schema_evolution_reads_old_segments_with_nulls() {
    rt().block_on(async {
        let store = Strata::in_memory();
        store.create_group(group("g")).await.unwrap();
        store
            .write(
                "g",
                &batch(&[("ACME", 1, 1, Some(1.0))]),
                &WriteOptions::default(),
            )
            .await
            .unwrap();
        store
            .offline()
            .evolve_group("g", vec![("margin".into(), DataType::Float64)])
            .await
            .unwrap();
        // Old-shaped writes are now missing a feature.
        let old_shape = batch(&[("BETA", 1, 1, Some(2.0))]);
        assert!(
            store
                .write("g", &old_shape, &WriteOptions::default())
                .await
                .is_err()
        );
        let new_shape = RecordBatch::try_from_iter(
            old_shape
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .zip(old_shape.columns().iter().cloned())
                .chain([(
                    "margin".to_string(),
                    Arc::new(Float64Array::from(vec![0.5])) as ArrayRef,
                )]),
        )
        .unwrap();
        store
            .write("g", &new_shape, &WriteOptions::default())
            .await
            .unwrap();

        let out = store
            .get_historical(
                "g",
                &spine(&[("ACME", 5), ("BETA", 5)]),
                &HistoricalOptions::default(),
            )
            .await
            .unwrap();
        assert_eq!(revenue(&out), vec![Some(1.0), Some(2.0)]);
        let margin: Vec<_> = out
            .column_by_name("margin")
            .unwrap()
            .as_primitive::<Float64Type>()
            .iter()
            .collect();
        assert_eq!(margin, vec![None, Some(0.5)]);

        // Retyping is refused.
        assert!(
            store
                .offline()
                .evolve_group("g", vec![("revenue".into(), DataType::Int64)])
                .await
                .is_err()
        );
    });
}

#[test]
fn vacuum_deletes_unreachable_files_only() {
    rt().block_on(async {
        let objects: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let offline = OfflineStore::new(objects.clone(), Path::from("root"));
        let store = Strata::from_offline(offline);
        store.create_group(group("g")).await.unwrap();
        for v in [1.0, 2.0] {
            store
                .write(
                    "g",
                    &batch(&[("ACME", 1, 1, Some(v))]),
                    &WriteOptions::default(),
                )
                .await
                .unwrap();
        }
        let before_compaction = store.offline().snapshot(None).await.unwrap().version;
        store.compact("g", 1_000).await.unwrap();
        // An orphan from a write that crashed before committing.
        let orphan = Path::from("root/groups/g/schema_v1/bucket=000/seg-orphan.parquet");
        objects
            .put(&orphan, PutPayload::from_static(b"junk"))
            .await
            .unwrap();

        // Within the grace period nothing is touched.
        let report = store.vacuum(&VacuumOptions::default()).await.unwrap();
        assert!(report.deleted.is_empty());

        let now = VacuumOptions {
            retain_versions: 0,
            grace: Duration::ZERO,
            dry_run: false,
        };
        let dry = store
            .vacuum(&VacuumOptions {
                dry_run: true,
                ..now.clone()
            })
            .await
            .unwrap();
        assert_eq!(
            dry.deleted.len(),
            3,
            "two compacted inputs and the orphan: {dry:?}"
        );
        assert!(
            objects.head(&orphan).await.is_ok(),
            "dry run deletes nothing"
        );

        let report = store.vacuum(&now).await.unwrap();
        assert_eq!(report.deleted, dry.deleted);
        assert!(objects.head(&orphan).await.is_err());

        // The latest snapshot still reads; one from before compaction cannot.
        let q = spine(&[("ACME", 5)]);
        let out = store
            .get_historical("g", &q, &HistoricalOptions::default())
            .await
            .unwrap();
        assert_eq!(revenue(&out), vec![Some(2.0)]);
        let old = HistoricalOptions {
            snapshot: Some(before_compaction),
            ..Default::default()
        };
        assert!(matches!(
            store.get_historical("g", &q, &old).await,
            Err(StrataError::NotFound(_))
        ));
    });
}

#[test]
fn checkpointed_store_reads_like_a_fresh_one() {
    rt().block_on(async {
        let objects: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let store = Strata::from_offline(
            OfflineStore::new(objects.clone(), Path::default()).with_checkpoint_interval(2),
        );
        store.create_group(group("g")).await.unwrap();
        for day in 0..9 {
            store
                .write(
                    "g",
                    &batch(&[("ACME", day, day, Some(day as f64))]),
                    &WriteOptions::default(),
                )
                .await
                .unwrap();
        }
        let plain = Strata::from_offline(OfflineStore::new(objects, Path::default()));
        let q = spine(&[("ACME", 4), ("ACME", 100)]);
        let a = store
            .get_historical("g", &q, &HistoricalOptions::default())
            .await
            .unwrap();
        let b = plain
            .get_historical("g", &q, &HistoricalOptions::default())
            .await
            .unwrap();
        assert_eq!(revenue(&a), vec![Some(4.0), Some(8.0)]);
        assert_eq!(revenue(&a), revenue(&b));
    });
}

// Random writes in random batches, random partial compactions in between:
// every query through storage must equal the brute-force oracle over all
// records in write order. Domains are tiny so identical versions across
// writes, and compacted segments next to uncompacted ones, are common.
proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn storage_reads_match_the_oracle(
        writes in proptest::collection::vec(
            proptest::collection::vec((0u8..3, 0i64..6, -1i64..4, proptest::bool::weighted(0.1)), 1..6),
            1..8,
        ),
        compactions in proptest::collection::vec(proptest::option::of(1u64..8), 8),
        spine_rows in proptest::collection::vec((0u8..4, -1i64..12), 0..25),
        mode in 0u8..3,
        cutoff in 0i64..12,
        ttl in proptest::option::of(0i64..6),
        strict in any::<bool>(),
    ) {
        let join = JoinOptions {
            mode: match mode {
                0 => ReadMode::PointInTime,
                1 => ReadMode::Latest,
                _ => ReadMode::AsOfKnowledge(Timestamp(cutoff)),
            },
            ttl_micros: ttl,
            strict,
            allow_leakage: true,
        };
        let name = |e: u8| format!("E{e}");
        let (got, expected) = rt().block_on(async {
            let store = Strata::in_memory();
            let meta = GroupMeta::new("g", "id", 3, vec![("v".into(), DataType::Int64)]).unwrap();
            store.create_group(meta).await.unwrap();

            let mut all = Vec::new(); // (record, value) in write order
            for (w, rows) in writes.iter().enumerate() {
                let data = RecordBatch::try_from_iter([
                    ("id", Arc::new(StringArray::from_iter_values(rows.iter().map(|r| name(r.0)))) as ArrayRef),
                    ("event_time", Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1)))),
                    ("knowledge_time", Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1 + r.2)))),
                    ("tombstone", Arc::new(BooleanArray::from_iter(rows.iter().map(|r| Some(r.3))))),
                    ("v", Arc::new(Int64Array::from_iter_values((0..rows.len()).map(|i| (w * 100 + i) as i64)))),
                ]).unwrap();
                store.write("g", &data, &WriteOptions::default()).await.unwrap();
                for (i, r) in rows.iter().enumerate() {
                    let mut rec = Record::new(EntityKey(u64::from(r.0)), Timestamp(r.1), Timestamp(r.1 + r.2), 0);
                    rec.tombstone = r.3;
                    all.push((rec, (w * 100 + i) as i64));
                }
                if let Some(target_rows) = compactions[w] {
                    store.compact("g", target_rows).await.unwrap();
                }
            }

            let q = RecordBatch::try_from_iter([
                ("id", Arc::new(StringArray::from_iter_values(spine_rows.iter().map(|r| name(r.0)))) as ArrayRef),
                ("ts", Arc::new(Int64Array::from_iter_values(spine_rows.iter().map(|r| r.1)))),
            ]).unwrap();
            let opts = HistoricalOptions { join, ..Default::default() };
            let out = store.get_historical("g", &q, &opts).await.unwrap();
            let got: Vec<Option<i64>> = out.column_by_name("v").unwrap().as_primitive::<Int64Type>().iter().collect();

            let spine: Vec<SpineRow> = spine_rows
                .iter()
                .map(|r| SpineRow::new(EntityKey(u64::from(r.0)), Timestamp(r.1)))
                .collect();
            let records: Vec<Record> = all.iter().map(|(r, _)| *r).collect();
            let expected: Vec<Option<i64>> = asof_join_bruteforce(&spine, &records, &join)
                .into_iter()
                .map(|hit| hit.map(|i| all[i].1))
                .collect();
            (got, expected)
        });
        prop_assert_eq!(got, expected);
    }
}
