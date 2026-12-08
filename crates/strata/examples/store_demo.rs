//! Store demo: write restated fundamentals to a local store, read a
//! point-in-time training set, compact, and rebuild an old training set
//! from a pinned catalog version.
//!
//! Run: `cargo run --release -p strata --example store_demo [DIR]`
//! (default DIR: a fresh folder under the system temp directory).

use std::sync::Arc;
use strata::arrow::array::{
    ArrayRef, AsArray, Float64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use strata::arrow::datatypes::{DataType, Float64Type};
use strata::prelude::*;

const DAY: i64 = Timestamp::MICROS_PER_DAY;

fn ts(days: &[i64]) -> ArrayRef {
    Arc::new(
        TimestampMicrosecondArray::from_iter_values(days.iter().map(|d| d * DAY))
            .with_timezone("UTC"),
    )
}

fn fundamentals(rows: &[(&str, i64, i64, f64)]) -> RecordBatch {
    RecordBatch::try_from_iter([
        (
            "ticker",
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.0))) as ArrayRef,
        ),
        (
            "event_time",
            ts(&rows.iter().map(|r| r.1).collect::<Vec<_>>()),
        ),
        (
            "knowledge_time",
            ts(&rows.iter().map(|r| r.2).collect::<Vec<_>>()),
        ),
        (
            "revenue",
            Arc::new(Float64Array::from_iter_values(rows.iter().map(|r| r.3))),
        ),
    ])
    .expect("valid batch")
}

fn show(label: &str, out: &RecordBatch) {
    let revenue: Vec<String> = out
        .column_by_name("revenue")
        .expect("feature column")
        .as_primitive::<Float64Type>()
        .iter()
        .map(|v| v.map_or("-".into(), |v| format!("{v:.0}")))
        .collect();
    println!("  {label:<44} {}", revenue.join("  "));
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<()> {
    let dir = std::env::args().nth(1).unwrap_or_else(|| {
        let d = std::env::temp_dir().join(format!("strata-demo-{}", std::process::id()));
        d.display().to_string()
    });
    let store = Strata::open(&dir)?;
    store
        .create_group(GroupMeta::new(
            "fundamentals",
            "ticker",
            16,
            vec![("revenue".into(), DataType::Float64)],
        )?)
        .await?;

    // Q3 (day 273) revenue published on day 301, then restated on day 335.
    let w = WriteOptions::default();
    let first = store
        .write(
            "fundamentals",
            &fundamentals(&[("ACME", 273, 301, 100.0), ("BETA", 273, 305, 50.0)]),
            &w,
        )
        .await?;
    store
        .write(
            "fundamentals",
            &fundamentals(&[("ACME", 273, 335, 97.0)]),
            &w,
        )
        .await?;

    let spine = RecordBatch::try_from_iter([
        (
            "ticker",
            Arc::new(StringArray::from(vec!["ACME", "ACME", "ACME", "BETA"])) as ArrayRef,
        ),
        ("ts", ts(&[290, 319, 336, 336])),
    ])
    .expect("valid spine");

    println!("Strata store demo ({dir})");
    println!("  spine: ACME day 290, 319, 336; BETA day 336\n");
    let latest = store
        .get_historical("fundamentals", &spine, &HistoricalOptions::default())
        .await?;
    show("point-in-time (latest catalog)", &latest);

    let report = store.compact("fundamentals", 1_000).await?;
    let compacted = store
        .get_historical("fundamentals", &spine, &HistoricalOptions::default())
        .await?;
    show(
        &format!("after compacting {} segments", report.merged_segments),
        &compacted,
    );

    let pinned = HistoricalOptions {
        snapshot: Some(first.version),
        ..Default::default()
    };
    let old = store
        .get_historical("fundamentals", &spine, &pinned)
        .await?;
    show(
        &format!("rebuilt from catalog version {}", first.version),
        &old,
    );

    let leaky = HistoricalOptions {
        join: JoinOptions::point_in_time().with_mode(ReadMode::Latest),
        ..Default::default()
    };
    match store.get_historical("fundamentals", &spine, &leaky).await {
        Err(e) => println!("\n  mode 'latest' without opt-in: {e}"),
        Ok(_) => unreachable!("the leakage guard refuses this"),
    }
    Ok(())
}
