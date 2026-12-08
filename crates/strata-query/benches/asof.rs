//! Join throughput benchmarks.
//!
//! Run with `cargo bench -p strata-query`. Reports go to target/criterion.
//! Record numbers and machine spec in the README; those are the CV figures.

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use std::hint::black_box;
use strata_core::{EntityKey, JoinOptions, Record, SpineRow, Timestamp};
use strata_query::{asof_join, asof_join_parallel, oracle::asof_join_bruteforce};

/// Deterministic SplitMix64, so runs are comparable without a rand dependency.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// `n` records over `entities` entities and one year, with publication lag
/// up to 30 days; `m` spine rows over the same range.
fn dataset(n: usize, m: usize, entities: u64) -> (Vec<Record>, Vec<SpineRow>) {
    let mut rng = Rng(42);
    let year = 365 * Timestamp::MICROS_PER_DAY as u64;
    let lag = 30 * Timestamp::MICROS_PER_DAY as u64;
    let records = (0..n)
        .map(|i| {
            let et = rng.below(year) as i64;
            let kt = et + rng.below(lag) as i64;
            Record::new(
                EntityKey(rng.below(entities)),
                Timestamp(et),
                Timestamp(kt),
                i as u32,
            )
        })
        .collect();
    let spine = (0..m)
        .map(|_| {
            SpineRow::new(
                EntityKey(rng.below(entities)),
                Timestamp(rng.below(year) as i64),
            )
        })
        .collect();
    (records, spine)
}

fn bench_join(c: &mut Criterion) {
    let opts = JoinOptions::point_in_time();
    let mut group = c.benchmark_group("asof_join");
    group.sample_size(10);

    for &n in &[100_000usize, 1_000_000, 10_000_000] {
        let (records, spine) = dataset(n, n / 10, 10_000);
        group.throughput(Throughput::Elements((n + spine.len()) as u64));
        group.bench_with_input(BenchmarkId::new("sweep", n), &n, |b, _| {
            b.iter(|| black_box(asof_join(&spine, &records, &opts)))
        });
        group.bench_with_input(BenchmarkId::new("parallel_64", n), &n, |b, _| {
            b.iter(|| black_box(asof_join_parallel(&spine, &records, &opts, 64)))
        });
    }

    // The oracle only at a size where it finishes: this is the "naive" baseline.
    let (records, spine) = dataset(20_000, 2_000, 1_000);
    group.throughput(Throughput::Elements(22_000));
    group.bench_function("oracle/20000", |b| {
        b.iter(|| black_box(asof_join_bruteforce(&spine, &records, &opts)))
    });
    group.bench_function("sweep/20000", |b| {
        b.iter(|| black_box(asof_join(&spine, &records, &opts)))
    });
    group.finish();
}

criterion_group!(benches, bench_join);
criterion_main!(benches);
