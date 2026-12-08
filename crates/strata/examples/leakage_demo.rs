//! Leakage demo: the same trading signal backtested with a naive join and
//! with a point-in-time join.
//!
//! Synthetic market: each company reports an earnings surprise every quarter.
//! The surprise belongs to quarter end (event time) but is published 30 days
//! later (knowledge time). The stock reacts on the publication day only.
//!
//! Strategy: hold sign(latest surprise) for the next day's return.
//! A naive join sees the surprise from quarter end, before anyone could
//! know it, and "predicts" the publication-day move. A point-in-time join
//! cannot, and the edge disappears, as it should.
//!
//! Run: `cargo run --release -p strata --example leakage_demo`

use strata::prelude::*;

const COMPANIES: u64 = 300;
const DAYS: i64 = 4 * 365;
const QUARTER: i64 = 91;
const PUBLICATION_LAG: i64 = 30;

struct Rng(u64);
impl Rng {
    fn next_f64(&mut self) -> f64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        ((z ^ (z >> 31)) >> 11) as f64 / (1u64 << 53) as f64
    }
    /// Roughly standard normal (sum of uniforms).
    fn normal(&mut self) -> f64 {
        (0..12).map(|_| self.next_f64()).sum::<f64>() - 6.0
    }
}

fn sharpe(daily: &[f64]) -> f64 {
    let n = daily.len() as f64;
    let mean = daily.iter().sum::<f64>() / n;
    let var = daily.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / (n - 1.0);
    mean / var.sqrt() * 252f64.sqrt()
}

fn main() {
    let mut rng = Rng(7);

    // Feature records (earnings surprises) and daily returns.
    let mut records = Vec::new();
    let mut surprise = Vec::new();
    let mut returns = vec![vec![0.0; DAYS as usize + 2]; COMPANIES as usize];
    for c in 0..COMPANIES {
        // Companies have different fiscal calendars, so reports are spread out.
        let offset = (rng.next_f64() * QUARTER as f64) as i64;
        for q_end in (QUARTER + offset..DAYS).step_by(QUARTER as usize) {
            let s = rng.normal();
            let published = q_end + PUBLICATION_LAG;
            records.push(Record::new(
                EntityKey(c),
                Timestamp::from_days(q_end),
                Timestamp::from_days(published),
                surprise.len() as u32,
            ));
            surprise.push(s);
            if published <= DAYS {
                returns[c as usize][published as usize] += 0.03 * s; // market reacts on publication
            }
        }
        for r in returns[c as usize].iter_mut() {
            *r += 0.01 * rng.normal(); // daily noise
        }
    }

    // Spine: every company, every day. The label is the NEXT day's return.
    let spine: Vec<SpineRow> = (0..DAYS)
        .flat_map(|d| {
            (0..COMPANIES).map(move |c| SpineRow::new(EntityKey(c), Timestamp::from_days(d)))
        })
        .collect();

    let backtest = |mode: ReadMode| -> f64 {
        let opts = JoinOptions::point_in_time().with_mode(mode);
        let hits = asof_join_parallel(&spine, &records, &opts, 64);
        let mut daily = vec![0.0; DAYS as usize];
        for (row, hit) in spine.iter().zip(&hits) {
            if let Some(i) = hit {
                let day = (row.ts.0 / Timestamp::MICROS_PER_DAY) as usize;
                let signal = surprise[records[*i].row as usize].signum();
                daily[day] += signal * returns[row.entity.0 as usize][day + 1] / COMPANIES as f64;
            }
        }
        sharpe(&daily[QUARTER as usize..])
    };

    let start = std::time::Instant::now();
    let naive = backtest(ReadMode::Latest);
    let pit = backtest(ReadMode::PointInTime);
    let elapsed = start.elapsed();

    println!("Strata leakage demo");
    println!(
        "  {} spine rows x {} feature records, two joins in {:.2?}",
        spine.len(),
        records.len(),
        elapsed
    );
    println!();
    println!(
        "  Naive join (event time only)   Sharpe {naive:>6.2}   <- looks like a great strategy"
    );
    println!("  Point-in-time join             Sharpe {pit:>6.2}   <- the honest result");
}
