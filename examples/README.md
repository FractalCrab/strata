# Examples

* **Leakage demo (Rust, ready):** `cargo run --release -p strata --example leakage_demo`
  backtests one strategy with a naive join and a point-in-time join.
* **Store demo (Rust, ready):** `make store-demo` writes restated fundamentals to a
  local store, reads a point-in-time training set, compacts, and rebuilds an older
  training set from a pinned catalog version.
* **fraud/** (phase 3): synthetic card transactions; features such as
  `avg_spend_30d` defined with `@strata.feature`; shows model AUC with and
  without leakage.
* **markets/** (phase 3): daily prices plus restated fundamentals from SEC
  EDGAR filing dates; the backtest demo in Python.
