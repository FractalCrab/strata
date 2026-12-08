//! strata-server: HTTP and gRPC front end for Strata.
//!
//! Phase 4. Planned routes (see docs/architecture.md):
//!
//! | Route                   | Method | Purpose                                   |
//! |-------------------------|--------|-------------------------------------------|
//! | `/v1/online/{group}`    | POST   | Latest features for a list of entities    |
//! | `/v1/historical`        | POST   | Spine in, point-in-time features out      |
//! | `/v1/catalog/snapshots` | GET    | Committed versions                        |
//! | `/metrics`              | GET    | Prometheus metrics                        |
//! | `/healthz`              | GET    | Liveness and readiness                    |

fn main() {
    println!(
        "strata-server {}: not implemented yet (phase 4). See docs/architecture.md.",
        env!("CARGO_PKG_VERSION")
    );
}
