.PHONY: test lint fmt dev pytest bench demo store-demo wheel all

all: lint test pytest

test:
	cargo test

lint:
	cargo fmt --all -- --check
	cargo clippy --workspace --all-targets -- -D warnings

fmt:
	cargo fmt --all

.venv:
	python3 -m venv .venv
	.venv/bin/pip install -q maturin polars pytest pytest-benchmark

dev: .venv
	. .venv/bin/activate && maturin develop --release

pytest: dev
	.venv/bin/pytest -q

bench:
	cargo bench -p strata-query

demo:
	cargo run --release -p strata --example leakage_demo

store-demo:
	cargo run --release -p strata --example store_demo

wheel: .venv
	. .venv/bin/activate && maturin build --release
