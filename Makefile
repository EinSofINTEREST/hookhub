.PHONY: check fmt lint test coverage

check: fmt lint test

fmt:
	cargo fmt --all --check

lint:
	cargo clippy --all-targets -- -D warnings

test:
	cargo nextest run

# Line coverage gate. Fails below the threshold.
COVERAGE_MIN ?= 70

coverage:
	cargo llvm-cov nextest --fail-under-lines $(COVERAGE_MIN)
