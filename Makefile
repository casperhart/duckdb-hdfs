TARGET_DIR := $(or $(CARGO_TARGET_DIR),target)
LIBRARY := $(TARGET_DIR)/release/libhdfs.$(if $(filter Darwin,$(shell uname -s)),dylib,so)
EXTENSION := build/hdfs.duckdb_extension

.PHONY: all test integration shell lint

# The extension, for the DuckDB build that scripts/duckdb.sh downloads.
all:
	cargo build --release --locked
	scripts/package.py $(LIBRARY) "$$(scripts/duckdb.sh)" $(EXTENSION)

# Unit tests. No cluster needed.
test:
	cargo test --locked --lib

# SQL tests against the cluster that `test/cluster.sh up` starts.
integration: all
	test/cluster.sh seed
	test/run.py "$$(scripts/duckdb.sh)" $(EXTENSION)

# DuckDB with the extension loaded.
shell: all
	"$$(scripts/duckdb.sh)" -unsigned -cmd "LOAD '$(abspath $(EXTENSION))'"

lint:
	cargo fmt --check
	cargo clippy --locked --all-targets -- -D warnings
