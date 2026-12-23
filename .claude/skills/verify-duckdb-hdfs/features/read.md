# Read files

Any DuckDB reader accepts an `hdfs://` URL or a glob of them.

## Sub-features

- `read-one` reads a CSV or Parquet file.
- `read-glob` reads every file that matches a pattern.
- `read-parallel` reads one large Parquet file from many threads.
- `read-default-fs` resolves `hdfs:///path` through `fs.defaultFS`.
- `read-attach` attaches a DuckDB database file as read-only.

## How to get to it (user POV)

- `FROM 'hdfs://...'`, `read_csv`, `read_parquet`, `read_text`, and `glob`.
- `ATTACH 'hdfs://...' (READ_ONLY)`.

## Driving it with drive.sh

Preconditions: the baseline.

- **One file.** `drive.sh sql "FROM 'hdfs://localhost:9000/test/data.csv'"` returns alice, bob, and carol.
- **Glob.** `drive.sh sql "SELECT count(*) FROM 'hdfs://localhost:9000/test/**/*.parquet'"` returns 10.
- **Default filesystem.** `drive.sh sql "SELECT count(*) FROM 'hdfs:///test/data.csv'"` returns 3.
- **Attach.** `drive.sh sql "ATTACH 'hdfs://localhost:9000/iotest/db.duckdb' AS d (READ_ONLY); SELECT count(*) FROM d.t"` returns 100.
- **Parallel.** `test/run.py "$(scripts/duckdb.sh)" build/hdfs.duckdb_extension test/sql/hdfs_io.test` writes and reads a file of a million rows.

## Gotchas

- `make integration` adds files under `/test/nested`. Reseed before you count globs.
- DuckDB caches file contents inside one process. Use a new process to prove a reread.
