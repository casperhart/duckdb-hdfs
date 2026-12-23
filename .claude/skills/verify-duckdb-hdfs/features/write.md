# Write files

`COPY ... TO` writes a file or a partitioned directory. HDFS files are append-only,
so every write is sequential.

## Sub-features

- `write-one` creates a file and replaces an existing one.
- `write-partitioned` creates one directory per partition.
- `write-overwrite` clears a directory first.

## How to get to it (user POV)

- `COPY (...) TO 'hdfs://...'`, with `FORMAT`, `PARTITION_BY`, and `OVERWRITE`.

## Driving it with drive.sh

Preconditions: the baseline.

- **Write.** `drive.sh sql "COPY (SELECT 1 AS a) TO 'hdfs://localhost:9000/iotest/w.csv'"`, then `drive.sh hdfs dfs -cat /iotest/w.csv` prints `a` and `1`.
- **Replace.** Repeat with `SELECT 2 AS a`. The second command prints `a` and `2`.
- **Partition.** `drive.sh sql "COPY (SELECT range % 2 AS p, range AS v FROM range(4)) TO 'hdfs://localhost:9000/iotest/wp' (FORMAT parquet, PARTITION_BY (p))"`, then `drive.sh hdfs dfs -ls -R /iotest/wp` lists `p=0` and `p=1`.
- **Refuse.** Repeat the partitioned write. It fails with `is not empty`.
- **Overwrite.** Repeat it with `OVERWRITE`. It succeeds.

## Gotchas

- DuckDB writes to `tmp_<name>` and renames it. A leftover `tmp_` file means the rename or close failed.
- An error can surface when the file closes, so check the exit code and the contents.
