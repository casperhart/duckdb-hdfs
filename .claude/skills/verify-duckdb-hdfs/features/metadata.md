# List and stat paths

`hdfs_ls`, `hdfs_stat`, and `hdfs_exists` expose HDFS metadata to SQL.

## Sub-features

- `ls-directory` lists the children of a directory.
- `ls-glob` streams the entries that match a pattern, directories included.
- `stat` returns one row, or an error for a missing path.
- `exists` returns false for a missing path and an error for an unreachable cluster.

## How to get to it (user POV)

- `FROM hdfs_ls('hdfs://...')`, `FROM hdfs_stat('hdfs://...')`, and `SELECT hdfs_exists('hdfs://...')`.
- `SET hdfs_list_parallelism = N`.

## Driving it with drive.sh

Preconditions: the baseline.

- **Directory.** `drive.sh sql "SELECT name, type, size, permissions, replication FROM hdfs_ls('hdfs://localhost:9000/test') ORDER BY name"` returns two files and `nested`, whose replication is NULL.
- **Compare.** `drive.sh hdfs dfs -ls /test` shows the same sizes and permissions.
- **Glob.** `drive.sh requests "SELECT count(*) FROM hdfs_ls('hdfs://localhost:9000/test/**')"` returns 4, with one `listStatus` per directory.
- **Missing.** `drive.sh sql "SELECT hdfs_exists('hdfs://localhost:9000/nope')"` returns false. `hdfs_stat` on that path exits nonzero.
- **Unreachable.** `drive.sh sql "SELECT hdfs_exists('hdfs://localhost:1/x')"` exits nonzero.

## Gotchas

- Row order is not guaranteed. Add `ORDER BY`.
- `glob()` leaves out directories. `hdfs_ls` returns them.
