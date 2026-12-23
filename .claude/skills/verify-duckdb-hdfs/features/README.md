# duckdb-hdfs verification map

Read this page before you drive the extension, then follow the file for the
feature you changed.

## Baseline preconditions

- `test/cluster.sh up` has finished, or `test/cluster.sh seed` has reset a running
  cluster.
- `make` has built `build/hdfs.duckdb_extension` from the code under test.
- `drive.sh doctor` exits 0.

`drive.sh` is `.claude/skills/verify-duckdb-hdfs/drive.sh`. URLs start with
`hdfs://localhost:9000`.

| Fixture | Contents |
|---|---|
| `/test` | `data.csv` (3 rows), `data.parquet` (5 rows), `nested/more.parquet` |
| `/hidtest` | Visible files, and hidden ones named `_*` and `.*` |
| `/permtest` | `open/a.csv`, and `locked/b.csv`, which only `hadoop` can list |
| `/iotest` | `db.duckdb`, with table `t` of 100 rows. Write here. |

## Proof

- Keep the command, output, and exit code. `drive.sh` records them.
- Confirm a write with `drive.sh hdfs dfs ...`, not only with the extension.
- Name a step you could not run and the reason. Do not count it as verified.

## Features

- [Read files](read.md)
- [Write files](write.md)
- [List and stat paths](metadata.md)
- [Hidden entries and permissions](visibility.md)
