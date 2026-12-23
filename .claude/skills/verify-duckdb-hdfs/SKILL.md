---
name: verify-duckdb-hdfs
description: Verify the duckdb-hdfs extension by building it, loading it into the matching DuckDB CLI, and driving SQL against a real HDFS in Docker. Use after changing src/, the pinned duckdb-neo or hdfs-native commit, or the packaging scripts, and before you claim that a read, write, glob, or metadata change works.
---

# Verify duckdb-hdfs

A unit test or a clean compile does not prove a change here. The extension has to
load into the exact DuckDB build it was made for and talk to a NameNode. Run every
command from the repository root.

## Launch

```sh
test/cluster.sh up    # about 40 s, replaces any earlier test cluster
make                  # build/hdfs.duckdb_extension
```

If the cluster is already up, run `test/cluster.sh seed` instead. It resets the
fixtures in a few seconds.

## Doctor

```sh
.claude/skills/verify-duckdb-hdfs/drive.sh doctor
```

It prints the DuckDB version, the three functions, and `true` for the fixture. Fix
any failure here before you test a feature.

## Drive

Run the whole suite first, then the recipe for the feature you changed. The
recipes are listed in [features/README.md](features/README.md).

```sh
make integration
.claude/skills/verify-duckdb-hdfs/drive.sh sql "SELECT * FROM hdfs_ls('hdfs://localhost:9000/test')"
```

`HADOOP_USER_NAME=guest` in front of `drive.sh` runs as a user without superuser
rights. The default is `hadoop`, who bypasses every permission check.

## Evidence

`drive.sh` appends each command, its output, and its exit code to
`build/evidence/<date>.log`. For a write, prove the result with a second reader
that is not the extension:

```sh
.claude/skills/verify-duckdb-hdfs/drive.sh hdfs dfs -cat /iotest/over.csv
```

`drive.sh requests "<sql>"` prints the NameNode requests a statement caused. Use it
when a change could add round trips.

## Cleanup

```sh
test/cluster.sh down
```

This removes only the `duckdb-hdfs-test` container. The evidence in `build/` stays.

## Helpers

- `drive.sh` runs one statement or `hdfs` command and records it.
- `test/run.py <cli> <extension> [file.test ...]` runs SQL test files against any
  build, for example an older one to compare with.
- `test/cluster.sh up|seed|down` manages HDFS.
