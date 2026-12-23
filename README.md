# DuckDB HDFS extension

`hdfs` adds a native HDFS filesystem to DuckDB: read and write `hdfs://` URLs
directly, with no JVM and no `libhdfs`. It is written in Rust, on the
[`hdfs-native`](https://github.com/Kimahriman/hdfs-native) client and DuckDB's V2
C API.

> [!IMPORTANT]
> The extension loads only into **DuckDB v2.1.0-alpha61673**. The part of the C
> API that lets an extension add a filesystem is unstable until DuckDB v2.1.0, so
> each build of the extension works with one build of DuckDB. For DuckDB 1.5, use
> the `v1.5` branch.

```sql
-- Read
SELECT * FROM 'hdfs://namenode:8020/data/events/*.parquet';
SELECT * FROM read_csv('hdfs://namenode:8020/data/users.csv');

-- Write
COPY (SELECT * FROM big_table) TO 'hdfs://namenode:8020/out/table.parquet' (FORMAT parquet);
```

## What works

- Reading any file format DuckDB supports (Parquet, CSV, JSON, …) over `hdfs://`.
- Writing via `COPY ... TO`, including `PARTITION_BY` (HDFS is append-only;
  random writes are not supported).
- Globbing, directory listing, file metadata, and directory/file management
  (create/remove directories, remove files, rename).
- Concurrent positional reads (DuckDB's parallel Parquet reader).
- HDFS encryption zones (Transparent Data Encryption): data is
  decrypted/encrypted client-side, unwrapping keys via the KMS over TLS.
  Requires the Hadoop key provider to be configured
  (`hadoop.security.key.provider.path` / `dfs.encryption.key.provider.uri`).

## Listing and metadata

Three read-only SQL functions expose HDFS metadata. Unlike DuckDB's built-in
`glob()`, they include directories and return full `FileStatus` metadata.

```sql
-- List a directory's children.
SELECT name, type, size, owner, permissions
FROM hdfs_ls('hdfs://namenode:8020/data');

-- Recurse with '**', or glob — matched entries come back as rows.
SELECT * FROM hdfs_ls('hdfs://namenode:8020/data/**');
SELECT * FROM hdfs_ls('hdfs://namenode:8020/data/**/*.parquet');

-- Metadata for a single path, as one row.
SELECT * FROM hdfs_stat('hdfs://namenode:8020/data');

-- Existence check (scalar boolean).
SELECT hdfs_exists('hdfs://namenode:8020/data/events');
```

`hdfs_ls` and `hdfs_stat` return the same columns: `path`, `name`, `type`
(`'file'`/`'directory'`), `size`, `owner`, `group`, `permissions`
(`rwxr-xr-x`), `mode`, `replication`, `block_size`, `last_modified`,
`last_accessed`. Row order is not guaranteed — add `ORDER BY path` if it
matters.

Behavior notes:

- **Globs** use DuckDB's syntax (`*`, `?`, `[abc]`, `**` for any depth) plus
  Hadoop-style `{a,b}` alternation, and also work in `read_parquet` /
  `read_csv` / `glob()`. A path with wildcards makes `hdfs_ls` return the
  matched entries themselves (like `ls -d`; no matches → empty result); a
  plain directory path lists its children.
- **Hidden entries** (names starting with `_` or `.`, e.g. `_SUCCESS`) are
  skipped unless the path names them explicitly (`'/data/_*'`) or you set
  `include_hidden := true` / `SET hdfs_include_hidden = true`.
- **Permission errors** fail the query; `skip_permission_errors := true` (or
  the `SET` variant) prunes unreadable subtrees instead. The root path itself
  still fails.
- **Performance**: globs expand client-side, one listing RPC per candidate
  directory (up to `hdfs_list_parallelism` in parallel), so anchor patterns
  deep — `/data/2024/*` starts listing at `/data/2024`, while `**` walks the
  whole subtree.

## URLs

Paths are `hdfs://host:port/path`; `host:port` selects the NameNode. The
scheme-only form `hdfs:///path` uses `fs.defaultFS` from your Hadoop config.

## Configuration

### Extension settings

| Setting | Default | Description |
|---|---|---|
| `hdfs_list_parallelism` | `16` | Max concurrent directory-listing RPCs for recursive listings and globs. Raise cautiously on shared clusters — it multiplies NameNode load. |
| `hdfs_include_hidden` | `false` | Include hidden (`_`/`.`) entries in listings, globs and scans. Per-call override: `include_hidden := …`. |
| `hdfs_skip_permission_errors` | `false` | Skip unreadable subtrees instead of failing the query. Per-call override: `skip_permission_errors := …`. |

```sql
SET hdfs_list_parallelism = 64;
```

### Connection configuration

`hdfs-native` resolves connection config from the standard Hadoop
environment, exactly as the Hadoop CLI tools do:

- **Cluster config** (`core-site.xml` / `hdfs-site.xml`): `HADOOP_CONF_DIR`,
  or failing that `HADOOP_HOME/etc/hadoop`.
- **Effective user**: `HADOOP_USER_NAME` (or `HADOOP_PROXY_USER`), else the
  current OS account; on a Kerberos-secured cluster the identity comes from
  the ticket/keytab.

```sh
export HADOOP_CONF_DIR=/etc/hadoop/conf
export HADOOP_USER_NAME=analytics   # only on non-secure clusters
```

In an embedded context (e.g. Python), set these before the first HDFS access —
the client is created lazily.

## Building

You need a Rust toolchain, Python 3.11 or later, and `curl`.

```sh
make          # writes build/hdfs.duckdb_extension
make shell    # opens DuckDB with the extension loaded
```

`scripts/duckdb.sh` downloads the matching DuckDB CLI into `build/` and prints
its path. To load the extension yourself, allow unsigned extensions and give an
absolute path (on macOS the CLI refuses to load a relative one):

```sh
"$(scripts/duckdb.sh)" -unsigned -c "LOAD '$PWD/build/hdfs.duckdb_extension'; FROM 'hdfs:///data/users.csv'"
```

## Testing

```sh
make test               # unit tests, no cluster needed
make lint

test/cluster.sh up      # single-node HDFS in Docker, on ports 9000, 9866 and 9870
make integration        # reseeds the cluster, then runs test/sql/*.test
test/cluster.sh down
```

The SQL tests are SQLLogicTest files. DuckDB's own runner is published only for
released versions, so `test/run.py` runs them through the CLI. It runs the files
in parallel, so two files must not write to the same HDFS directory. A
`# user:` line sets the HDFS user for a file.

The client reaches the DataNode because it advertises itself as `localhost` and
`test/hdfs-conf/hdfs-site.xml` sets `dfs.client.use.datanode.hostname=true`.

`cargo bench` compares parallel and sequential directory walks. It needs the
cluster and creates its own directory tree there.

## Updating DuckDB

The `duckdb-neo` commit in `Cargo.toml` decides which DuckDB the extension is
built for. Nothing else names the version, apart from the note at the top of this
page.

1. Set `rev` to a newer commit on the `main` branch of
   [duckdb-rs](https://github.com/duckdb/duckdb-rs). Release branches there are
   rebased, so a commit on one can disappear.
2. Run `cargo update -p duckdb-neo`.
3. Run `make integration`.

If the C API changed, the compile errors are in `src/vfs.rs`, `src/functions.rs`,
or `src/settings.rs`.

## Layout

| Path | Contents |
|---|---|
| `src/hdfs.rs` | HDFS operations by URL: connection reuse, reconnects, errors |
| `src/client.rs`, `src/glob.rs` | Blocking client over `hdfs-native`, and glob matching |
| `src/vfs.rs` | Safe trait over the C API's virtual filesystem, and the only unsafe code. Delete it when `duckdb-neo` offers one. |
| `src/file_system.rs`, `src/functions.rs`, `src/settings.rs` | What DuckDB sees |
| `scripts/`, `test/` | Packaging, SQL tests, and the Docker cluster |
