# Tests

See [Testing](../README.md#testing) for how to run these.

| Path | Contents |
|---|---|
| `sql/hdfs.test` | Reads, writes, globs, and the metadata functions |
| `sql/hdfs_io.test` | Large files, overwrites, `ATTACH`, NULL arguments, and errors |
| `sql/hdfs_permissions.test` | Permission errors, as a user who is not the superuser |
| `run.py` | Runs the SQL files through the DuckDB CLI |
| `cluster.sh` | Starts, seeds, and removes the HDFS cluster |
| `docker/` | The cluster's image and Compose file |
| `hdfs-conf/` | Hadoop client configuration for the cluster |
