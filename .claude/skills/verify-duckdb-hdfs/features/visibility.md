# Hidden entries and permissions

Globs skip names that start with `_` or `.`, and fail on a directory that the user
cannot list. A setting or an argument changes either rule.

## Sub-features

- `hidden-default` skips hidden entries unless the pattern names them.
- `hidden-include` returns them.
- `permission-fail` fails the query.
- `permission-skip` leaves out the unreadable subtree.

## How to get to it (user POV)

- `SET hdfs_include_hidden = true` or `include_hidden := true`.
- `SET hdfs_skip_permission_errors = true` or `skip_permission_errors := true`.

## Driving it with drive.sh

Preconditions: the baseline.

- **Hidden.** `drive.sh sql "SELECT name FROM hdfs_ls('hdfs://localhost:9000/hidtest')"` returns `nested` and `visible.csv`. With `include_hidden := true` it also returns `_temporary` and `.staged.csv`.
- **Named.** `drive.sh sql "SELECT name FROM hdfs_ls('hdfs://localhost:9000/hidtest/_*')"` returns `_temporary`.
- **Refused.** `HADOOP_USER_NAME=guest drive.sh sql "SELECT count(*) FROM glob('hdfs://localhost:9000/permtest/**')"` exits nonzero with a permission error.
- **Skipped.** `HADOOP_USER_NAME=guest drive.sh sql "SET hdfs_skip_permission_errors = true; SELECT file FROM glob('hdfs://localhost:9000/permtest/**')"` returns only `open/a.csv`.

## Gotchas

- `hadoop` is the superuser and never sees a permission error.
- An unreadable starting directory always fails, even with the skip setting.
