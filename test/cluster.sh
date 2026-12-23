#!/usr/bin/env bash
# The single-node HDFS the integration tests run against.
#
# Usage: test/cluster.sh up|seed|down
#
#   up    start a fresh cluster and seed it
#   seed  reset the fixtures on a running cluster (a few seconds)
#   down  remove the cluster
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/docker"
container=duckdb-hdfs-test

up() {
    docker compose down -v >/dev/null 2>&1 || true
    docker compose up -d --build --force-recreate
    echo "==> Waiting for the DataNode to register"
    # Generous: the image is amd64 and may run emulated on arm64 hosts.
    local deadline=$((SECONDS + 300))
    # Captured rather than piped into `grep -q`, which would kill the writer
    # with SIGPIPE and fail the pipeline despite the match.
    until [[ "$(docker exec $container hdfs dfsadmin -safemode wait 2>/dev/null &&
        docker exec $container hdfs dfsadmin -report 2>/dev/null)" == *"Live datanodes (1)"* ]]; do
        if ((SECONDS > deadline)); then
            docker compose logs --tail=50 hdfs >&2
            echo "HDFS did not become ready" >&2
            exit 1
        fi
        sleep 1
    done
}

# Every `hdfs` command starts a JVM, so the tree is staged on local disk and
# uploaded by one of them. The DuckDB under test writes the Parquet and
# database fixtures.
seed() {
    local stage duckdb
    duckdb="$(../../scripts/duckdb.sh)"
    stage="$(mktemp -d)"
    trap 'rm -rf "$stage"' RETURN
    mkdir -p "$stage"/test/nested "$stage"/hidtest/{_temporary,nested} "$stage"/permtest/{open,locked} \
        "$stage"/iotest
    local csv=$'id,name\n1,alice\n2,bob\n3,carol'
    for file in test/data hidtest/visible hidtest/.staged hidtest/_temporary/part-0001 \
        hidtest/nested/more permtest/open/a permtest/locked/b; do
        echo "$csv" >"$stage/$file.csv"
    done
    touch "$stage/hidtest/nested/_SUCCESS"
    "$duckdb" -init /dev/null -c "COPY (SELECT range AS id, 'v' || range AS name FROM range(5))
        TO '$stage/test/data.parquet' (FORMAT parquet);
        ATTACH '$stage/iotest/db.duckdb' AS db; CREATE TABLE db.t AS SELECT range AS i FROM range(100);
        DETACH db" >/dev/null
    cp "$stage/test/data.parquet" "$stage/test/nested/more.parquet"

    # Streamed, not `docker cp`, which would keep the host's user ID.
    # --no-xattrs: macOS tar would otherwise add com.apple.provenance headers.
    # The superuser bypasses permission checks, so only a run as another user
    # sees /permtest/locked refuse it.
    COPYFILE_DISABLE=1 tar --no-xattrs -C "$stage" -cf - . | docker exec -i $container bash -c "
        exec 2> >(grep -v log4j >&2)
        dir=\$(mktemp -d) && tar -C \$dir -xf - &&
        hdfs dfs -rm -r -f -skipTrash /test /hidtest /permtest /iotest >/dev/null &&
        hdfs dfs -put \$dir/* / &&
        hdfs dfs -chmod 700 /permtest/locked"
    echo "==> Seeded /test /hidtest /permtest /iotest"
}

case "${1:-}" in
    up) up && seed ;;
    seed) seed ;;
    down) docker compose down -v ;;
    *) sed -n '2,8s/^# \{0,1\}//p' "../$(basename "$0")"; exit 2 ;;
esac
