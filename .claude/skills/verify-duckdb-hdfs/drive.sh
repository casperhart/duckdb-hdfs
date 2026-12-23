#!/usr/bin/env bash
# Run one step against the test cluster and record it as evidence.
#
# Usage: drive.sh doctor | sql "<statement>" | requests "<statement>" | hdfs <args...>
set -uo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../.."
container=duckdb-hdfs-test
export HADOOP_USER_NAME="${HADOOP_USER_NAME:-hadoop}" HADOOP_CONF_DIR="$PWD/test/hdfs-conf"
mkdir -p build/evidence
log="build/evidence/$(date +%Y%m%d).log"

sql() {
    "$(scripts/duckdb.sh)" -unsigned -init /dev/null -c "LOAD 'build/hdfs.duckdb_extension'" -c "$1" 2>&1
}

audit() {
    docker logs $container 2>&1 | grep 'FSNamesystem.audit'
}

requests() {
    docker exec $container hadoop daemonlog -setlevel localhost:9870 \
        org.apache.hadoop.hdfs.server.namenode.FSNamesystem.audit INFO >/dev/null 2>&1
    local before
    before=$(audit | wc -l)
    sql "$1" || return
    sleep 0.5
    echo "NameNode requests:"
    audit | tail -n "+$((before + 1))" | grep -o 'cmd=[a-z A-Z]*' | sort | uniq -c
}

step() {
    case "${1:-}" in
        doctor) sql "SELECT library_version FROM pragma_version();
            SELECT function_name FROM duckdb_functions() WHERE function_name LIKE 'hdfs%' ORDER BY 1;
            SELECT hdfs_exists('hdfs://localhost:9000/test/data.csv') AS fixture" ;;
        sql) sql "$2" ;;
        requests) requests "$2" ;;
        hdfs) docker exec $container "$@" 2>&1 | sed '/log4j/d' ;;
        *) sed -n '2,4s/^# \{0,1\}//p' "$0"; return 2 ;;
    esac
}

{
    echo "\$ [$HADOOP_USER_NAME] $*"
    step "$@"
    code=$?
    echo "exit $code"
    exit $code
} | tee -a "$log"
exit "${PIPESTATUS[0]}"
