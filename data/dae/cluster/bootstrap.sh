#!/bin/sh
# Post-NN bootstrap: poll the NameNode RPC until it answers, wait for
# at least one live DataNode, then create the warehouse / scratch /
# tez directories on HDFS and upload the Tez framework tarball.
# Idempotent: every mkdir/put is -p / -f.
set -eu

HDFS=/opt/hadoop/bin/hdfs

echo "bootstrap: waiting for namenode RPC at namenode:9000"
for i in $(seq 1 60); do
  if "$HDFS" dfs -ls / >/dev/null 2>&1; then
    echo "bootstrap: namenode reachable after ${i}s"
    break
  fi
  sleep 1
done

echo "bootstrap: waiting for at least one live datanode"
for i in $(seq 1 60); do
  live=$("$HDFS" dfsadmin -report 2>/dev/null | awk '/^Live datanodes/ {gsub("[()]", "", $3); print $3; exit}')
  live=${live:-0}
  if [ "$live" -gt 0 ]; then
    echo "bootstrap: ${live} live datanode(s) after ${i}s"
    break
  fi
  sleep 1
done

"$HDFS" dfs -mkdir -p /user/hive/warehouse /tmp/hive /apps/tez /user/nous
"$HDFS" dfs -chmod 1777 /tmp/hive /user/hive/warehouse
"$HDFS" dfs -put -f /opt/tez/tez.tar.gz /apps/tez/tez.tar.gz

echo "bootstrap: HDFS layout ready"
"$HDFS" dfs -ls /apps/tez/
