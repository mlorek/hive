#!/bin/bash
# Runs erase-vs-iceberg.sh on the worker2 cluster with the settings every scale shares.
# Run it on worker2, from the deployed bundle directory. Sizes and options come from the
# environment, for example:
#
#   ROWS=1000000000 FILES=200 NSUBJ=10 INDEX_SHARDS=48 GEN_PAR=16 KEEP=1 ./run-scale.sh
#   TAG=<tag of a kept archive> RESUME=bench SKIP_ERASE=1 DO_ACID=0 ROWS=... FILES=... NSUBJ=... ./run-scale.sh
#
# Output goes to stdout with a timestamp per line; redirect it to a log and run under nohup.
BASE=${BASE:-/mnt/disk4/hive-dae}
cd "$BASE/bundle" || exit 1
export JDK21_HOME=$BASE/sw/jdk21 HIVE_DIST=$BASE/sw/apache-hive-4.3.0-SNAPSHOT-bin POLICIES_DIR=$BASE/policies
export PORT=20000 ARCH_BASE=hdfs://namenode:9000/user/nous HDFS_FS="docker exec hive-hs2 /opt/hadoop/bin/hdfs dfs"
export OUT=$BASE/results BENCH_DIR=$BASE/results/work DEBUG_RAW=1
export REPS=${REPS:-5} COMPACT_POLLS=${COMPACT_POLLS:-20000} COMPACT_POLL_SLEEP=${COMPACT_POLL_SLEEP:-5}
export INDEX_SHARDS=${INDEX_SHARDS:-48}

# Index build. The cluster pins the task heap at 3.2 GB (tez.task.launch.cmd-opts), which is
# right for the 4 GB tasks of every other stage. The index reducers ran out of memory in the
# Tez shuffle with that heap at 10^9 rows, so this stage alone gets 8 GB containers with a
# 6.5 GB heap, fetches shuffle segments to disk, and does not re-execute on failure.
# At 10^10 rows the reducers still failed in the in-memory shuffle merge with the earlier
# limits (segments up to 5% of a 30% buffer held in memory), 103 of 240 finishing, so
# every segment above about 0.6 MB now goes straight to disk.
# One SET per line: the JDBC runner sends a line holding several statements as one.
JOPTS="-Xmx6553m -XX:+UseG1GC --add-opens java.base/java.lang=ALL-UNNAMED --add-opens java.base/java.lang.reflect=ALL-UNNAMED --add-opens java.base/java.io=ALL-UNNAMED --add-opens java.base/java.nio=ALL-UNNAMED --add-opens java.base/java.util=ALL-UNNAMED --add-opens java.base/java.util.concurrent=ALL-UNNAMED --add-opens java.base/sun.nio.ch=ALL-UNNAMED"
export INDEX_SETTINGS="${INDEX_SETTINGS:-SET hive.tez.container.size=8192;
SET hive.tez.java.opts=$JOPTS;
SET tez.task.launch.cmd-opts=$JOPTS;
SET tez.runtime.shuffle.fetch.buffer.percent=0.1;
SET tez.runtime.shuffle.memory.limit.percent=0.001;
SET hive.query.reexecution.enabled=false;}"

# Iceberg runs. From about 10^9 rows Hive plans the copy-on-write UPDATE with a
# sort-merge-bucket join that fails at run time ("Was expecting dummy store operator").
# Turning the conversion off gives a plan that completes. It is applied at every size.
export ICE_SETTINGS="${ICE_SETTINGS:-SET hive.auto.convert.sortmerge.join=false;}"

./erase-vs-iceberg.sh 2>&1 | while IFS= read -r l; do echo "$(date +%FT%T) $l"; done
