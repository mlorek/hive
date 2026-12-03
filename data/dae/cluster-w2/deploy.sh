#!/bin/bash
# Copies the software, this cluster definition and the bundle scripts to worker2.
# Run on the development machine, from this directory. It does not restart anything.
#
#   JDK21_HOME=... HADOOP_DIST=... TEZ_DIST=... HIVE_DIST=... ./deploy.sh [host]
set -euo pipefail
host=${1:-worker2}
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
R=$host:/mnt/disk4/hive-dae
ssh -o BatchMode=yes "$host" 'mkdir -p /mnt/disk4/hive-dae/{sw,cluster,policies/r14,meta/nn,meta/pg,meta/logs/nn,meta/logs/rm,meta/logs/hs2,bundle,results}
for i in $(seq 1 '"${WORKERS:-12}"'); do
  mkdir -p /mnt/disk1/hive-dae/dn/w$i /mnt/disk2/hive-dae/dn/w$i /mnt/disk3/hive-dae/dn/w$i
  mkdir -p /mnt/disk1/hive-dae/nm/w$i /mnt/disk2/hive-dae/nm/w$i /mnt/disk3/hive-dae/nm/w$i
  if [ $((i % 2)) = 1 ]; then mkdir -p /mnt/disk2/hive-dae/logs/w$i; else mkdir -p /mnt/disk3/hive-dae/logs/w$i; fi
done'
rsync -a --delete "${JDK21_HOME:?}/"  "$R/sw/jdk21/"
rsync -a --delete "${HADOOP_DIST:?}/" "$R/sw/hadoop-3.4.1/"
rsync -a --delete "${TEZ_DIST:?}/"    "$R/sw/apache-tez-0.10.5-bin/"
rsync -a --delete "${HIVE_DIST:?}/"   "$R/sw/apache-hive-4.3.0-SNAPSHOT-bin/"
python3 "$here/gen-compose.py" "${WORKERS:-12}" > "$here/docker-compose.yml"
rsync -a --delete --exclude README.md "$here/" "$R/cluster/"
rsync -a "$here"/../*.sh "$here"/../JdbcRun.java "$here"/../udf "$here/run-scale.sh" "$here/run-series.sh" "$here/sample-disks.sh" "$here/reap-task-logs.sh" "$R/bundle/"
[ -n "${UDF_JARS:-}" ] && rsync -a $UDF_JARS "$R/policies/"
echo "deployed to $host; start with: ssh $host 'cd /mnt/disk4/hive-dae/cluster && docker compose up -d'"
