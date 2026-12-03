#!/bin/bash
# Samples used space on the three data drives and YARN/HDFS state once a minute.
out=${1:-/mnt/disk4/hive-dae/results/disk-samples.csv}
[ -f "$out" ] || echo "ts,disk1_used_gb,disk2_used_gb,disk3_used_gb,hdfs_used_gb,yarn_running_containers,mem_used_gb" > "$out"
while true; do
  d1=$(df -BG --output=used /mnt/disk1 | tail -1 | tr -dc 0-9)
  d2=$(df -BG --output=used /mnt/disk2 | tail -1 | tr -dc 0-9)
  d3=$(df -BG --output=used /mnt/disk3 | tail -1 | tr -dc 0-9)
  m=$(curl -s -m 5 http://localhost:18088/ws/v1/cluster/metrics)
  c=$(echo "$m" | grep -o "\"containersAllocated\":[0-9]*" | tr -dc 0-9)
  h=$(curl -s -m 5 "http://localhost:19870/jmx?qry=Hadoop:service=NameNode,name=FSNamesystem" | grep -o "\"CapacityUsed\" : [0-9]*" | tr -dc 0-9)
  mem=$(free -g | awk "NR==2{print \$3}")
  echo "$(date +%FT%T),$d1,$d2,$d3,$(( ${h:-0} / 1073741824 )),${c:-},$mem" >> "$out"
  sleep 60
done
