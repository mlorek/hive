#!/bin/bash
# The scale series on the worker2 cluster: one fresh archive per size, one configuration.
# Shards follow one rule, one per 4x10^7 rows. Sizes are given as arguments (default 6 7 8 9).
#   nohup ./run-series.sh 6 7 8 9 > /mnt/disk4/hive-dae/results/series.log 2>&1 &
cd /mnt/disk4/hive-dae/bundle || exit 1
[ $# -eq 0 ] && set -- 6 7 8 9
for e in "$@"; do
  case "$e" in
    6)  ROWS=1000000     FILES=10   NSUBJ=5  SHARDS=1   PAR=8  KEEP=0 ;;
    7)  ROWS=10000000    FILES=10   NSUBJ=5  SHARDS=1   PAR=8  KEEP=0 ;;
    8)  ROWS=100000000   FILES=20   NSUBJ=10 SHARDS=3   PAR=16 KEEP=0 ;;
    9)  ROWS=1000000000  FILES=200  NSUBJ=10 SHARDS=24  PAR=24 KEEP=1 ;;
    10) ROWS=10000000000 FILES=2000 NSUBJ=10 SHARDS=240 PAR=24 KEEP=1; export SESSION_SPLIT=1 ICE_REPS=${ICE_REPS:-3} ;;
    *)  echo "unknown size 10^$e"; exit 1 ;;
  esac
  echo "######## 10^$e ROWS=$ROWS FILES=$FILES NSUBJ=$NSUBJ SHARDS=$SHARDS"
  ROWS=$ROWS FILES=$FILES NSUBJ=$NSUBJ INDEX_SHARDS=$SHARDS GEN_PAR=$PAR KEEP=$KEEP ./run-scale.sh
done
