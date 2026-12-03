#!/bin/sh
# Index-structure bench driver, run inside the cpu-page network (page-bench service):
#   cd cluster-page && docker compose up -d && docker compose --profile bench run --rm page-bench
# (the compose file mounts this directory as /bench; the bench is compiled on first use)
# Environment: N (index entries), KS (batch sizes), REPS, HEAP_K (batch size of the heap
# sweep), BASE (HDFS directory), CLASSES (directory holding the compiled bench).
# Output on stdout: BUILT,... / CSV,... / HEAP,structure,page_kb,mode,K,min_heap_mb lines.
set -e

N=${N:-1000000}
KS=${KS:-"1 10 100 1000 10000"}
REPS=${REPS:-5}
HEAP_K=${HEAP_K:-100}
BASE=${BASE:-/bench-structure}
CLASSES=${CLASSES:-/bench-build}
CP="$(/opt/hadoop/bin/hadoop classpath):/opt/hive/lib/*:$CLASSES"
JAVA="$JAVA_HOME/bin/java --add-opens java.base/java.lang=ALL-UNNAMED --add-opens java.base/java.nio=ALL-UNNAMED"

if [ ! -f "$CLASSES/IndexStructureBench.class" ]; then
  mkdir -p "$CLASSES"
  "$JAVA_HOME/bin/javac" -nowarn -cp "$CP" -d "$CLASSES" "$(dirname "$0")/IndexStructureBench.java"
fi

i=0
until /opt/hadoop/bin/hdfs dfs -ls / >/dev/null 2>&1; do
  i=$((i + 1)); [ "$i" -gt 90 ] && { echo "HDFS not ready"; exit 1; }
  sleep 2
done

if [ "${SKIP_BUILD:-0}" != "1" ]; then
  /opt/hadoop/bin/hdfs dfs -rm -r -f "$BASE" >/dev/null 2>&1 || true
  $JAVA -Xmx24g -cp "$CP" IndexStructureBench build "$N" "$BASE" 2>/dev/null | grep '^BUILT'
fi

CONFIGS="btree:8:eager btree:8:ondemand btree:128:eager btree:128:ondemand btree:1024:eager btree:1024:ondemand directory:0:eager directory:0:ondemand tabular:0:eager"

# latency and bytes, generous heap
for cfg in $CONFIGS; do
  s=${cfg%%:*}; rest=${cfg#*:}; p=${rest%%:*}; m=${rest#*:}
  for k in $KS; do
    $JAVA -Xmx16g -cp "$CP" IndexStructureBench lookup "$s" "$p" "$m" "$k" "$REPS" "$BASE" "$N" 2>/dev/null | grep '^CSV' || echo "FAILED,$s,$p,$m,$k"
  done
done

# smallest heap in which one batch of HEAP_K lookups completes
for cfg in $CONFIGS; do
  s=${cfg%%:*}; rest=${cfg#*:}; p=${rest%%:*}; m=${rest#*:}
  found=none
  for h in 32 64 128 256 512 1024 2048 4096 8192 16384; do
    if $JAVA -Xmx${h}m -cp "$CP" IndexStructureBench lookup "$s" "$p" "$m" "$HEAP_K" 1 "$BASE" "$N" >/dev/null 2>&1; then
      found=$h; break
    fi
  done
  echo "HEAP,$s,$p,$m,$HEAP_K,$found"
done
