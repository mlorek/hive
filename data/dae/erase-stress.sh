#!/bin/bash
# ============================================================
# ERASE stress runs on a Hive-on-Tez cluster (the paper's four-worker
# docker cluster: HDFS, YARN, HiveServer2 with an embedded metastore on
# Postgres). Two axes, one script:
#
#   batch axis  : BATCHES="1 10 100 1000 10000 100000 1000000"
#                 identities per ERASE, with ONE policy attached
#   policy axis : POLICIES="1 8 32 128"
#                 policies attached to the binding, at a fixed batch (PBATCH)
#
# Layout: ROWS rows in FILES ORC files, Protobuf bodies, U distinct subjects
# spread uniformly (uid = 1 + offset % U), so a batch touches every file once
# it holds more than a handful of subjects. A b-tree identity index is built.
#
# Per run it records wall time (HS2-side timestamps around the statement), the
# DAE_ERASE timers logged by ErasureRunCompletionHook (indexLookupUs, rewriteUs:
# task time summed over tasks), files rewritten and the audit status.
#
#   ROWS=10000000 FILES=20 U=1000000 REPS=3 ./erase-stress.sh batch
#   (SKIP_SETUP=1 TAG=<tag> reuses an already generated table)
#   ROWS=10000000 FILES=20 U=1000000 REPS=3 PBATCH=1000 ./erase-stress.sh policy
#
# Environment (defaults match the docker cluster of the reference setup):
#   JDK21_HOME     JDK 21 home (required)            HIVE_DIST  unpacked HiveDAE distribution (required)
#   POLICIES_DIR   host dir mounted in HS2 as /policies (required)   JDBC_JAR   hive-jdbc standalone jar
#   PORT           HiveServer2 port (20000)          HDFS_BASE  HDFS dir for the archive
#   JAR            bench-proto-udf.jar as HS2 sees it
#   POLDIR_HOST / POLDIR_HS2   policy directory on the host / as HS2 sees it
#   HS2_CONTAINER, PG_CONTAINER   container names (hive-hs2, hive-postgres)
#   OUTDIR         where the CSV and log go
#
# Identities are reused across runs: an already-erased subject is
# decoded, matched and rewritten exactly like a fresh one, so the work is the same.
# ============================================================
set -uo pipefail
# beeline needs JDK 21; the login shell defaults to 17, so do not inherit JAVA_HOME.
export JAVA_HOME=${JDK21_HOME:?set JDK21_HOME to a JDK 21 home}
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
JDBC_JAR=${JDBC_JAR:-$(ls "${HIVE_DIST:?set HIVE_DIST to the unpacked HiveDAE distribution}"/jdbc/hive-jdbc-*-standalone.jar | head -1)}
POLDIR_HOST=${POLDIR_HOST:-${POLICIES_DIR:?set POLICIES_DIR to the host directory mounted into HiveServer2 as /policies}/r14}   # bind-mounted into HS2 as /policies/r14
POLDIR_HS2=${POLDIR_HS2:-/policies/r14}
HS2_CONTAINER=${HS2_CONTAINER:-hive-hs2}
PG_CONTAINER=${PG_CONTAINER:-hive-postgres}
JAR=${JAR:-/policies/bench-proto-udf.jar}
PORT=${PORT:-20000}
URL="jdbc:hive2://localhost:${PORT}/default"
HDFS_BASE=${HDFS_BASE:-hdfs://namenode:9000/user/nous}

MODE=${1:-batch}
ROWS=${ROWS:-1000000}
FILES=${FILES:-10}
U=${U:-100000}
REPS=${REPS:-3}
BATCHES=${BATCHES:-"1 10 100 1000 10000 100000"}
POLICIES=${POLICIES:-"1 8 32 128"}
PBATCH=${PBATCH:-1000}
TAG=${TAG:-$(date -u +%m%d%H%M%S)}
DB=r14
TBL=arch_${MODE}_$TAG
OUTDIR=${OUTDIR:-$HERE/results}
mkdir -p "$OUTDIR" "$POLDIR_HOST"
CSV=$OUTDIR/r14-${MODE}-$TAG.csv
LOG=$OUTDIR/r14-${MODE}-$TAG.log
WORK=$(mktemp -d)

# Terminal-free JDBC runner (JdbcRun.java): beeline needs a pty on JDK 21 and a pty stalls
# on the multi-megabyte ERASE statements of the large batches.
bee()  { "$JAVA_HOME/bin/java" -cp "$JDBC_JAR" "$HERE/JdbcRun.java" "$URL" nous "$1" 2>&1 | grep -vE '^SLF4J|^WARNING'; }
pgq()  { docker exec "$PG_CONTAINER" psql -U hive4 -d hive4 -Atc "$1" 2>/dev/null; }
say()  { echo "$(date '+%T') $*" | tee -a "$LOG"; }

write_policy() {   # $1 = policy index (0 = the base policy)
  local i=$1 f="$POLDIR_HOST/r14_${TAG}_$1.erp"
  {
    echo "VERSION v1"
    echo "IDENTITY userId TYPE INT"
    echo "SCHEMA TYPE INT"
    echo
    echo "FOR SCHEMA 3"
    echo "    ERASE telephone, country, city"
    if [ "$i" -gt 0 ]; then      # extra policies also carry rules for schemas absent from the data
      echo
      echo "FOR SCHEMA $((1000 + i))"
      echo "    ERASE f1, f2, f3, f4"
    fi
  } > "$f"
}

attach_sql() {     # $1 = policy index
  local p="r14_${TAG}_$1"
  cat <<SQL
LOAD     ERASURE POLICY $p FROM '$POLDIR_HS2/$p.erp';
VALIDATE ERASURE POLICY $p;
ACTIVATE ERASURE POLICY $p;
ATTACH DATA ERASURE POLICY $p ON TABLE $TBL COLUMN body
  WITH ( SCHEMA FIELD (msg_type), ROW LOCATOR (msg_offset), COLUMN FORMAT (PROTOBUF) )
  RESOLUTION ( EXPLICIT );
SQL
}

say "== R1.4 $MODE: ROWS=$ROWS FILES=$FILES U=$U REPS=$REPS tag=$TAG table=$DB.$TBL =="

# ---- setup: table, data, base policy, index ----
CHUNK=$(( ROWS / FILES ))
W=$(python3 -c "import math;print(math.ceil(math.sqrt($CHUNK))-1)")
write_policy 0
{
  echo "ADD JAR $JAR;"
  echo "CREATE TEMPORARY FUNCTION gen_proto_body AS 'bench.GenProtoBody';"
  echo "CREATE DATABASE IF NOT EXISTS $DB;"
  echo "USE $DB;"      # DAE statements (ATTACH / INDEX / ERASE) take unqualified table names
  echo "CREATE EXTERNAL TABLE $TBL (msg_type int, msg_offset bigint, body binary) STORED AS ORC LOCATION '$HDFS_BASE/$TBL';"
  for f in $(seq 0 $((FILES-1))); do
    base=$(( f * CHUNK ))
    cat <<SQL
INSERT INTO $TBL
  SELECT 3, CAST($base + (x.p*($W+1)+y.p) AS bigint),
         gen_proto_body(1 + (($base + x.p*($W+1)+y.p) % $U))
  FROM (SELECT posexplode(split(space($W),' ')) AS (p,v)) x
  CROSS JOIN (SELECT posexplode(split(space($W),' ')) AS (p,v)) y
  WHERE (x.p*($W+1)+y.p) < $CHUNK;
SQL
  done
  attach_sql 0
  cat <<SQL
CREATE IDENTITY INDEX ix_$TBL ON TABLE $TBL (msg_offset)
    STORED AS BTREE WITH ( PAGE SIZE = 16384, BUFFER POOL SIZE = 16, POINTER TYPE INT );
ALTER IDENTITY INDEX ix_$TBL ON TABLE $TBL REBUILD;
SELECT concat('ROWS|', cast(count(*) as string)) FROM $TBL;
SQL
} > "$WORK/setup.sql"
if [ "${SKIP_SETUP:-0}" = "1" ]; then
  say "-- setup skipped (SKIP_SETUP=1): reusing $DB.$TBL"
  : > "$WORK/setup.out"
else
  say "-- setup: $FILES files, policy, b-tree index"
  bee "$WORK/setup.sql" > "$WORK/setup.out"
  grep -E "Error|FAILED" "$WORK/setup.out" | cut -c1-300 | tee -a "$LOG"
fi
say "   $(grep -oE 'ROWS\|[0-9]+' "$WORK/setup.out" | tail -1)  files=$(docker exec "$HS2_CONTAINER" /opt/hadoop/bin/hdfs dfs -ls "$HDFS_BASE/$TBL" 2>/dev/null | grep -cE '^-')"
TBLID=$(pgq "select t.\"TBL_ID\" from \"TBLS\" t join \"DBS\" d using(\"DB_ID\") where d.\"NAME\"='$DB' and t.\"TBL_NAME\"='$TBL'")
say "   tblId=$TBLID"
[ -z "$TBLID" ] && { say "setup failed: table not registered"; exit 1; }

echo "mode,rows,files,subjects,policies,batch,rep,wall_ms,index_lookup_us,rewrite_us,files_rewritten,status" > "$CSV"

erase_once() {     # $1 = policies attached, $2 = batch size, $3 = rep
  local P=$1 B=$2 r=$3 sql="$WORK/erase.sql" out="$WORK/erase.out"
  {
    echo "USE $DB;"
    echo "SELECT concat('TS0|', cast(unix_timestamp() as string), '|', cast(current_timestamp() as string));"
    # B distinct identities taken with a stride coprime to U, so a batch is spread over the
    # whole id space (and so over all files) instead of the first B ids.
    echo "ERASE FROM TABLE $TBL FOR IDENTITY VALUES ("
    python3 -c "
U,B=$U,$B
ids=[str(1+(i*499979)%U) for i in range(B)]
print(',\n'.join(','.join(ids[k:k+200]) for k in range(0,B,200)))"
    echo ");"
    echo "SELECT concat('TS1|', cast(current_timestamp() as string));"
  } > "$sql"
  local before; before=$(docker exec "$HS2_CONTAINER" grep -ac "closed run tblId=$TBLID " /tmp/root/hive.log 2>/dev/null)
  local w0 w1; w0=$(date +%s%3N)
  timeout "${RUN_TIMEOUT:-3600}" "$JAVA_HOME/bin/java" -cp "$JDBC_JAR" "$HERE/JdbcRun.java" "$URL" nous "$sql" > "$out" 2>&1
  local rc=$?
  w1=$(date +%s%3N)
  [ "$rc" = 124 ] && echo "Error: client timed out after ${RUN_TIMEOUT:-3600}s" >> "$out"
  local t0 t1 wall line lk rw fr st err
  t0=$(grep -oE 'TS0\|[0-9]+\|[0-9: .-]+' "$out" | tail -1 | cut -d'|' -f3)
  t1=$(grep -oE 'TS1\|[0-9: .-]+' "$out" | tail -1 | cut -d'|' -f2)
  if [ -n "$t0" ] && [ -n "$t1" ]; then
    wall=$(python3 -c "from datetime import datetime as d;f='%Y-%m-%d %H:%M:%S.%f';n=lambda x:(x.strip()+('' if '.' in x else '.0'))[:26];a=n('$t0');b=n('$t1');print(int((d.strptime(b,f)-d.strptime(a,f)).total_seconds()*1000))")
  else
    wall=$(( w1 - w0 ))      # fallback: client wall incl. beeline start-up
  fi
  # the hook logs to HS2's own log file inside the container, not to `docker logs`
  line=$(docker exec "$HS2_CONTAINER" grep -a "closed run tblId=$TBLID " /tmp/root/hive.log 2>/dev/null | tail -n +$(( ${before:-0} + 1 )) | tail -1)
  lk=$(echo "$line" | grep -oE 'indexLookupUs=[0-9]+' | cut -d= -f2)
  rw=$(echo "$line" | grep -oE 'rewriteUs=[0-9]+' | cut -d= -f2)
  fr=$(echo "$line" | grep -oE 'filesRewritten=[0-9]+' | cut -d= -f2)
  st=$(echo "$line" | grep -oE 'status=[A-Z_]+' | cut -d= -f2)
  err=$(grep -oE 'Error:.{0,160}' "$out" | head -1)
  [ -n "$err" ] && { st="ERROR"; say "   !! P=$P B=$B rep=$r: $err"; }
  echo "$MODE,$ROWS,$FILES,$U,$P,$B,$r,$wall,${lk:-},${rw:-},${fr:-},${st:-NOLOG}" >> "$CSV"
  say "   P=$P B=$B rep=$r wall=${wall}ms lookupUs=${lk:-?} rewriteUs=${rw:-?} files=${fr:-?} status=${st:-NOLOG}"
}

if [ "$MODE" = "batch" ]; then
  for B in $BATCHES; do
    for r in $(seq 1 "$REPS"); do erase_once 1 "$B" "$r"; done
  done
else
  attached=1
  for P in $POLICIES; do
    if [ "$P" -gt "$attached" ]; then
      echo "USE $DB;" > "$WORK/attach.sql"
      for i in $(seq "$attached" $((P-1))); do write_policy "$i"; attach_sql "$i" >> "$WORK/attach.sql"; done
      a0=$(date +%s%3N); bee "$WORK/attach.sql" > "$WORK/attach.out"; a1=$(date +%s%3N)
      grep -E "Error|FAILED" "$WORK/attach.out" | cut -c1-300 | tee -a "$LOG"
      say "-- attached policies $attached..$((P-1)) in $((a1-a0)) ms (incl. LOAD/VALIDATE/ACTIVATE, client wall)"
      attached=$P
    fi
    members=$(pgq "select count(*) from \"ERASURE_POLICY_BINDING_MEMBERS\" m join \"ERASURE_POLICY_BINDINGS\" b using(\"BINDING_ID\") where b.\"TBL_ID\"=$TBLID")
    say "   binding members in metastore: $members (expected $P)"
    for r in $(seq 1 "$REPS"); do erase_once "$P" "$PBATCH" "$r"; done
  done
fi

say "== done: $CSV =="
rm -rf "$WORK"
