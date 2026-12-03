#!/bin/bash
# ============================================================
# File-rewrite overhead and the per-table run-lock under
# concurrent and frequent ERASE requests, on the four-worker cluster of cluster/.
#
# Uses two identical archives (10^7 Protobuf messages in 20 ORC files, 10^6
# subjects, b-tree index, one policy), TABLE_A and TABLE_B in database r14.
#
#   alone      one ERASE of BATCH identities on A, and on B
#   same       ERASE on A, and DELAY seconds later a second ERASE on A
#   different  ERASE on A and ERASE on B started together
#   sequence   NSEQ ERASE commands of BATCH/NSEQ identities each on A, back to back,
#              against one ERASE of BATCH identities (the "alone" row)
#
# Output: CSV  test,rep,client,table,identities,wall_ms,files_rewritten,status,error
# ============================================================
set -uo pipefail
export JAVA_HOME=${JDK21_HOME:?set JDK21_HOME to a JDK 21 home}
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
JDBC_JAR=${JDBC_JAR:-$(ls "${HIVE_DIST:?set HIVE_DIST to the unpacked HiveDAE distribution}"/jdbc/hive-jdbc-*-standalone.jar | head -1)}
URL="jdbc:hive2://localhost:${PORT:-20000}/default"
HS2_CONTAINER=${HS2_CONTAINER:-hive-hs2}
PG_CONTAINER=${PG_CONTAINER:-hive-postgres}
DB=r14
TABLE_A=${TABLE_A:-arch_batch_main}
TABLE_B=${TABLE_B:-arch_batch_lockb}
U=${U:-1000000}
BATCH=${BATCH:-1000}
NSEQ=${NSEQ:-10}
REPS=${REPS:-3}
DELAY=${DELAY:-3}
OUTDIR=${OUTDIR:-$HERE/results}
mkdir -p "$OUTDIR"
CSV=$OUTDIR/lock-contention-$(date -u +%Y%m%d).csv
WORK=$(mktemp -d)
echo "test,rep,client,table,identities,wall_ms,files_rewritten,status,error" > "$CSV"

pgq() { docker exec "$PG_CONTAINER" psql -U hive4 -d hive4 -Atc "$1" 2>/dev/null; }
tblid() { pgq "select t.\"TBL_ID\" from \"TBLS\" t join \"DBS\" d using(\"DB_ID\") where d.\"NAME\"='$DB' and t.\"TBL_NAME\"='$1'"; }

# write an ERASE script: $1 file, $2 table, $3 identities, $4 offset into the stride sequence
erase_sql() {
  {
    echo "USE $DB;"
    echo "SELECT concat('TS0|', cast(current_timestamp() as string));"
    echo "ERASE FROM TABLE $2 FOR IDENTITY VALUES ("
    python3 -c "
U,B,O=$U,$3,$4
ids=[str(1+((O+i)*499979)%U) for i in range(B)]
print(',\n'.join(','.join(ids[k:k+200]) for k in range(0,B,200)))"
    echo ");"
    echo "SELECT concat('TS1|', cast(current_timestamp() as string));"
  } > "$1"
}

run() { "$JAVA_HOME/bin/java" -cp "$JDBC_JAR" "$HERE/JdbcRun.java" "$URL" nous "$1" > "$2" 2>&1; }

# append one CSV row from a client's output: $1 test $2 rep $3 client $4 table $5 identities $6 outfile $7 hook-lines-before
record() {
  local out=$6 t0 t1 wall err line fr st
  t0=$(grep -oE 'TS0\|[0-9: .-]+' "$out" | tail -1 | cut -d'|' -f2)
  t1=$(grep -oE 'TS1\|[0-9: .-]+' "$out" | tail -1 | cut -d'|' -f2)
  wall=$(python3 -c "from datetime import datetime as d;f='%Y-%m-%d %H:%M:%S.%f';n=lambda x:(x.strip()+('' if '.' in x else '.0'))[:26];print(int((d.strptime(n('$t1'),f)-d.strptime(n('$t0'),f)).total_seconds()*1000))" 2>/dev/null)
  err=$(grep -oE 'Error:.{0,200}' "$out" | head -1 | tr ',' ';' | tr -d '"')
  if [ -n "$err" ]; then st=REFUSED; fr=0; else st=SUCCEEDED; fr=; fi
  echo "$1,$2,$3,$4,$5,${wall:-},$fr,$st,$err" >> "$CSV"
  echo "$(date '+%T') $1 rep=$2 $3 table=$4 n=$5 wall=${wall:-?}ms $st ${err:0:110}"
}

off=0
for r in $(seq 1 "$REPS"); do
  # ---- alone
  for t in "$TABLE_A" "$TABLE_B"; do
    erase_sql "$WORK/a.sql" "$t" "$BATCH" "$off"; off=$((off + BATCH))
    run "$WORK/a.sql" "$WORK/a.out"; record alone "$r" c1 "$t" "$BATCH" "$WORK/a.out"
  done
  # ---- same table: second request arrives while the first holds the lock
  erase_sql "$WORK/s1.sql" "$TABLE_A" "$BATCH" "$off"; off=$((off + BATCH))
  erase_sql "$WORK/s2.sql" "$TABLE_A" "$BATCH" "$off"; off=$((off + BATCH))
  run "$WORK/s1.sql" "$WORK/s1.out" & p1=$!
  sleep "$DELAY"
  run "$WORK/s2.sql" "$WORK/s2.out"
  wait $p1
  record same "$r" first "$TABLE_A" "$BATCH" "$WORK/s1.out"
  record same "$r" second "$TABLE_A" "$BATCH" "$WORK/s2.out"
  # ---- different tables together
  erase_sql "$WORK/d1.sql" "$TABLE_A" "$BATCH" "$off"; off=$((off + BATCH))
  erase_sql "$WORK/d2.sql" "$TABLE_B" "$BATCH" "$off"; off=$((off + BATCH))
  run "$WORK/d1.sql" "$WORK/d1.out" & p1=$!
  run "$WORK/d2.sql" "$WORK/d2.out" & p2=$!
  wait $p1 $p2
  record different "$r" c1 "$TABLE_A" "$BATCH" "$WORK/d1.out"
  record different "$r" c2 "$TABLE_B" "$BATCH" "$WORK/d2.out"
  # ---- NSEQ small requests back to back (one session), total wall
  small=$((BATCH / NSEQ))
  {
    echo "USE $DB;"
    echo "SELECT concat('TS0|', cast(current_timestamp() as string));"
    for i in $(seq 1 "$NSEQ"); do
      echo "ERASE FROM TABLE $TABLE_A FOR IDENTITY VALUES ("
      python3 -c "
U,B,O=$U,$small,$off
print(','.join(str(1+((O+i)*499979)%U) for i in range(B)))"
      echo ");"
      off=$((off + small))
    done
    echo "SELECT concat('TS1|', cast(current_timestamp() as string));"
  } > "$WORK/q.sql"
  run "$WORK/q.sql" "$WORK/q.out"; record "sequence_of_$NSEQ" "$r" c1 "$TABLE_A" "$BATCH" "$WORK/q.out"
done

echo "locks left RUNNING on the two tables: $(pgq "select count(*) from \"ERASURE_RUN_LOCK\" where \"STATUS\"='RUNNING' and \"TBL_ID\" in ($(tblid "$TABLE_A"),$(tblid "$TABLE_B"))")"
echo "== $CSV"
rm -rf "$WORK"
