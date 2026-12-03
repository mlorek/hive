#!/bin/bash
# ============================================================
# ERASE versus Iceberg copy-on-write versus ACID UPDATE (logical mark and
# UPDATE + major compaction), PROTOBUF bodies, indexed, clustered subject.
# Produces the cluster comparison table of the paper.
#
# Runs against a HiveServer2 over JDBC (JdbcRun.java, next to this script).
# Reference invocation on the four-worker docker cluster of cluster/:
#   JDK21_HOME=... HIVE_DIST=... POLICIES_DIR=... \
#   PORT=20000 ARCH_BASE=hdfs://namenode:9000/user/nous \
#   HDFS_FS="docker exec hive-hs2 /opt/hadoop/bin/hdfs dfs" \
#   ROWS=10000000 FILES=10 NSUBJ=5 REPS=5 ./erase-vs-iceberg.sh
#
# The faithful opaque-body comparison that surfaces the §5 index
# advantage:
#   * data is written as FILES separate ORC files; the subject's rows
#     live ONLY in file 0 (clustered), the rest carry a non-subject id;
#   * the archive carries the §5 BTREE implicit index, so ERASE prunes
#     straight to file 0 (no body scan);
#   * the Iceberg copy has NO uid column (the id is inside the opaque
#     Protobuf body), so its UPDATE must filter by proto_uid(body) -- a
#     full decode of every body, with no file-level pruning -- before a
#     copy-on-write rewrite.
#
# So ERASE ~ rewrite one file after an index lookup, while Iceberg ~
# decode every body across all files. ORC-only by default.
#   ROWS=1000000 FILES=10 ./erase-vs-iceberg.sh
# ============================================================
set -uo pipefail
# JDK 21 for the JDBC runner; do not inherit an older JAVA_HOME from the login shell.
export JAVA_HOME=${JDK21_HOME:?set JDK21_HOME to a JDK 21 home}
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
JDBC_JAR=${JDBC_JAR:-$(ls "${HIVE_DIST:?set HIVE_DIST to the unpacked HiveDAE distribution}"/jdbc/hive-jdbc-*-standalone.jar | head -1)}

ROWS=${ROWS:-1000}
SUBJECT=${SUBJECT:-1}
FILES=${FILES:-8}            # number of ORC files; subject lives only in file 0
SUBJ_ROWS=${SUBJ_ROWS:-100}  # SUBJECT rows per subject, clustered at the start of file 0
NSUBJ=${NSUBJ:-1}            # distinct subjects erased in one batch (ids SUBJECT..SUBJECT+NSUBJ-1)
WITH_INDEX=${WITH_INDEX:-1}  # 1 = build the §5 index (ERASE prunes); 0 = no index (ERASE full-scans)
DO_ACID=${DO_ACID:-1}        # 1 = also measure ACID UPDATE + compaction (managed transactional copy)
GEN_PAR=${GEN_PAR:-1}        # sessions generating archive files in parallel (needs HDFS_FS when > 1)
INDEX_SHARDS=${INDEX_SHARDS:-1}  # index files to build in parallel (anon.index.build.shards)
# INDEX_SETTINGS: optional SET statements issued before the index build, for example larger
# reducer containers ("SET hive.tez.container.size=8192;").
RESUME=${RESUME:-}           # "index": reuse the archive, Iceberg copy and policy of TAG, rebuild the index, go on
                             # "bench": reuse everything of TAG including the index, go on with the ACID copy
KEEP=${KEEP:-0}              # 1 = leave the tables and the archive in place at the end
SESSION_SPLIT=${SESSION_SPLIT:-0}  # 1 = run each Iceberg repetition in its own session (frees its shuffle files)
SKIP_ERASE=${SKIP_ERASE:-0}  # 1 = leave the ERASE runs out (to repeat only the competitors on a kept archive)
# ERASE_SETTINGS: optional SET statements issued before the ERASE runs, for example on-demand
# index reads ("SET btree.paged.read=true;"), which a large index needs.
# ICE_SETTINGS: optional SET statements issued before the Iceberg runs. Above about 10^9 rows
# Hive plans the copy-on-write UPDATE with a sort-merge-bucket join that fails at run time
# ("Was expecting dummy store operator"), which "SET hive.auto.convert.sortmerge.join=false;" avoids.
# The compaction wait polls SHOW COMPACTIONS up to COMPACT_POLLS times (default 240), pausing
# COMPACT_POLL_SLEEP seconds between polls (default 0). Raise both for archives above 10^8 rows.
REPS=${REPS:-3}             # repetitions per mode -> median / min-max dispersion
ICE_REPS=${ICE_REPS:-$REPS} # repetitions of the Iceberg runs (0 leaves them out); they dominate above 10^9 rows
read -r -a ICE_FMTS <<<"${ICE_FMTS:-ORC}"
PORT=${PORT:-10011}         # HS2 port (override for the cpu-cluster HS2)
URL="jdbc:hive2://localhost:${PORT}/default"
POLDIR_HOST=${POLDIR_HOST:-${POLICIES_DIR:?set POLICIES_DIR to the host directory mounted into HiveServer2 as /policies}/r14}   # host directory HS2 sees as POLDIR_HS2
POLDIR_HS2=${POLDIR_HS2:-/policies/r14}
JAR=${JAR:-/policies/bench-proto-udf.jar}                         # ADD JAR path as HS2 sees it (built from udf/)
BENCH_DIR=${BENCH_DIR:-$HERE/work}
OUT=${OUT:-$HERE/results}
mkdir -p "$BENCH_DIR" "$OUT" "$POLDIR_HOST"

TAG=${TAG:-$(date -u +%Y%m%d%H%M%S)}
RUNID=$TAG; [ -n "$RESUME" ] && RUNID=$TAG-r$(date -u +%Y%m%d%H%M%S)   # a resumed run keeps the earlier result files
CHUNK=$(( ROWS / FILES )); [ "$CHUNK" -lt 1 ] && CHUNK=1
W=$(python3 -c "import math;print(math.ceil(math.sqrt($CHUNK))-1)")
CUTOFF=$(date -u -d '+1 day' '+%Y-%m-%d %H:%M:%S')
IDS=$(seq -s, "$SUBJECT" $((SUBJECT + NSUBJ - 1)))      # rep-0 batch (shown in header)
ALL_IDS=$(seq -s, "$SUBJECT" $((SUBJECT + NSUBJ*REPS - 1)))   # union of every id erased across all reps (pii check)
ICE_ALL_IDS=$(seq -s, "$SUBJECT" $((SUBJECT + NSUBJ*(ICE_REPS > 0 ? ICE_REPS : 1) - 1)))   # the ids the Iceberg runs erase
ids_for_rep() { seq -s, $((SUBJECT + $1*NSUBJ)) $((SUBJECT + ($1+1)*NSUBJ - 1)); }   # rep r erases its own fresh NSUBJ-slice
ARCH=xbench_arch_$TAG
POL=xbench_pol_$TAG
ERP_HOST=$POLDIR_HOST/$POL.erp
ERP=$POLDIR_HS2/$POL.erp          # LOAD POLICY source as HS2 sees it
printf 'VERSION v1\nIDENTITY userId TYPE INT\nSCHEMA TYPE INT\n\nFOR SCHEMA 3\n    ERASE telephone, country, city\n' > "$ERP_HOST"
IDX=ix_xbench_$TAG
ARCH_BASE=${ARCH_BASE:-$BENCH_DIR}                     # parent dir for the external archive (set an HDFS dir for the cluster)
ARCH_LOC=${ARCH_LOC:-$ARCH_BASE/xbarch_$TAG}           # external archive LOCATION (unique per run via TAG)
ATBL=xbench_acid_$TAG                                   # managed transactional copy (ACID can't be external)
ACID_WH=${ACID_WH:-}   # default; re-derived from DESCRIBE FORMATTED after build
ACID_SETS="SET hive.support.concurrency=true; SET hive.txn.manager=org.apache.hadoop.hive.ql.lockmgr.DbTxnManager;"
icetbl() { echo "xbench_ice_${1,,}_$TAG"; }
# Terminal-free JDBC runner in place of beeline (which needs a pty on JDK 21).
jrun() { "$JAVA_HOME/bin/java" -cp "$JDBC_JAR" "$HERE/JdbcRun.java" "$URL" nous "$1" 2>&1 | grep -vE '^SLF4J|^WARNING'; }
# beex "<stmt>; <stmt>; ..."  : run statements given inline, one per ';'
beex() { local f; f=$(mktemp); printf '%s\n' "$1" | sed 's/; */;\n/g' > "$f"; jrun "$f"; rm -f "$f"; }
# bee -f FILE | bee -e "<stmts>" | bee --outputformat=tsv2 -e "<stmts>"
bee() {
  while [ $# -gt 0 ]; do
    case "$1" in
      -f) jrun "$2"; return ;;
      -e) beex "$2"; return ;;
      *)  shift ;;
    esac
  done
}
dirbytes() {  # logical bytes under a path/URI: local du when present; else "$HDFS_FS -du -s" (e.g. docker exec ... hdfs dfs); else hadoop fs
  local p="$1" lp
  lp=${p#file:}
  while [[ $lp == //* ]]; do lp=${lp#/}; done
  if [ -e "$lp" ]; then du -sb "$lp" 2>/dev/null | cut -f1; return; fi
  if [ -n "${HDFS_FS:-}" ]; then $HDFS_FS -du -s "$p" 2>/dev/null | awk 'NR==1 && $1 ~ /^[0-9]+$/{print $1}'; return; fi
  hadoop fs -du -s "$p" 2>/dev/null | awk 'NR==1 && $1 ~ /^[0-9]+$/{print $1}'
}
rmtree() {  # remove a path/URI, FS-agnostic (same FS detection as dirbytes)
  local p="$1" lp
  lp=${p#file:}
  while [[ $lp == //* ]]; do lp=${lp#/}; done
  if [ -e "$lp" ]; then rm -rf "$lp"; return; fi
  if [ -n "${HDFS_FS:-}" ]; then $HDFS_FS -rm -r -f "$p" >/dev/null 2>&1; return; fi
  hadoop fs -rm -r -f "$p" >/dev/null 2>&1
}
nfiles() {  # data-file count under a path/URI, FS-agnostic
  local p="$1" lp
  lp=${p#file:}; while [[ $lp == //* ]]; do lp=${lp#/}; done
  if [ -e "$lp" ]; then find "$lp" -type f ! -name '.*' 2>/dev/null | grep -vE '\.crc$' | wc -l; return; fi
  if [ -n "${HDFS_FS:-}" ]; then $HDFS_FS -ls "$p" 2>/dev/null | grep -cE '^-'; return; fi
  hadoop fs -ls "$p" 2>/dev/null | grep -cE '^-'
}
wait_compaction() {  # poll SHOW COMPACTIONS until table $1's major compaction reaches succeeded; echo final state
  local tbl="$1" i st last=""
  for i in $(seq 1 "${COMPACT_POLLS:-240}"); do
    [ "${COMPACT_POLL_SLEEP:-0}" != "0" ] && sleep "$COMPACT_POLL_SLEEP"
    st=$(beex "SHOW COMPACTIONS;" 2>/dev/null | grep -iw "$tbl" | grep -oiE 'succeeded|ready for cleaning|working|initiated|failed|did not initiate|refused' | tail -1)
    [ -n "$st" ] && last="$st"
    case "$st" in
      succeeded|"ready for cleaning") echo "$st"; return 0 ;;
      failed|"did not initiate"|refused) echo "$st"; return 1 ;;
    esac
  done
  echo "${last:-timeout}"; return 1
}
tbl_location() {  # on-disk LOCATION (URI) of a table, from DESCRIBE FORMATTED (works local or HDFS)
  beex "DESCRIBE FORMATTED $1;" 2>/dev/null | grep -i 'Location' \
    | grep -oE '(hdfs|file|s3a|abfss?|gs|wasbs?|ofs)://[^[:space:]]+|/[^[:space:]]+' | head -1
}

echo "== ERASE-vs-Iceberg (PROTOBUF): ROWS=$ROWS FILES=$FILES nsubj=$NSUBJ ids=($IDS) subj_rows=$SUBJ_ROWS index=$WITH_INDEX ice='${ICE_FMTS[*]}' tag=$TAG =="

# ---- Phase 1: multi-file generation (subject only in file 0) + index ----
SETUP=$BENCH_DIR/setup-$TAG.sql
SETUP2=$BENCH_DIR/setup2-$TAG.sql
# Every message outside the subject batch carries its own identity, 1000000 + its position.
# The identity is a 32-bit integer in the message, so positions wrap at 2x10^9: an archive
# above that size holds 2x10^9 such identities with several messages each.
gen_insert() {   # gen_insert FILE_NO TARGET_TABLE : one INSERT that writes one ORC file
  local f=$1 base=$(( $1 * (W+1) * (W+1) ))   # disjoint offset range per file (unique row locators)
  cat <<SQL
INSERT INTO $2
  SELECT 3, CAST($base + (x.p*($W+1)+y.p) AS bigint),
         gen_proto_body(CASE WHEN ($f = 0 AND (x.p*($W+1)+y.p) < $NSUBJ*$REPS*$SUBJ_ROWS) THEN $SUBJECT + ((x.p*($W+1)+y.p) % ($NSUBJ*$REPS)) ELSE CAST(1000000 + (($base + x.p*($W+1)+y.p) % 2000000000) AS INT) END)
  FROM (SELECT posexplode(split(space($W),' ')) AS (p,v)) x
  CROSS JOIN (SELECT posexplode(split(space($W),' ')) AS (p,v)) y
  LIMIT $CHUNK;
SQL
}
# Parallel generation: GEN_PAR sessions each write their share of the files into a staging
# table under $ARCH_LOC/_gen (hidden from the archive table), then the files are renamed
# into the archive directory. The result is the same set of files a serial run writes.
generate_parallel() {
  [ -n "${HDFS_FS:-}" ] || { echo "GEN_PAR > 1 needs HDFS_FS"; exit 1; }
  local k f i path
  for k in $(seq 0 $((GEN_PAR-1))); do
    {
      echo "ADD JAR $JAR;"
      echo "CREATE TEMPORARY FUNCTION gen_proto_body AS 'bench.GenProtoBody';"
      echo "DROP TABLE IF EXISTS ${ARCH}_g$k;"
      echo "CREATE EXTERNAL TABLE ${ARCH}_g$k (msg_type int, msg_offset bigint, body binary) STORED AS ORC LOCATION '$ARCH_LOC/_gen/g$k';"
      for f in $(seq "$k" "$GEN_PAR" $((FILES-1))); do gen_insert "$f" "${ARCH}_g$k"; done
    } > "$BENCH_DIR/gen-$TAG-$k.sql"
    jrun "$BENCH_DIR/gen-$TAG-$k.sql" > "$BENCH_DIR/gen-$TAG-$k.out" 2>&1 &
  done
  wait
  if grep -aql '^Error' "$BENCH_DIR"/gen-"$TAG"-*.out 2>/dev/null; then
    echo "generation failed: $(grep -ah '^Error' "$BENCH_DIR"/gen-"$TAG"-*.out | head -1 | cut -c1-300)"; exit 1
  fi
  # Rename the staged files into the archive directory. A rename can fail under load, so the
  # pass is repeated until the staging directory holds no file, and the directory is removed
  # only then. A file keeps its own name behind its session number, so a repeated pass cannot
  # collide with an earlier one.
  local pass left running
  for pass in 1 2 3 4 5; do
    running=0
    for k in $(seq 0 $((GEN_PAR-1))); do
      (
        for path in $($HDFS_FS -ls "$ARCH_LOC/_gen/g$k" 2>/dev/null | awk '/^-/{print $NF}'); do
          $HDFS_FS -mv "$path" "$ARCH_LOC/part-$(printf %03d "$k")-${path##*/}" >/dev/null 2>&1
        done
      ) &
      running=$((running+1))
      if [ "$running" -ge 8 ]; then wait; running=0; fi
    done
    wait
    left=$($HDFS_FS -ls -R "$ARCH_LOC/_gen" 2>/dev/null | grep -cE '^-')
    [ "$left" = "0" ] && break
    echo "   rename pass $pass left $left file(s) staged; repeating"
  done
  [ "$left" = "0" ] || { echo "files remain staged under $ARCH_LOC/_gen after 5 rename passes"; exit 1; }
  local drops=""
  for k in $(seq 0 $((GEN_PAR-1))); do drops="$drops DROP TABLE IF EXISTS ${ARCH}_g$k;"; done
  beex "$drops" >/dev/null 2>&1
  $HDFS_FS -rm -r -f "$ARCH_LOC/_gen" >/dev/null 2>&1
  local n; n=$(nfiles "$ARCH_LOC")
  [ "$n" = "$FILES" ] || { echo "parallel generation produced $n files, expected $FILES; see $BENCH_DIR/gen-$TAG-*.out"; exit 1; }
  rm -f "$BENCH_DIR"/gen-"$TAG"-*.sql "$BENCH_DIR"/gen-"$TAG"-*.out
}
{
cat <<SQL
ADD JAR $JAR;
CREATE TEMPORARY FUNCTION gen_proto_body AS 'bench.GenProtoBody';
DROP TABLE IF EXISTS $ARCH;
CREATE EXTERNAL TABLE $ARCH (msg_type int, msg_offset bigint, body binary)
  STORED AS ORC LOCATION '$ARCH_LOC';
SQL
if [ "$GEN_PAR" -le 1 ]; then
  for f in $(seq 0 $((FILES-1))); do gen_insert "$f" "$ARCH"; done
fi
} > "$SETUP"
{
for fmt in "${ICE_FMTS[@]}"; do
  ice=$(icetbl "$fmt")
  cat <<SQL
DROP TABLE IF EXISTS $ice;
CREATE TABLE $ice (msg_type int, msg_offset bigint, body binary)
  STORED BY ICEBERG STORED AS $fmt
  TBLPROPERTIES ('format-version'='2','write.update.mode'='copy-on-write','write.delete.mode'='copy-on-write','write.merge.mode'='copy-on-write');
INSERT INTO $ice SELECT * FROM $ARCH;
SQL
done
cat <<SQL
LOAD     ERASURE POLICY $POL FROM '$ERP';
VALIDATE ERASURE POLICY $POL;
ACTIVATE ERASURE POLICY $POL;
ATTACH DATA ERASURE POLICY $POL ON TABLE $ARCH COLUMN body
  WITH ( SCHEMA FIELD (msg_type), ROW LOCATOR (msg_offset), COLUMN FORMAT (PROTOBUF) )
  RESOLUTION ( EXPLICIT );
VALIDATE ERASURE BINDING ON TABLE $ARCH COLUMN body;
SQL
if [ "$WITH_INDEX" = "1" ]; then
cat <<SQL
CREATE IDENTITY INDEX $IDX ON TABLE $ARCH (msg_offset)
    STORED AS BTREE WITH ( PAGE SIZE = 16384, BUFFER POOL SIZE = 16, POINTER TYPE INT );
SQL
fi
} > "$SETUP2"
SETUP3=$BENCH_DIR/setup3-$TAG.sql
{
if [ "$WITH_INDEX" = "1" ]; then
cat <<SQL
SET anon.index.build.shards=$INDEX_SHARDS;
${INDEX_SETTINGS:-}
ALTER IDENTITY INDEX $IDX ON TABLE $ARCH REBUILD;
SQL
fi
} > "$SETUP3"
if [ -z "$RESUME" ]; then
  echo "-- building $FILES files (GEN_PAR=$GEN_PAR) + iceberg copy + policy ..."
  bee -f "$SETUP" | grep -vE 'package-scanning|logging.apache.org' || true
  [ "$GEN_PAR" -gt 1 ] && generate_parallel
  bee -f "$SETUP2" | grep -vE 'package-scanning|logging.apache.org' || true
else
  echo "-- resuming at '$RESUME' with the archive of tag $TAG"
fi
if [ "$RESUME" != "bench" ] && [ "$WITH_INDEX" = "1" ]; then
  echo "-- building the §5 index (INDEX_SHARDS=$INDEX_SHARDS) ..."
  T_IDX0=$(date +%s)
  IDX_OUT=$(bee -f "$SETUP3" | grep -vE 'package-scanning|logging.apache.org' || true)
  [ -n "$IDX_OUT" ] && printf '%s\n' "$IDX_OUT" | cut -c1-600
  echo "   index build: $(( $(date +%s) - T_IDX0 )) s"
  if printf '%s\n' "$IDX_OUT" | grep -q '^Error'; then echo "index build failed; stopping before the timed runs"; exit 1; fi
fi
echo "   arch rows: $(bee --outputformat=tsv2 -e "SELECT count(*) FROM $ARCH;" | grep -E '^[0-9]+$' | head -1)  files: $(nfiles "$ARCH_LOC")"
if [ "$DO_ACID" = "1" ]; then
  echo "-- building managed ACID transactional copy from the external archive ..."
  bee -e "$ACID_SETS DROP TABLE IF EXISTS $ATBL; CREATE TABLE $ATBL (msg_type int, msg_offset bigint, body binary) STORED AS ORC TBLPROPERTIES('transactional'='true'); INSERT INTO $ATBL SELECT * FROM $ARCH;" >/dev/null 2>&1
  ACID_LOC=$(tbl_location "$ATBL"); [ -n "$ACID_LOC" ] && ACID_WH=$ACID_LOC   # actual warehouse path (local or HDFS)
fi

# ---- Phase 2: timed benchmark ----
BENCH=$BENCH_DIR/bench-$TAG.sql
{
cat <<SQL
ADD JAR $JAR;
CREATE TEMPORARY FUNCTION proto_blank   AS 'bench.ProtoBlank';
CREATE TEMPORARY FUNCTION proto_uid     AS 'bench.ProtoUid';
CREATE TEMPORARY FUNCTION proto_country AS 'bench.ProtoCountry';
SQL
if [ "$SKIP_ERASE" != "1" ]; then
[ -n "${ERASE_SETTINGS:-}" ] && printf '%s\n' "$ERASE_SETTINGS"
for r in $(seq 0 $((REPS-1))); do ids=$(ids_for_rep $r); cat <<SQL
SELECT concat('TS|erase_${r}_0|', cast(current_timestamp() as string));
ERASE FROM TABLE $ARCH FOR IDENTITY VALUES ($ids);
SELECT concat('TS|erase_${r}_1|', cast(current_timestamp() as string));
SQL
done
cat <<SQL
SELECT concat('CHK|arch_pii|', cast(coalesce(sum(CASE WHEN proto_country(body) LIKE '%:[]' THEN 0 ELSE 1 END),0) as string)) FROM $ARCH WHERE proto_uid(body) IN ($ALL_IDS);
SQL
fi
[ -n "${ICE_SETTINGS:-}" ] && printf '%s\n' "$ICE_SETTINGS"
for fmt in "${ICE_FMTS[@]}"; do
  ice=$(icetbl "$fmt")
  echo "SELECT concat('BYTES|${fmt}_before|', cast(coalesce(sum(file_size_in_bytes),0) as string)) FROM default.$ice.all_files;"
  for r in $(seq 0 $((ICE_REPS-1))); do ids=$(ids_for_rep $r);
  if [ "$SESSION_SPLIT" = "1" ]; then echo "-- @@SESSION@@"; [ -n "${ICE_SETTINGS:-}" ] && printf '%s\n' "$ICE_SETTINGS"; fi
  cat <<SQL
SELECT concat('TS|upd_${fmt}_${r}_0|', cast(current_timestamp() as string));
UPDATE $ice SET body = proto_blank(body) WHERE proto_uid(body) IN ($ids);
SELECT concat('TS|upd_${fmt}_${r}_1|', cast(current_timestamp() as string));
SQL
  [ "$r" = "0" ] && echo "SELECT concat('BYTES|${fmt}_upd|', cast(coalesce(sum(file_size_in_bytes),0) as string)) FROM default.$ice.all_files;"
  cat <<SQL
SELECT concat('TS|exp_${fmt}_${r}_0|', cast(current_timestamp() as string));
ALTER TABLE $ice EXECUTE expire_snapshots('$CUTOFF');
SELECT concat('TS|exp_${fmt}_${r}_1|', cast(current_timestamp() as string));
SQL
  [ "$r" = "0" ] && echo "SELECT concat('BYTES|${fmt}_expire|', cast(coalesce(sum(file_size_in_bytes),0) as string)) FROM default.$ice.all_files;"
  done
  [ "$SESSION_SPLIT" = "1" ] && echo "-- @@SESSION@@"
  echo "SELECT concat('CHK|${fmt}_pii|', cast(coalesce(sum(CASE WHEN proto_country(body) LIKE '%:[]' THEN 0 ELSE 1 END),0) as string)) FROM $ice WHERE proto_uid(body) IN ($ICE_ALL_IDS);"
done
} > "$BENCH"
echo "-- running timed benchmark ..."
if [ "$SESSION_SPLIT" = "1" ]; then
  # One HiveServer2 session per part: the shuffle files of a job are released when its
  # session ends, and several Iceberg updates in one session add up.
  rm -f "$BENCH".part*
  awk -v base="$BENCH.part" 'NR<=4{hdr=hdr $0 "\n"; next} /^-- @@SESSION@@$/{n++; next} {f=sprintf("%s%03d", base, n); if(!(f in seen)){printf "%s", hdr > f; seen[f]=1} print >> f}' "$BENCH"
  RAW=""
  for part in "$BENCH".part*; do RAW="$RAW$(jrun "$part")"$'\n'; done
  rm -f "$BENCH".part*
else
  RAW=$(jrun "$BENCH")
fi
[ -n "${DEBUG_RAW:-}" ] && { printf '%s\n' "$RAW" > "$OUT/bench_raw_$RUNID.txt"; cp "$BENCH" "$OUT/bench_sql_$RUNID.sql"; }

ms() { date -u -d "$1" +%s%3N 2>/dev/null; }
declare -A T
while IFS= read -r line; do
  lbl=$(cut -d'|' -f2 <<<"$line"); ts=$(cut -d'|' -f3 <<<"$line"); T[$lbl]=$(ms "${ts:0:23}")
done < <(printf '%s\n' "$RAW" | grep -E '^TS\|')
dlt() { local a=${T[$1]:-} b=${T[$2]:-}; [ -n "$a" ] && [ -n "$b" ] && echo $(( b - a )) || echo "?"; }
sum_ms() { local t=0 x; for x in "$@"; do [ "$x" = "?" ] && { echo "?"; return; }; t=$((t+x)); done; echo "$t"; }
stats() {  # echo "median min max" over integer args, ignoring '?'
  local v=() x; for x in "$@"; do [ "$x" != "?" ] && v+=("$x"); done
  [ ${#v[@]} -eq 0 ] && { echo "? ? ?"; return; }
  local -a s; mapfile -t s < <(printf '%s\n' "${v[@]}" | sort -n)
  local n=${#s[@]} med
  if (( n % 2 )); then med=${s[n/2]}; else med=$(( (s[n/2-1]+s[n/2]) / 2 )); fi
  echo "$med ${s[0]} ${s[n-1]}"
}
fmtd() { [ "$2" = "$3" ] && echo "$1" || echo "$1 ($2..$3)"; }   # median (min..max)
byval() { printf '%s\n' "$RAW" | grep "^BYTES|$1|" | cut -d'|' -f3; }
chk()   { printf '%s\n' "$RAW" | grep "^CHK|$1|"   | cut -d'|' -f3; }

ARCH_DU=$(dirbytes "$ARCH_LOC")
erase_t=(); for r in $(seq 0 $((REPS-1))); do erase_t+=("$(dlt erase_${r}_0 erase_${r}_1)"); done
read -r EMED EMIN EMAX <<<"$(stats "${erase_t[@]}")"
EMODE=$([ "$WITH_INDEX" = "1" ] && echo "index prune" || echo "no-index scan")
ECSV=$([ "$WITH_INDEX" = "1" ] && echo "ERASE_INDEXED" || echo "ERASE_NOINDEX")

if [ "$DO_ACID" = "1" ]; then
  ACID_FNS="ADD JAR $JAR; CREATE TEMPORARY FUNCTION proto_blank AS 'bench.ProtoBlank'; CREATE TEMPORARY FUNCTION proto_uid AS 'bench.ProtoUid';"
  A_BEFORE=$(dirbytes "$ACID_WH")
  # rep 0 UPDATE = the logical mark (a merge-on-read delta); du after captures the delta.
  ARAW=$(beex "$ACID_SETS $ACID_FNS SELECT concat('TS|aupd_0_0|', cast(current_timestamp() as string)); UPDATE $ATBL SET body=proto_blank(body) WHERE proto_uid(body) IN ($(ids_for_rep 0)); SELECT concat('TS|aupd_0_1|', cast(current_timestamp() as string));")
  A_AFTERUPD=$(dirbytes "$ACID_WH")
  # ONE real major compaction to completion = ACID's PHYSICAL-erasure cost: rewrites the
  # base without the PII and reclaims the delta. Needs the compactor worker enabled.
  ARAW2=""
  T_CMP0=$(date +%s%3N)
  beex "$ACID_SETS ALTER TABLE $ATBL COMPACT 'major';" >/dev/null 2>&1
  ACMP_STATE=$(wait_compaction "$ATBL")
  T_ACMP=$(( $(date +%s%3N) - T_CMP0 ))
  A_AFTERCMP=$(dirbytes "$ACID_WH")
  AREST=""
  if [ "$REPS" -gt 1 ]; then
    RSQL=""
    for r in $(seq 1 $((REPS-1))); do ids=$(ids_for_rep $r)
      RSQL="$RSQL SELECT concat('TS|aupd_${r}_0|', cast(current_timestamp() as string)); UPDATE $ATBL SET body=proto_blank(body) WHERE proto_uid(body) IN ($ids); SELECT concat('TS|aupd_${r}_1|', cast(current_timestamp() as string));"
    done
    AREST=$(beex "$ACID_SETS $ACID_FNS $RSQL")
  fi
  ACHK=$(beex "$ACID_SETS ADD JAR $JAR; CREATE TEMPORARY FUNCTION proto_country AS 'bench.ProtoCountry'; CREATE TEMPORARY FUNCTION proto_uid AS 'bench.ProtoUid'; SELECT concat('CHK|acid_pii|', cast(coalesce(sum(CASE WHEN proto_country(body) LIKE '%:[]' THEN 0 ELSE 1 END),0) as string)) FROM $ATBL WHERE proto_uid(body) IN ($ALL_IDS);")
  while IFS= read -r line; do lbl=$(cut -d'|' -f2 <<<"$line"); ts=$(cut -d'|' -f3 <<<"$line"); T[$lbl]=$(ms "${ts:0:23}"); done < <(printf '%s\n%s\n%s\n' "$ARAW" "$ARAW2" "$AREST" | grep -E '^TS\|')
  acid_t=(); for r in $(seq 0 $((REPS-1))); do acid_t+=("$(dlt aupd_${r}_0 aupd_${r}_1)"); done
  read -r AMED AMIN AMAX <<<"$(stats "${acid_t[@]}")"
  ACID_CC=$(printf '%s\n' "$ACHK" | grep '^CHK|acid_pii|' | cut -d'|' -f3)
fi

CSV=$OUT/erase-vs-iceberg-proto-idx-$RUNID.csv
echo "rows,files,nsubj,reps,mode,t_conform_med_ms,t_conform_min_ms,t_conform_max_ms,order_preserved,bytes_before,bytes_after_upd,bytes_after_expire,subj_pii_left" > "$CSV"
echo "$ROWS,$FILES,$NSUBJ,$REPS,$ECSV,$EMED,$EMIN,$EMAX,true,${ARCH_DU:-?},${ARCH_DU:-?},${ARCH_DU:-?},$(chk arch_pii)" >> "$CSV"
RCSV=$OUT/erase-vs-iceberg-proto-idx-$RUNID-reps.csv     # long format: one row per (mode, rep)
echo "rows,files,nsubj,mode,rep,conform_ms" > "$RCSV"
for i in "${!erase_t[@]}"; do echo "$ROWS,$FILES,$NSUBJ,$ECSV,$i,${erase_t[$i]}" >> "$RCSV"; done

echo
echo "============ RESULTS (PROTOBUF, indexed, ROWS=$ROWS, FILES=$FILES, NSUBJ=$NSUBJ, REPS=$REPS) ============"
printf "  %-22s %-20s %6s   %s\n" "mode" "conform med(min..max)" "order" "storage bytes / note"
printf "  %-22s %-20s %6s   %s\n" "ERASE ($EMODE)" "$(fmtd "$EMED" "$EMIN" "$EMAX")" "yes" "in-place swap, du=${ARCH_DU:-?}  pii_left=$(chk arch_pii)"
for fmt in "${ICE_FMTS[@]}"; do
  ice_t=(); for r in $(seq 0 $((ICE_REPS-1))); do ice_t+=("$(sum_ms "$(dlt upd_${fmt}_${r}_0 upd_${fmt}_${r}_1)" "$(dlt exp_${fmt}_${r}_0 exp_${fmt}_${r}_1)")"); done
  read -r IMED IMIN IMAX <<<"$(stats "${ice_t[@]}")"
  for i in "${!ice_t[@]}"; do echo "$ROWS,$FILES,$NSUBJ,ICEBERG_$fmt,$i,${ice_t[$i]}" >> "$RCSV"; done
  bb=$(byval ${fmt}_before); bu=$(byval ${fmt}_upd); bx=$(byval ${fmt}_expire); cc=$(chk ${fmt}_pii)
  printf "  %-22s %-20s %6s   %s -> %s -> %s  pii_left=%s\n" "ICEBERG($fmt) full-scan" "$(fmtd "$IMED" "$IMIN" "$IMAX")" "no" "${bb:-?}" "${bu:-?}" "${bx:-?}" "$cc"
  echo "$ROWS,$FILES,$NSUBJ,$ICE_REPS,ICEBERG_$fmt,$IMED,$IMIN,$IMAX,false,${bb:-?},${bu:-?},${bx:-?},$cc" >> "$CSV"
done
if [ "$DO_ACID" = "1" ]; then
  A_PHYS=$(sum_ms "${AMED:-?}" "${T_ACMP:-?}")
  printf "  %-22s %-20s %6s   %s -> %s   pii_left=%s\n" "ACID update (mor)" "$(fmtd "${AMED:-?}" "${AMIN:-?}" "${AMAX:-?}")" "no" "${A_BEFORE:-?}" "${A_AFTERUPD:-?}" "${ACID_CC:-?}"
  printf "  %-22s %-20s %6s   %s -> %s   compaction=%sms (%s)\n" "ACID +major compact" "${A_PHYS:-?}" "no" "${A_AFTERUPD:-?}" "${A_AFTERCMP:-?}" "${T_ACMP:-?}" "${ACMP_STATE:-?}"
  echo "$ROWS,$FILES,$NSUBJ,$REPS,ACID_UPDATE_LOGICAL,${AMED:-?},${AMIN:-?},${AMAX:-?},false,${A_BEFORE:-?},${A_AFTERUPD:-?},${A_AFTERUPD:-?},${ACID_CC:-?}" >> "$CSV"
  echo "$ROWS,$FILES,$NSUBJ,$REPS,ACID_PHYS_UPD_COMPACT,${A_PHYS:-?},${A_PHYS:-?},${A_PHYS:-?},false,${A_BEFORE:-?},${A_AFTERUPD:-?},${A_AFTERCMP:-?},${ACID_CC:-?}" >> "$CSV"
  for i in "${!acid_t[@]}"; do echo "$ROWS,$FILES,$NSUBJ,ACID_UPDATE,$i,${acid_t[$i]}" >> "$RCSV"; done
fi
echo "  (ERASE prunes via the §5 index; Iceberg + ACID full-scan via proto_uid. 'ACID update (mor)' = the fast merge-on-read mark (PII still in base); 'ACID +major compact' = UPDATE + a completed major-compaction JOB (${T_ACMP:-?}ms, state '${ACMP_STATE:-?}') that rewrites the base without the PII. Its storage shows the transient ~2x footprint (new base + obsolete old base); the async Cleaner GCs the old base afterwards, analogous to Iceberg's expire_snapshots.)"
echo "  csv: $CSV"
echo "  per-rep csv: $RCSV"

if [ "$KEEP" = "1" ]; then echo "== done (tables kept, tag $TAG) =="; exit 0; fi
DROPS="DROP TABLE IF EXISTS $ARCH;"
for fmt in "${ICE_FMTS[@]}"; do DROPS="$DROPS DROP TABLE IF EXISTS $(icetbl "$fmt");"; done
bee -e "$DROPS" >/dev/null 2>&1
[ "$DO_ACID" = "1" ] && bee -e "$ACID_SETS DROP TABLE IF EXISTS $ATBL;" >/dev/null 2>&1
rmtree "$ARCH_LOC"; rm -f "$SETUP" "$SETUP2" "$SETUP3" "$BENCH" "$ERP_HOST"
echo "== done =="
