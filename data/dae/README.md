# HiveDAE evaluation bundle

This directory holds what is needed to reproduce the evaluation of the HiveDAE paper: the measured datasets, the scripts that render the figures, the drivers of the cluster experiments, and the definition of the cluster they ran on.
Every figure and table of the evaluation maps to one harness, one dataset and, for figures, one rendering script.
The map is in the next section.
Figure and table numbers follow the revised manuscript, and "S" numbers refer to the supplementary material.

## Figure and table map

| Paper item | What it shows | Harness or driver | Dataset in this directory | Rendering |
|---|---|---|---|---|
| Fig. 3 | Microbenchmark heatmaps, index and format | `TestPerf` through `run-microbench.sh` | `microbench-perf-canonical-540.csv` | `microbench_heatmaps.py` |
| Table 2 | Index structures, short form | `IndexStructureBench.java` through `index-structure-bench.sh` | `index-structure-20261125.csv`, `index-structure-heap-20261125.csv` | table, values read from the CSVs |
| Fig. 4(a) to (c) | Conflict detector, VALIDATE, ATTACH latency | `TestGovernancePerf`, full configuration | `gov-stats-full-20261125.csv` | `gov_plot.py` |
| Fig. 4(d) | Audit query latency against trail size | `TestGovernancePerf` | `gov-audit-scale-1780439803329.csv` | `gov_audit_scale.py` |
| Table 3 | `ERASE` against the batch size, cluster | `erase-stress.sh batch` | `erase-stress-batch-20261125.csv` | table |
| Table 4 | Time to physical erasure: `ERASE`, Iceberg, ACID, 10^6 to 10^10 messages | `erase-vs-iceberg.sh` through `cluster-w2/run-series.sh` | `w2-series-20261127/erase-vs-iceberg-proto-idx-*.csv`, one pair per size | table |
| Tables S12, S13 | Build of those archives, and resources at 10^10 messages | the same runs | `w2-series-20261127/series-summary.log`, `stored-bytes.csv`, `resources-10e10.csv`, `erase-timers-10e10.csv` | table |
| Table S5 | Run-lock under concurrent and frequent `ERASE` | `lock-contention.sh` | `lock-contention-20261125.csv` | table |
| Table S6 | Traversal behaviour under mismatch | `TestTraversalFailureModes`, `TestTraversalFailureRun` (unit and end-to-end tests under `ql/src/test`) | none, the tests assert each row | table |
| Table S7 | Index structures, full grid | as Table 2 | as Table 2 | table |
| Table S10 | Governance runners under stress | `TestGovernancePerf`, stress configuration | `gov-stress-20261125.csv` | table |
| Stress text of Section 6.3 | `ERASE` against the number of attached policies | `erase-stress.sh policy` | `erase-stress-policy-20261125.csv` | text |
| Fig. S5 | Standalone benchmark, wall time against batch | `TestStandaloneScale` | `standalone-scale-1795642753499.csv` | `standalone_scale.py` |
| Fig. S6 | Time to physical erasure per mode, 10^6 rows | `TestErasureVsAcidUpdate` | `update-compare-acid-1780419490810.csv` | `gov_update_compare.py` |
| Property S6 | Exhaustive check of the privilege model | `privilege-model/privilege_model.py` | none, the script reads the Java sources | text |
| Figs. S2 to S4, Tables S8, S9 | Production archive: statistics, distribution of affected messages, execution time | production deployment | not redistributed | not reproducible from this bundle |

Fig. 1, Fig. 2 and Fig. S1 are diagrams drawn in the manuscript sources and have no data behind them.
Table 1, Tables S1 to S4 and Table S11 are descriptive.
The production archive behind Figs. S2 to S4 and Tables S8 and S9 is operator-confidential and its cluster is no longer reachable, so neither the data nor those figures can be regenerated here.
The two tables hold the aggregate statistics recorded while it ran.

## Requirements

- JDK 21, a full JDK with `javac`.
- Maven 3.9 or later, to build the engine and run the Java harnesses.
- PostgreSQL as the metastore database of the Java harnesses (the measurements used version 17), holding the schema of `standalone-metastore/metastore-server/src/main/sql/postgres/hive-schema-4.3.0.postgres.sql`, which includes the HiveDAE tables.
- Python 3.10 or later with `numpy` and `matplotlib`, installed with `pip install -r requirements.txt`.
- Docker with the compose plugin, for the cluster experiments only.
- Unpacked Hadoop 3.4.1 and Tez 0.10.5 binary distributions, for the cluster experiments only.

The cluster scripts read their locations from five environment variables.

| Variable | Meaning |
|---|---|
| `JDK21_HOME` | JDK 21 home |
| `HIVE_DIST` | the unpacked HiveDAE distribution, built from this tree with `mvn -DskipTests install` followed by `mvn -Pdist -DskipTests package -pl packaging`, and found under `packaging/target/` |
| `HADOOP_DIST` | the unpacked `hadoop-3.4.1` |
| `TEZ_DIST` | the unpacked `apache-tez-0.10.5-bin` |
| `POLICIES_DIR` | an empty host directory, mounted into HiveServer2 as `/policies`, for policy files and the benchmark UDF jars |

## Rendering the figures from the shipped data

```bash
python3 microbench_heatmaps.py out/                                   # Fig. 3 and the other five (K, FN) panels
python3 gov_plot.py gov-stats-full-20261125.csv out/                  # Fig. 4(a) to (c)
python3 gov_audit_scale.py gov-audit-scale-1780439803329.csv out/gov-audit.pdf   # Fig. 4(d)
python3 standalone_scale.py standalone-scale-1795642753499.csv out/   # Fig. S5
python3 gov_update_compare.py update-compare-acid-1780419490810.csv out/   # Fig. S6
python3 analyze_microbench.py                                         # prints the checks behind the Section 6.2 statements
```

`gov_plot.py` also writes a `gov-audit.pdf` from the audit rows of its input, so run `gov_audit_scale.py` after it when both write to the same directory.

## Re-measuring on one machine

The Java harnesses live in `ql/src/test/org/apache/hadoop/hive/ql/anon/perf` and run only with `-Dperf.run=true`.
They use a local warehouse directory and the PostgreSQL metastore named in `data/conf/hive-site.xml` (database `hive4t` on localhost by default).
Each writes a time-stamped CSV into the directory given by `-Dperf.out`.

```bash
# Fig. 3: generate the corpus, then measure 540 cells with 5 repetitions each
./run-microbench.sh gen
./run-microbench.sh perf
python3 merge_chunks.py            # stitches the resumable batches into microbench-perf-canonical-540.csv

# Fig. 4 and Table S10
mvn -pl ql test -Dperf.run=true -Dtest=TestGovernancePerf -Dgov.perf.full=true -Dperf.out=../data/dae
mvn -pl ql test -Dperf.run=true -Dtest=TestGovernancePerf -Dgov.perf.extreme=true -Dperf.out=../data/dae

# Fig. S5 and Fig. S6
mvn -pl ql test -Dperf.run=true -Dtest=TestStandaloneScale -Dperf.out=../data/dae
mvn -pl ql test -Dperf.run=true -Dtest=TestErasureVsAcidUpdate -Dperf.out=../data/dae
```

The `microbench-perf-<timestamp>.csv` files and their `-summary-` companions are the resumable batches that `merge_chunks.py` stitches into the canonical dataset, and they are kept so that the merge can be repeated.
`microbench_perf.py` draws a per-format view of the same data that the paper does not use.
The full microbenchmark corpus needs up to about 400 GB of disk and the full governance sweep runs for several hours.

## Re-measuring on the cluster

`cluster/` defines the four-worker Hive-on-Tez cluster of the paper as a docker compose project: one HDFS NameNode, one YARN ResourceManager, four workers that each run a DataNode and a NodeManager, HiveServer2 with an embedded metastore, and PostgreSQL.
`cluster/conf` holds the Hadoop, Tez and Hive configuration the measurements used.
Each worker is limited to 21 GB of memory and offers 18 GB to YARN, set by `mem_limit` in `cluster/docker-compose.yml` and `yarn.nodemanager.resource.memory-mb` in `cluster/conf/hadoop/yarn-site.xml`, so the host needs about 96 GB for the whole cluster.

```bash
export JDK21_HOME=... HIVE_DIST=... HADOOP_DIST=... TEZ_DIST=... POLICIES_DIR=...
./udf/build.sh "$POLICIES_DIR"                 # benchmark UDF jars, compiled against the distribution
(cd cluster && docker compose up -d)           # HiveServer2 listens on localhost:20000

# Table 3 and the policy-count runs
ROWS=10000000 FILES=20 U=1000000 REPS=3 ./erase-stress.sh batch
SKIP_SETUP=1 TAG=<tag printed by the batch run> PBATCH=1000 ./erase-stress.sh policy

# The comparison script on this cluster (Table 4 itself is run on cluster-w2/, see below)
PORT=20000 ARCH_BASE=hdfs://namenode:9000/user/nous \
HDFS_FS="docker exec hive-hs2 /opt/hadoop/bin/hdfs dfs" \
ROWS=10000000 FILES=10 NSUBJ=5 REPS=5 ./erase-vs-iceberg.sh

# Table S5: two identical archives, then the contention scenarios
TAG=main  ROWS=10000000 FILES=20 U=1000000 BATCHES="1000" ./erase-stress.sh batch
TAG=lockb ROWS=10000000 FILES=20 U=1000000 BATCHES="1000" ./erase-stress.sh batch
TABLE_A=arch_batch_main TABLE_B=arch_batch_lockb ./lock-contention.sh
```

For archives above 10^8 rows `erase-vs-iceberg.sh` takes further settings, described at the top of the script: `GEN_PAR` generates the archive files in parallel sessions, `INDEX_SHARDS` builds the index as that many files in parallel (`anon.index.build.shards`), `INDEX_SETTINGS` and `ICE_SETTINGS` pass `SET` statements to the index build and to the Iceberg runs, and `RESUME`, `KEEP` and `SKIP_ERASE` continue on an archive a previous run left in place.

The scripts talk to HiveServer2 through `JdbcRun.java`, a small JDBC runner that needs no terminal.
The UDFs of `udf/` generate the synthetic message bodies and read the identity out of a body for the baselines that have no index.
Each script writes its CSV into `results/` next to it, or into the directory named by `OUTDIR` (`OUT` for `erase-vs-iceberg.sh`), and prints the path.

`cluster-page/` is the same cluster with a 16 MB HDFS block size, used for the index measurement of Table 2 and Table S7, where the block size has to be small against the index file for a paged read to be visible.

```bash
(cd cluster-page && docker compose up -d && docker compose --profile bench run --rm page-bench)
```

The bench prints `CSV,` and `HEAP,` lines, which are the rows of the two `index-structure` files.

## Runs above 10^8 rows

`cluster-w2/` defines a 12-worker variant of the cluster on a single 32-core host with four drives, with its deployment and run scripts and the settings large archives needed.
`w2-series-20261127/` holds a scale series from 10^6 to 10^10 rows measured on it, and `w2-series-20261126/` the first pass that it replaces.
Each has its own README.
That series is the paper's cluster comparison table.
The `erase-vs-iceberg-proto-idx-20260531*.csv` files in this directory are an earlier measurement of the same comparison on the four-worker cluster, up to 10^8 rows, which the paper no longer reports.

## Privilege model

```bash
python3 privilege-model/privilege_model.py
```

The script enumerates the reachable states of the privilege model and checks the invariants listed in its header.
It extracts the command guards from the Java sources of this tree and fails when they differ from the model, so it has to be run from inside the source tree.

## Dataset columns

| File | Columns |
|---|---|
| `microbench-perf-canonical-540.csv` | `id` cell, `num_k` searched users, `ratio`, `unique` users, `f_len` field length, `ser_fmt`, `ix_type`, then per repetition `run_num` the wall `time`, `anon_time`, `index_time` and `seek_time`, and the corpus descriptors `total_msg`, `pii_msg`, `msg_per_usr` |
| `gov-stats-full-*.csv`, `gov-stress-*.csv` | sweep point (`S` schemas, `R` rules per schema, `P` policies, `mode`, `conflict_density`), `runner` (`V` validate, `D` detect, `A` attach, `U` audit, `L` load), `time_us`, `run_num`, and the counts the runner produced |
| `gov-audit-scale-*.csv` | `trail_size`, `rep`, `latency_ms`, `rows` |
| `erase-stress-*.csv` | `mode`, `rows`, `files`, `subjects`, `policies`, `batch`, `rep`, `wall_ms`, `index_lookup_us` and `rewrite_us` (task time summed over tasks), `files_rewritten`, `status` |
| `erase-vs-iceberg-proto-idx-*.csv` | `rows`, `files`, `nsubj`, `reps`, `mode`, median, minimum and maximum time to conformance in ms, `order_preserved`, bytes before, after the update and after expiry or compaction, residual subject rows |
| `index-structure-*.csv` | `structure`, `page_kb`, `mode` (eager or on demand), `batch`, `rep`, `file_bytes`, `hdfs_bytes` transferred, `latency_ms`, `hits`, and in the `-heap` file `min_heap_mb` |
| `lock-contention-*.csv` | `test` scenario, `rep`, `client`, `table`, `identities`, `wall_ms`, `files_rewritten`, `status`, `error` |
| `update-compare-acid-*.csv` | `mode`, `subject_count`, `table_rows`, `t_conform_ms`, `bytes_after`, `read_lat_ms`, `order_preserved`, `run_num` |
| `standalone-scale-*.csv` | `total_rows`, `batch_size`, `wall_time_ms`, bytes and file counts before and after, `files_rewritten`, `messages_per_file`, `error` |

The first line of every CSV names its columns exactly.
