# Single-host scale-out cluster (worker2)

This directory defines the cluster used for the runs above 10^8 rows and for the scale series of `../w2-series-20261126/`.
It is a variant of `../cluster/` sized for one 32-core, 251 GB host with four drives.
Everything specific to that host lives here, so the setup can be rebuilt from this directory and the software distributions alone.

## Layout

| What | Where on the host |
|---|---|
| HDFS data, one directory per worker on each drive | `/mnt/disk1`, `/mnt/disk2`, `/mnt/disk3`, under `hive-dae/dn/wN` |
| YARN local and shuffle directories | the same three drives, under `hive-dae/nm/wN` |
| Worker logs | `/mnt/disk2` for odd workers, `/mnt/disk3` for even ones, under `hive-dae/logs/wN` |
| JDK 21, Hadoop, Tez, Hive | `/mnt/disk4/hive-dae/sw/` |
| This directory, deployed | `/mnt/disk4/hive-dae/cluster/` |
| NameNode metadata, metastore database, master logs | `/mnt/disk4/hive-dae/meta/` |
| Policy files and UDF jars, mounted as `/policies` | `/mnt/disk4/hive-dae/policies/` |
| Bundle scripts | `/mnt/disk4/hive-dae/bundle/` |
| Results | `/mnt/disk4/hive-dae/results/` |

The host is a 32-core AMD Ryzen Threadripper 3970X (64 threads) with 251 GiB of memory, running Debian 13 and Docker 29.10.
The data drives are a 3.2 TB Samsung PM1733, a 2 TB Samsung 980 PRO and a 2 TB Samsung 990 PRO, and the software and metadata drive is a SATA SSD.
The software is Hadoop 3.4.1, Tez 0.10.5, the HiveDAE build of Hive 4.3.0, JDK 21 and PostgreSQL 16.

The cluster has 14 Hadoop nodes as containers: one NameNode, one ResourceManager, and 12 workers that each run a DataNode and a NodeManager.
HiveServer2 with an embedded metastore and PostgreSQL run beside them.
Each worker offers 4 cores and 16 GB to YARN, 48 cores and 192 GB in total.
`gen-compose.py N` writes `docker-compose.yml` for N workers.

## Deploying and starting

```bash
JDK21_HOME=... HADOOP_DIST=... TEZ_DIST=... HIVE_DIST=... UDF_JARS=.../bench-proto-udf.jar ./deploy.sh worker2
ssh worker2 'cd /mnt/disk4/hive-dae/cluster && docker compose up -d'
```

`deploy.sh` creates the directories, copies the software, regenerates and copies the definition, and copies the bundle scripts.
A change to `conf/` needs the containers restarted: `docker compose down` and `up -d` in the deployed directory.
All data sits in bind-mounted directories, so a restart keeps HDFS and the metastore.

## Running

`run-scale.sh` wraps `../erase-vs-iceberg.sh` with the settings every scale shares, and is run on the host.

```bash
ssh worker2
cd /mnt/disk4/hive-dae/bundle
nohup ./sample-disks.sh /mnt/disk4/hive-dae/results/disks.csv >/dev/null 2>&1 &
ROWS=1000000000 FILES=200 NSUBJ=10 INDEX_SHARDS=48 GEN_PAR=16 KEEP=1 \
  nohup ./run-scale.sh > /mnt/disk4/hive-dae/results/run.log 2>&1 &
```

To stop a run, kill by process name and then the YARN applications.
`pkill -f` over ssh matches the ssh shell itself and must not be used.

```bash
pkill -x run-scale.sh; pkill -x erase-vs-iceber
for a in $(curl -s 'http://localhost:18088/ws/v1/cluster/apps?states=RUNNING,ACCEPTED' | grep -o 'application_[0-9_]*' | sort -u); do
  docker exec hive-resourcemanager /opt/hadoop/bin/yarn application -kill "$a"
done
```

A JDBC client that is not killed keeps sending its remaining statements, so check that no `JdbcRun` process is left.

## Settings that differ from `../cluster/`, and why

Each of these was found by a failure or a measurement at 10^9 rows.

| Setting | Value | Reason |
|---|---|---|
| `dfs.replication` | 1 | One host: replication guards only against a drive failure and doubles the space. |
| `dfs.datanode.data.dir` | three directories per worker | One per data drive, filled by available space. |
| `yarn.nodemanager.local-dirs` | three directories per worker | Shuffle files spread over all three drives. |
| `yarn.nodemanager.resource.memory-mb`, `cpu-vcores` | 16384, 4 | Four 4 GB tasks per worker. |
| `yarn.scheduler.capacity.maximum-am-resource-percent` | 0.5 | The default 0.1 let only 9 of 16 parallel generation sessions run. |
| `tez.am.resource.memory.mb`, heap | 4096, 3276 MB | Jobs above 10^9 rows have tens of thousands of tasks. |
| `tez.am.dag.cleanup.on.completion` | true | Set, but without effect here: Tez deletes a finished job's shuffle files only through its own shuffle handler, and the cluster uses the MapReduce one. Shuffle files are released when the session ends. |
| `SESSION_SPLIT=1` for 10^10 rows (in `run-series.sh`) | one session per Iceberg repetition | Five Iceberg updates in one session held about 750 GB of compressed shuffle files at 10^9 rows. |
| `hive.tez.log.level` | WARN | Sets the task root logger to WARN, but the generation `INSERT` still logs one INFO line per row (`tez.ObjectCache`), 0.86 GB per archive file. At 10^9 rows the task logs took 325 GB, which an earlier reading of the disk samples mistook for shuffle files. |
| `reap-task-logs.sh` (run as root during long runs) | deletes logs of finished task attempts each minute | At 10^10 rows the per-row logging filled the log drives at about 36 GB a minute, enough to pass the 90% limit before generation ended. |
| `hive.exec.compress.intermediate`, `tez.runtime.compress` | true, Snappy | One Iceberg update at 10^9 rows took 34 minutes and about 520 GB of non-HDFS space uncompressed, and 25 minutes and about 240 GB compressed. |
| Index reducers (in `run-scale.sh`) | 8 GB container, 6.5 GB heap, small shuffle buffers | The task heap is pinned at 3.2 GB in `conf/`. With it the index reducers failed with `OutOfMemoryError` in the Tez shuffle. |
| `hive.auto.convert.sortmerge.join` for the Iceberg runs (in `run-scale.sh`) | false | Hive's default plan for the copy-on-write `UPDATE` fails at 10^9 rows with "Was expecting dummy store operator". |
| `anon.index.build.shards` (as `INDEX_SHARDS`) | one per 4x10^7 rows: 1, 1, 3, 24, 240 from 10^6 to 10^10 | A single-file index build runs its two reduce stages on one core each and did not finish at 10^9 rows. |
| `btree.paged.read`, `directory.paged.read` | true | With whole-file index reads an `ERASE` at 10^9 rows took 128 s on 24 shards of 3.5 GB (37 s on 48 shards). With on-demand reads it takes 15 s. |

The series of `../w2-series-20261126/` was measured before the compression, scheduler, application-master and on-demand-read settings were added, with 48 shards at every size.
`../w2-series-20261127/` repeats it with them and with the shard rule, and is the series to use.
The task log level was still INFO in both.

## Capacity notes

HDFS reports about 77 TB because twelve DataNodes share three drives.
The usable space is about 5.8 TB: a NodeManager marks itself unhealthy when a drive passes 90% and a job then waits without an error.
At 10^9 rows the archive takes 44 GB, the 48-shard index 85 GB, the Iceberg copy 44 GB and the ACID copy 90 GB after compaction.
