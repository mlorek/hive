# Scale series on the single-host cluster, 10^6 to 10^10 rows, final settings

Measured on 2026-11-27 with `../cluster-w2/run-series.sh 6 7 8 9`, and on 2026-11-27 and 2026-11-28 with `run-series.sh 10`, on the 12-worker cluster of `../cluster-w2/`.
Each size has its own fresh archive and one pass of timed runs.
This series replaces `../w2-series-20261126/`, which used 48 index shards at every size, whole-file index reads and uncompressed shuffle data.
This series is the paper's cluster comparison table.

Median time to physical erasure over five erasures of distinct subject batches, in seconds:

| Rows | Files | Index shards | ERASE | Iceberg copy-on-write | ACID update mark | ACID update + major compaction |
|---|---|---|---|---|---|---|
| 10^6 | 10 | 1 | 4.0 | 12.6 | 2.1 | 20.6 |
| 10^7 | 10 | 1 | 5.4 | 31.6 | 5.6 | 24.0 |
| 10^8 | 20 | 3 | 13.6 | 154.7 | 14.2 | 44.9 |
| 10^9 | 200 | 24 | 14.6 | 1484.3 | 93.3 | 216.1 |
| 10^10 | 2000 | 240 | 25.6 | 15896.6 | 908.5 | 1943.9 |

Every run left no residual subject data.
Iceberg and the ACID compaction both doubled the stored bytes while they ran, at every size.
The ACID compaction is a single measurement per size.
At 10^10 rows the Iceberg figure is the median of three erasures, not five.
The first ERASE of each run is slower than the other four (20.4 s against 14.3 to 14.6 s at 10^9 rows), because it starts the Tez session.

## Configuration

- Index shards by one rule, one per 4x10^7 rows (`anon.index.build.shards`).
- On-demand index reads (`btree.paged.read`).
- Index reducers with 8 GB containers and a 6.5 GB heap.
- Shuffle data compressed with Snappy.
- Iceberg `UPDATE` planned with `hive.auto.convert.sortmerge.join=false` at every size, because Hive's default plan fails at 10^9 rows.
  The default plan was not measured at the smaller sizes, where it works.
- All five Iceberg repetitions of a size ran in one session, up to 10^9 rows.
  At 10^10 rows each of the three ran in its own session, which adds a few seconds of session start to about 4.4 hours.

## What differs at 10^10 rows

- The identity is a 32-bit integer in the message, so the identities outside the erased batch wrap at 2x10^9: the archive holds 2x10^9 of them with five messages each, where the smaller archives have one message per identity.
  The index therefore has a fifth as many keys per message.
- The index reducers fetch their shuffle input to disk.
  With the in-memory shuffle limits used up to 10^9 rows the first index build failed after 94 minutes, 103 of 240 reducers finishing.
- Task logs of finished attempts were deleted during the run (`../cluster-w2/reap-task-logs.sh`).
- The timed runs came from a resumed run on the kept archive, hence the `-r<timestamp>` in the file names.

## Build times

| Rows | Generation, Iceberg copy and policy | Index build |
|---|---|---|
| 10^6 | about 40 s | 16 s |
| 10^7 | about 60 s | 62 s |
| 10^8 | about 3 min | 156 s |
| 10^9 | 13 min | 739 s |
| 10^10 | 96 min, then 22 min for the Iceberg copy | 5407 s |

## Files

- `erase-vs-iceberg-proto-idx-<tag>.csv` and `-reps.csv`: one pair per size, with the columns described in `../README.md`.
  Tags `20261127090708`, `20261127091136`, `20261127093225`, `20261127095601` and `20261127214027-r20261128011606` are 10^6, 10^7, 10^8, 10^9 and 10^10 rows.
- `series-summary.log`: the result lines of the five runs with the index build times.
- `stored-bytes.csv`: bytes of the archive, the index, the Iceberg copy and the compacted ACID copy at 10^9 and 10^10 rows.
  The index is 2.3 times the archive at both sizes, because every message outside the erased batch has its own identity.
- `resources-10e10.csv`: elapsed time and allocated YARN core-hours and memory of each step of the 10^10 run.
  One Iceberg erasure takes 201 to 211 core-hours.
- `erase-timers-10e10.csv`: wall time between lock and completion, and the index-lookup and rewrite task times, of the five `ERASE` commands at 10^10 rows.
  The task times of the smaller sizes were not kept.
- `disk-samples-10e10.csv`: the same samples over the 10^10 run.
  Stored data peaked at 2.9 TB in HDFS, the drives at 3.5 TB in all (60%, 50% and 55% full), and host memory at 178 GB.
- `disk-samples.csv`: used space on the three data drives, HDFS usage, YARN containers and host memory, once a minute.
  The space outside HDFS in it is mostly task logs, which were at INFO level during this series and reached 325 GB.
