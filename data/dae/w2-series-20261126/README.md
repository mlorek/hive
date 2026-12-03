# Scale series on the single-host cluster, 10^6 to 10^9 rows

Superseded by `../w2-series-20261127/`, which repeats the series with the final settings.
This first pass is kept because it documents what failed and why the settings changed.

Measured on 2026-11-26 and 2026-11-27 with `../erase-vs-iceberg.sh` on the 12-worker cluster of `../cluster-w2/`.
The paper's cluster comparison table comes from the four-worker cluster of `../cluster/` and is a separate measurement.

Median time to physical erasure over five erasures of distinct subject batches, in seconds:

| Rows | Files | ERASE | Iceberg copy-on-write | ACID update mark | ACID update + major compaction |
|---|---|---|---|---|---|
| 10^6 | 10 | 5.5 | 15.2 | 1.5 | 25.8 |
| 10^7 | 10 | 7.6 | 34.5 | 6.1 | 30.3 |
| 10^8 | 20 | 17.7 | 155.5 | 13.5 | 44.2 |
| 10^9 | 200 | 36.9 | 2057.6 | 93.1 | 216.4 |

Every run left no residual subject data.
The ACID compaction is a single measurement per size.

## Configuration

- 48 index shards at every size (`anon.index.build.shards`).
  A lookup opens every shard file, which is a fixed cost that shows at 10^6 and 10^7 rows.
- Index reducers with 8 GB containers and a 6.5 GB heap.
- Iceberg `UPDATE` planned with `hive.auto.convert.sortmerge.join=false` at every size, because Hive's default plan fails at 10^9 rows.
  The default plan was not measured at the smaller sizes, where it works.
- Shuffle data uncompressed, and Tez keeping shuffle files until the session ends.
  `../cluster-w2/` has since changed both.

## Files

- `erase-vs-iceberg-proto-idx-<tag>.csv` and `-reps.csv`: one pair per size, with the columns described in `../README.md`.
  Tags `20261126202944`, `20261126203439`, `20261126204211` and `20261126134205` are 10^6, 10^7, 10^8 and 10^9 rows.
- The 10^9 pair is assembled from two passes over one archive.
  The first pass measured ERASE and ACID, and its five Iceberg updates failed in Hive.
  The second pass repeated the Iceberg updates with the join setting above and, reusing the tag, overwrote the first pass's CSVs.
  The ERASE and ACID rows were restored from the first pass's log (`first-pass-10e9-summary.log`).
  The script now gives a resumed run its own file names.
- `series-summary.log`: the result lines of the 10^6 to 10^8 runs and of the second 10^9 pass, with the index build times.
- `disk-samples-10e9.csv`: used space on the three data drives, HDFS usage, YARN containers and host memory, once a minute, over the 10^9 runs.

## Index build at 10^9 rows

A single-file build did not finish: its grouping stage ran 54 minutes on one core and its final stage failed with an out-of-memory error.
The 48-shard build took 11.6 minutes and wrote 85 GB.
Build times at the four sizes were 13 s, 24 s, 83 s and 699 s.
