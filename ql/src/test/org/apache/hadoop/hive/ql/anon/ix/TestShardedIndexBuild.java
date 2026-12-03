/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hadoop.hive.ql.anon.ix;

import java.io.Closeable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.api.ColumnInternalFormat;
import org.apache.hadoop.hive.metastore.api.ErasureRunAudit;
import org.apache.hadoop.hive.metastore.api.ErasureRunStatus;
import org.apache.hadoop.hive.metastore.api.Index;
import org.apache.hadoop.hive.metastore.api.IndexType;
import org.apache.hadoop.hive.ql.Driver;
import org.apache.hadoop.hive.ql.anon.FileType;
import org.apache.hadoop.hive.ql.anon.builders.AlterIndexStatementBuilder;
import org.apache.hadoop.hive.ql.anon.builders.EraseStatementBuilder;
import org.apache.hadoop.hive.ql.anon.convert.JsonBodyConverter;
import org.apache.hadoop.hive.ql.anon.e2e.BaseEndToEndTest;
import org.apache.hadoop.hive.ql.anon.index.IndexReader;
import org.apache.hadoop.hive.ql.anon.tez.IndexReaderFactory;
import org.apache.hadoop.hive.ql.anon.tez.IndexResultConverter;
import org.apache.hadoop.hive.ql.anon.utils.MessageUtils;
import org.apache.hadoop.hive.ql.anon.utils.Utils;
import org.apache.hadoop.hive.ql.processors.CommandProcessorException;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.MapWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.Writable;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import static org.apache.hadoop.hive.ql.anon.consts.BtreeConst.BTREE_CONF_BUFFER_SIZE;
import static org.apache.hadoop.hive.ql.anon.consts.BtreeConst.BTREE_CONF_DUMP_BYTES_PER_ROW;
import static org.apache.hadoop.hive.ql.anon.consts.BtreeConst.BTREE_CONF_PAGE_HEADER_SIZE;
import static org.apache.hadoop.hive.ql.anon.consts.BtreeConst.BTREE_CONF_PAGE_SIZE;
import static org.apache.hadoop.hive.ql.anon.consts.BtreeConst.INDEX_ADDR_TYPE;
import static org.apache.hadoop.hive.ql.anon.consts.BtreeConst.INDEX_KEY_TYPE;
import static org.apache.hadoop.hive.ql.anon.consts.BtreeConst.INDEX_VALUE_TYPES;

/**
 * An index built as several shard files ({@code anon.index.build.shards}) must hold every
 * identity in exactly one shard and locate the same messages as a single-file index, for
 * all three index structures.
 *
 * <p>The rebuild query ends in {@code DISTRIBUTE BY key SORT BY key} when the index is
 * sharded. The tests read each shard file back through the structure's own reader, so a
 * hit also shows that the keys of the shard are in the order the structure searches by.
 * Each message carries its own identity, so the identities of every data file spread over
 * several shards and one ERASE reaches a data file through more than one shard.
 */
public class TestShardedIndexBuild extends BaseEndToEndTest {

  private static final int FILES = 3;
  private static final int SHARDS = 4;

  private int perFile;

  @Test
  public void btreeIndexInShards() throws Exception {
    eraseThroughShardedIndex("bt");
  }

  @Test
  public void directoryIndexInShards() throws Exception {
    eraseThroughShardedIndex("lk");
  }

  @Test
  public void tabularIndexInShards() throws Exception {
    eraseThroughShardedIndex("tb");
  }

  @Test
  public void btreeShardsPartitionTheIdentities() throws Exception {
    shardsPartitionTheIdentities("bt");
  }

  @Test
  public void directoryShardsPartitionTheIdentities() throws Exception {
    shardsPartitionTheIdentities("lk");
  }

  @Test
  public void tabularShardsPartitionTheIdentities() throws Exception {
    shardsPartitionTheIdentities("tb");
  }

  @Test
  public void moreShardsThanIdentitiesStillLocatesEveryIdentity() throws Exception {
    provision("bt", 2);
    rebuild("anon.index.build.shards", 16);
    final List<String> shards = shardFiles();
    Assertions.assertTrue(shards.size() >= 1 && shards.size() <= 16,
        "at most one file per shard, got " + shards.size());
    for (int id = 1; id <= FILES * 2; id++) {
      Assertions.assertEquals(1, hits(shards, id), "identity " + id + " is held by exactly one shard");
    }
    eraseAndVerify(1, 4, 6);
  }

  @Test
  public void groupingReducersAloneKeepTheIndexInOneFile() throws Exception {
    provision("bt", 40);
    rebuild("anon.index.build.reducers", 4);
    final List<String> shards = shardFiles();
    Assertions.assertEquals(1, shards.size(),
        "anon.index.build.reducers parallelises the grouping stage and leaves the index in one file");
    for (int id = 1; id <= FILES * 40; id++) {
      Assertions.assertEquals(1, hits(shards, id), "identity " + id + " is in the index");
    }
    eraseAndVerify(3, 41, 42, 120);
  }

  @Test
  public void singleShardStaysOneFile() throws Exception {
    provision("bt", 12);
    alterIndex();
    Assertions.assertEquals(1, shardFiles().size(), "the default build writes the index as one file");
    eraseAndVerify(1, 2, 3, 4, 13, 14, 25, 26, 27);
  }

  @Test
  public void extractReadsThroughAShardedIndex() throws Exception {
    provision("bt", 12);
    rebuild("anon.index.build.shards", SHARDS);
    Assertions.assertTrue(shardFiles().size() > 1);
    execute("EXTRACT FROM TABLE %s COLUMN %s FOR IDENTITY VALUES (2, 14, 27)".formatted(tblName, bColName));
    final long tblId = hive.getTable(tblName).getTTable().getId();
    final List<ErasureRunAudit> runs = hive.getErasureRunsForTable(tblId, Long.MIN_VALUE, Long.MAX_VALUE, null, null);
    Assertions.assertEquals(1, runs.size());
    Assertions.assertEquals(ErasureRunStatus.EXTRACTED, runs.get(0).getStatus(),
        "EXTRACT over identities held by different shards completes");
    Assertions.assertEquals((long) FILES * 12, count("SELECT count(*) FROM " + tblName), "the archive is unchanged");
    Assertions.assertEquals(0L, count("SELECT count(*) FROM " + tblName + " WHERE " + bColName
        + " LIKE '%\"telephone\":\"\"%'"), "EXTRACT erases nothing");
  }

  @Test
  public void resultsOfSeveralShardsMergePerDataFile() {
    final Map<Writable, MapWritable> byFile = new LinkedHashMap<>();
    IndexResultConverter.mergeInto(byFile, result("f1", 10L, "f2", 20L));
    IndexResultConverter.mergeInto(byFile, result("f1", 11L, "f3", 30L));
    Assertions.assertEquals(3, byFile.size(), "one entry per data file");
    Assertions.assertEquals(new HashSet<Writable>(Arrays.asList(new LongWritable(10L), new LongWritable(11L))),
        byFile.get(new Text("f1")).keySet(), "locators of one data file from two shards are united");
    Assertions.assertEquals(1, byFile.get(new Text("f2")).size());
    Assertions.assertEquals(1, byFile.get(new Text("f3")).size());
  }

  private void eraseThroughShardedIndex(final String kind) throws Exception {
    provision(kind, 12);
    rebuild("anon.index.build.shards", SHARDS);
    final int files = shardFiles().size();
    Assertions.assertTrue(files > 1 && files <= SHARDS, "the index is written as several shard files, got " + files);
    eraseAndVerify(1, 2, 3, 4, 13, 14, 25, 26, 27);
  }

  /** DISTRIBUTE BY key: every identity is in exactly one shard, and no shard is left out. */
  private void shardsPartitionTheIdentities(final String kind) throws Exception {
    provision(kind, 100);
    rebuild("anon.index.build.shards", SHARDS);
    final List<String> shards = shardFiles();
    Assertions.assertEquals(SHARDS, shards.size(), "300 identities fill every one of the " + SHARDS + " shards");

    final int[] perShard = new int[shards.size()];
    final List<Integer> notExactlyOnce = new ArrayList<>();
    for (int id = 1; id <= FILES * 100; id++) {
      int found = 0;
      for (int s = 0; s < shards.size(); s++) {
        if (hits(shards.subList(s, s + 1), id) == 1) {
          found++;
          perShard[s]++;
        }
      }
      if (found != 1) {
        notExactlyOnce.add(id);
      }
    }
    Assertions.assertEquals(List.of(), notExactlyOnce, "identities not held by exactly one shard");
    for (int s = 0; s < perShard.length; s++) {
      Assertions.assertTrue(perShard[s] > 0 && perShard[s] < FILES * 100,
          "shard " + s + " holds a proper share of the identities, got " + perShard[s]);
    }
    for (final int absent : new int[] {0, FILES * 100 + 1, 1_000_000}) {
      Assertions.assertEquals(0, hits(shards, absent), "an identity the archive lacks is in no shard: " + absent);
    }
  }

  private void provision(final String kind, final int identitiesPerFile) throws CommandProcessorException {
    this.perFile = identitiesPerFile;
    this.internalFormat = ColumnInternalFormat.JSON;
    this.fileType = FileType.ORC;
    final String run = Long.toString(System.nanoTime(), 36);
    this.tblName = "t_shard_" + kind + "_" + run;
    this.indexName = "ix_shard_" + kind + "_" + run;
    create();
    truncate();
    for (int f = 0; f < FILES; f++) {
      final StringBuilder sql = new StringBuilder("INSERT INTO TABLE " + tblName + " VALUES ");
      for (int i = 0; i < perFile; i++) {
        final int id = f * perFile + i + 1;
        final String body = JsonBodyConverter.serializeMsg(MessageUtils.createMsg3(id, 20));
        sql.append(i == 0 ? "" : ",").append("(3,").append(1000 + id).append(",'").append(body).append("')");
      }
      execute(sql.toString());
    }
    createPolicy();
    setPolicy();
    switch (kind) {
      case "bt":
        createBtreeIndex();
        break;
      case "lk":
        createDirectoryIndex();
        break;
      default:
        createTabularIndex();
    }
  }

  private void rebuild(final String setting, final int value) throws CommandProcessorException {
    final HiveConf buildConf = new HiveConf(conf);
    buildConf.setInt(setting, value);
    final Driver buildDriver = new Driver(buildConf);
    try {
      buildDriver.run(new AlterIndexStatementBuilder(indexName, tblName).build());
    } finally {
      buildDriver.close();
    }
  }

  private void eraseAndVerify(final int... ids) throws CommandProcessorException {
    execute(new EraseStatementBuilder(tblName).withIds(ids).build());

    final Set<Integer> erased = new HashSet<>();
    for (final int id : ids) {
      erased.add(id);
    }
    final List<Integer> wronglyKept = new ArrayList<>();
    final List<Integer> wronglyErased = new ArrayList<>();
    for (int id = 1; id <= FILES * perFile; id++) {
      final boolean blank = count("SELECT count(*) FROM " + tblName + " WHERE " + bColName
          + " LIKE '%\"userId\":" + id + ",%' AND " + bColName + " LIKE '%\"telephone\":\"\"%'") == 1L;
      if (erased.contains(id) && !blank) {
        wronglyKept.add(id);
      }
      if (!erased.contains(id) && blank) {
        wronglyErased.add(id);
      }
    }
    Assertions.assertEquals(List.of(), wronglyKept, "every requested identity must be erased");
    Assertions.assertEquals(List.of(), wronglyErased, "no other identity may be erased");
    Assertions.assertEquals((long) FILES * perFile, count("SELECT count(*) FROM " + tblName),
        "no message may be lost or duplicated");
  }

  private Index index() throws Exception {
    for (final Index ix : hive.getIndexes("default", tblName, (short) -1)) {
      if (ix.isSetIndexType()) {
        return ix;
      }
    }
    throw new AssertionError("no identity index on " + tblName);
  }

  /** The index files, as the lookup lists them. */
  private List<String> shardFiles() throws Exception {
    final Path dir = new Path(hive.getTable(index().getIndexTableName()).getSd().getLocation());
    final FileSystem fs = dir.getFileSystem(conf);
    final List<String> files = new ArrayList<>();
    for (final FileStatus f : fs.listStatus(dir)) {
      final String n = f.getPath().getName();
      if (f.isFile() && !n.startsWith(".") && !n.startsWith("_")) {
        files.add(f.getPath().toString());
      }
    }
    return files;
  }

  /** Number of the given shard files whose own reader finds the identity. */
  private int hits(final List<String> shards, final int identity) throws Exception {
    final Index ix = index();
    final Configuration readConf = new Configuration(conf);
    final int pageSize = ix.getPageSize();
    readConf.setInt(BTREE_CONF_BUFFER_SIZE, ix.getBufferPoolSize() * pageSize);
    readConf.setInt(BTREE_CONF_PAGE_SIZE, pageSize);
    readConf.setInt(BTREE_CONF_PAGE_HEADER_SIZE, 64);
    readConf.setInt(BTREE_CONF_DUMP_BYTES_PER_ROW, pageSize);
    if (ix.getIndexType() != IndexType.TABULAR) {
      readConf.set(INDEX_ADDR_TYPE, Utils.getAddrType(ix));
    }
    readConf.set(INDEX_KEY_TYPE, Utils.getType("int"));
    readConf.set(INDEX_VALUE_TYPES, "T" + Utils.getType("bigint") + Utils.getType("int"));
    int hits = 0;
    for (final String shard : shards) {
      final IndexReader reader = IndexReaderFactory.getIndexReader(ix.getIndexType(), readConf, shard);
      try {
        if (reader.seek(new IntWritable(identity)) != null) {
          hits++;
        }
      } finally {
        if (reader instanceof Closeable) {
          ((Closeable) reader).close();
        }
      }
    }
    return hits;
  }

  private long count(final String sql) throws CommandProcessorException {
    return Long.parseLong(String.valueOf(execute(sql).get(0)).trim());
  }

  private static MapWritable result(final String fileA, final long locA, final String fileB, final long locB) {
    final MapWritable r = new MapWritable();
    final MapWritable a = new MapWritable();
    a.put(new LongWritable(locA), new IntWritable(3));
    final MapWritable b = new MapWritable();
    b.put(new LongWritable(locB), new IntWritable(3));
    r.put(new Text(fileA), a);
    r.put(new Text(fileB), b);
    return r;
  }
}
