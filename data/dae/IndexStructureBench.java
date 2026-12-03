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

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.ql.anon.btree.LocatorSchemaItem;
import org.apache.hadoop.hive.ql.anon.btree.StructValueList;
import org.apache.hadoop.hive.ql.anon.btree.ValueItem;
import org.apache.hadoop.hive.ql.anon.index.BtreeIndexReader;
import org.apache.hadoop.hive.ql.anon.index.PageManager;
import org.apache.hadoop.hive.ql.anon.index.RawDataEntry;
import org.apache.hadoop.hive.ql.anon.index.dir.DirectoryIndex;
import org.apache.hadoop.hive.ql.anon.index.dir.DirectoryIndexReader;
import org.apache.hadoop.hive.ql.anon.index.impl.BtreeDataEntryImpl;
import org.apache.hadoop.hive.ql.anon.index.tab.TabularEntry;
import org.apache.hadoop.hive.ql.anon.index.tab.TabularIndex;
import org.apache.hadoop.hive.ql.anon.index.tab.TabularIndexReader;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;

import java.io.Closeable;

import static org.apache.hadoop.hive.ql.anon.index.Converters.convert;
import static org.apache.hadoop.hive.ql.anon.index.Converters.convertWritableToBytes;

/**
 * Where the choice of index structure matters: bytes moved, lookup latency and the heap a
 * lookup needs, per structure (b-tree at several page sizes, directory, tabular) and read
 * mode (eager whole-file load, on-demand positioned reads), over the batch size.
 *
 * <pre>
 *   build  N base                       write all index files under base (needs a large heap)
 *   lookup structure pageKb mode K reps base N
 *          structure = btree | directory | tabular,  mode = eager | ondemand
 * </pre>
 * A lookup run opens a fresh reader per repetition, seeks K keys spread over the key space
 * in a non-sorted order, and closes it. It prints one line per repetition:
 * {@code CSV,structure,page_kb,mode,K,rep,file_bytes,hdfs_bytes,latency_ms,hits}. An
 * {@link OutOfMemoryError} ends the run with exit status 3, which the driver uses to find
 * the smallest heap in which a configuration completes.
 */
public final class IndexStructureBench {

  static final int[] BTREE_PAGE_KB = {8, 128, 1024};
  static final String PAD = "x".repeat(150);

  public static void main(final String[] args) throws Exception {
    try {
      if ("build".equals(args[0])) {
        build(Integer.parseInt(args[1]), args[2]);
      } else if ("lookup".equals(args[0])) {
        lookup(args[1], Integer.parseInt(args[2]), args[3], Integer.parseInt(args[4]),
            Integer.parseInt(args[5]), args[6], Integer.parseInt(args[7]));
      } else {
        throw new IllegalArgumentException("unknown mode " + args[0]);
      }
    } catch (OutOfMemoryError oom) {
      System.out.println("OOM");
      System.exit(3);
    }
  }

  static String file(final String base, final String structure, final int pageKb) {
    return base + "/" + ("btree".equals(structure) ? "idx.bt." + pageKb + "k" : "idx." + structure);
  }

  static Configuration conf(final int pageKb) {
    final Configuration c = new Configuration();
    final int page = pageKb * 1024;
    c.setInt("btree.page.size", page);
    c.setInt("btree.buffer.size", Math.max(32 * 8192, 4 * page));
    c.setInt("btree.page.header.size", 64);
    c.set("index.key.type", "I");
    c.set("index.addr.type", "I");
    c.set("index.value.types", "TLI");
    return c;
  }

  static StructValueList value(final int i) {
    final StructValueList vl = new StructValueList("TLI");
    final ValueItem item = new ValueItem("TLI");
    item.filePath = new Text(PAD);
    final LocatorSchemaItem si = new LocatorSchemaItem();
    si.rowLocator = new LongWritable(i);
    si.schemaId = new IntWritable(i);
    item.add(si);
    vl.add(item);
    return vl;
  }

  // ------------------------------------------------------------------ build
  static void build(final int n, final String base) throws Exception {
    final FileSystem fs = FileSystem.get(new Configuration());
    fs.mkdirs(new Path(base));
    for (final int pageKb : BTREE_PAGE_KB) {
      final String f = file(base, "btree", pageKb);
      final PageManager pm = new PageManager(conf(pageKb));
      for (int i = 1; i < n; i++) {
        pm.addDataEntry(new BtreeDataEntryImpl(new IntWritable(i), value(i)));
      }
      try (FSDataOutputStream os = fs.create(new Path(f), true)) {
        pm.save(os);
      }
      System.out.println("BUILT,btree," + pageKb + "," + fs.getFileStatus(new Path(f)).getLen());
    }
    {
      final String f = file(base, "directory", 0);
      final DirectoryIndex idx = new DirectoryIndex(conf(8));
      for (int i = 1; i < n; i++) {
        idx.addEntry(new RawDataEntry(convertWritableToBytes(new IntWritable(i)), convert(value(i))));
      }
      try (FSDataOutputStream os = fs.create(new Path(f), true)) {
        idx.save(os);
      }
      System.out.println("BUILT,directory,0," + fs.getFileStatus(new Path(f)).getLen());
    }
    {
      final String f = file(base, "tabular", 0);
      final TabularIndex idx = new TabularIndex(conf(8));
      for (int i = 1; i < n; i++) {
        idx.addEntry(new TabularEntry(new IntWritable(i), value(i)));
      }
      try (FSDataOutputStream os = fs.create(new Path(f), true)) {
        idx.save(os);
      }
      System.out.println("BUILT,tabular,0," + fs.getFileStatus(new Path(f)).getLen());
    }
  }

  // ------------------------------------------------------------------ lookup
  static void lookup(final String structure, final int pageKb, final String mode, final int k,
      final int reps, final String base, final int n) throws Exception {
    final boolean onDemand = "ondemand".equals(mode);
    final Configuration c = conf("btree".equals(structure) ? pageKb : 8);
    if (onDemand) {
      if ("btree".equals(structure)) {
        c.setBoolean("btree.paged.read", true);
        // hot upper pages stay cached across the batch; bounded at about 16 MB of pages
        c.setInt("btree.page.cache.pages", Math.max(4, (16 * 1024) / pageKb));
      } else if ("directory".equals(structure)) {
        c.setBoolean("directory.paged.read", true);
      } else {
        throw new IllegalArgumentException("tabular has no on-demand mode");
      }
    }
    final FileSystem fs = FileSystem.get(new Configuration());
    final String f = file(base, structure, pageKb);
    final long size = fs.getFileStatus(new Path(f)).getLen();
    FileSystem.Statistics stats = null;
    for (final FileSystem.Statistics s : FileSystem.getAllStatistics()) {
      if (fs.getScheme().equals(s.getScheme())) {
        stats = s;
      }
    }
    for (int rep = 0; rep < reps; rep++) {
      final long b0 = stats.getBytesRead();
      final long t0 = System.nanoTime();
      int hits = 0;
      final Object reader;
      if ("btree".equals(structure)) {
        final BtreeIndexReader r = new BtreeIndexReader(c, f);
        for (int j = 0; j < k; j++) {
          if (r.seek(new IntWritable(key(j, n))) != null) {
            hits++;
          }
        }
        reader = r;
      } else if ("directory".equals(structure)) {
        final DirectoryIndexReader r = new DirectoryIndexReader(c, f);
        for (int j = 0; j < k; j++) {
          if (r.seek(new IntWritable(key(j, n))) != null) {
            hits++;
          }
        }
        reader = r;
      } else {
        final TabularIndexReader r = new TabularIndexReader(c, f);
        for (int j = 0; j < k; j++) {
          if (r.seek(new IntWritable(key(j, n))) != null) {
            hits++;
          }
        }
        reader = r;
      }
      if (reader instanceof Closeable) {
        ((Closeable) reader).close();
      }
      final long ms = (System.nanoTime() - t0) / 1_000_000L;
      final long bytes = stats.getBytesRead() - b0;
      System.out.println("CSV," + structure + "," + ("btree".equals(structure) ? pageKb : 0) + "," + mode
          + "," + k + "," + rep + "," + size + "," + bytes + "," + ms + "," + hits);
    }
  }

  /** Distinct keys spread over [1, n) and visited in a non-sorted order. */
  static int key(final int j, final int n) {
    return 1 + (int) (((long) j * 7919L) % (n - 1));
  }
}
