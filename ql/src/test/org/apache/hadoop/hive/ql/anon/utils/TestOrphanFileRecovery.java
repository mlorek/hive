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

package org.apache.hadoop.hive.ql.anon.utils;

import java.nio.file.Files;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/** Recovery of the files a swap leaves behind when it stops part way. */
public class TestOrphanFileRecovery {

  @Test
  public void aDataFileLeftOnlyAsItsBackupIsRestored() throws Exception {
    final java.nio.file.Path dir = Files.createTempDirectory("orphan-restore");
    Files.write(dir.resolve(".000000_0.anon.bak"), "original".getBytes());
    Files.write(dir.resolve("000000_0.anon.tmp"), "rewritten".getBytes());

    final OrphanFileRecovery.Report r = OrphanFileRecovery.scan(new Configuration(), new Path(dir.toUri()), -1000L);

    Assertions.assertEquals(1, r.originalsRestored, r.toString());
    Assertions.assertEquals("original", new String(Files.readAllBytes(dir.resolve("000000_0"))));
    Assertions.assertFalse(Files.exists(dir.resolve(".000000_0.anon.bak")));
    Assertions.assertFalse(Files.exists(dir.resolve("000000_0.anon.tmp")), "the unfinished rewrite is removed");
  }

  @Test
  public void aBackupBesideItsDataFileIsRemoved() throws Exception {
    final java.nio.file.Path dir = Files.createTempDirectory("orphan-leftover");
    Files.write(dir.resolve(".000000_0.anon.bak"), "original".getBytes());
    Files.write(dir.resolve("000000_0"), "rewritten".getBytes());

    final OrphanFileRecovery.Report r = OrphanFileRecovery.scan(new Configuration(), new Path(dir.toUri()), -1000L);

    Assertions.assertEquals(1, r.baksDeleted, r.toString());
    Assertions.assertEquals(0, r.originalsRestored);
    Assertions.assertEquals("rewritten", new String(Files.readAllBytes(dir.resolve("000000_0"))));
    Assertions.assertFalse(Files.exists(dir.resolve(".000000_0.anon.bak")));
  }

  @Test
  public void aRecentBackupIsLeftForTheSwapThatMayStillBeRunning() throws Exception {
    final java.nio.file.Path dir = Files.createTempDirectory("orphan-recent");
    Files.write(dir.resolve(".000000_0.anon.bak"), "original".getBytes());

    final OrphanFileRecovery.Report r = OrphanFileRecovery.scan(new Configuration(), new Path(dir.toUri()));

    Assertions.assertEquals(0, r.originalsRestored);
    Assertions.assertEquals(1, r.skipped);
    Assertions.assertTrue(Files.exists(dir.resolve(".000000_0.anon.bak")));
  }
}
