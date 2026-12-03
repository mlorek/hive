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

package org.apache.hadoop.hive.ql.anon.cmd;

import java.io.IOException;
import java.nio.file.Files;
import java.util.List;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.api.ColumnInternalFormat;
import org.apache.hadoop.hive.ql.Driver;
import org.apache.hadoop.hive.ql.anon.FileType;
import org.apache.hadoop.hive.ql.anon.TestUtils;
import org.apache.hadoop.hive.ql.anon.e2e.BaseEndToEndTest;
import org.apache.hadoop.hive.ql.anon.hooks.ErasureRunCompletionHook;
import org.apache.hadoop.hive.ql.processors.CommandProcessorException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/**
 * What an ERASE and a DETACH act on: the table a qualified name refers to, the subject a
 * string identity names, the policies a DETACH names, and the permission of a rewritten file.
 */
public class TestEraseCommandTargets extends BaseEndToEndTest {

  private static final String RULES_TELEPHONE =
      """
      VERSION v1
      IDENTITY userId TYPE INT
      SCHEMA   TYPE INT
      FOR SCHEMA 3
          ERASE telephone
      """;

  private static final String RULES_CITY =
      """
      VERSION v1
      IDENTITY userId TYPE INT
      SCHEMA   TYPE INT
      FOR SCHEMA 3
          ERASE city
      """;

  private static final String RULES_STRING_IDENTITY =
      """
      VERSION v1
      IDENTITY country TYPE STRING
      SCHEMA   TYPE INT
      FOR SCHEMA 3
          ERASE telephone
      """;

  // One instance serves every test of the class, so each test takes its own policy names.
  private final java.util.List<String> created = new java.util.ArrayList<>();
  private String telPolicy;
  private String cityPolicy;
  private String strPolicy;

  @Override
  protected String[] managedErasurePolicies() {
    return created.toArray(new String[0]);
  }

  @Test
  public void eraseAcceptsATableNameQualifiedByItsDatabase() throws Exception {
    createArchive();
    loadAndActivate(telPolicy, RULES_TELEPHONE);
    execute(attachStatement(telPolicy));
    Assertions.assertTrue(rowsWith("telephone") > 0);

    run("ERASE FROM TABLE default." + tblName + " FOR IDENTITY VALUES (" + userId + ")");

    Assertions.assertEquals(0L, rowsWith("telephone"), "the qualified name must reach the same table");
  }

  @Test
  public void eraseMatchesAStringIdentityGivenAsAQuotedLiteral() throws Exception {
    createArchive();
    loadAndActivate(strPolicy, RULES_STRING_IDENTITY);
    execute(attachStatement(strPolicy));
    final String country = String.valueOf(execute("SELECT get_json_object(" + bColName + ", '$.country') FROM "
        + tblName + " WHERE " + bColName + " LIKE '%\"userId\":" + userId + ",%' LIMIT 1").get(0)).trim();
    Assertions.assertFalse(country.isEmpty() || country.contains("'"), "unusable sample value: " + country);
    final long before = count("SELECT count(*) FROM " + tblName + " WHERE get_json_object(" + bColName
        + ", '$.country') = '" + country + "' AND get_json_object(" + bColName + ", '$.telephone') <> ''");
    Assertions.assertTrue(before > 0);

    run("ERASE FROM TABLE " + tblName + " FOR IDENTITY VALUES ('" + country + "')");

    Assertions.assertEquals(0L, count("SELECT count(*) FROM " + tblName + " WHERE get_json_object(" + bColName
        + ", '$.country') = '" + country + "' AND get_json_object(" + bColName + ", '$.telephone') <> ''"),
        "a quoted identity must match the stored value, not the literal with its quotes");
  }

  @Test
  public void detachOfANamedPolicyLeavesTheOthersBound() throws Exception {
    createArchive();
    loadAndActivate(telPolicy, RULES_TELEPHONE);
    loadAndActivate(cityPolicy, RULES_CITY);
    execute(attachStatement(telPolicy + ", " + cityPolicy));

    final CommandProcessorException notMember = Assertions.assertThrows(CommandProcessorException.class,
        () -> execute("DETACH DATA ERASURE POLICY " + strPolicy + " ON TABLE " + tblName + " COLUMN " + bColName));
    Assertions.assertTrue(String.valueOf(notMember.getMessage()).contains("is not attached"),
        notMember.getMessage());

    execute("DETACH DATA ERASURE POLICY " + cityPolicy + " ON TABLE " + tblName + " COLUMN " + bColName);
    run("ERASE FROM TABLE " + tblName + " FOR IDENTITY VALUES (" + userId + ")");

    Assertions.assertEquals(0L, rowsWith("telephone"), "the policy left in the binding still applies");
    Assertions.assertTrue(rowsWith("city") > 0, "the detached policy's rule no longer applies");

    execute("DETACH DATA ERASURE POLICY " + telPolicy + " ON TABLE " + tblName + " COLUMN " + bColName);
    final CommandProcessorException noBinding = Assertions.assertThrows(CommandProcessorException.class,
        () -> run("ERASE FROM TABLE " + tblName + " FOR IDENTITY VALUES (" + userId + ")"));
    Assertions.assertTrue(String.valueOf(noBinding.getMessage()).contains("no erasure-policy binding"),
        "detaching the last policy drops the binding: " + noBinding.getMessage());
  }

  @Test
  public void aRewrittenFileKeepsThePermissionOfTheOriginal() throws Exception {
    createArchive();
    loadAndActivate(telPolicy, RULES_TELEPHONE);
    execute(attachStatement(telPolicy));
    final Path dir = new Path(TestUtils.WH_DIR, tblName.toLowerCase());
    final FileSystem fs = dir.getFileSystem(conf);
    final FsPermission restricted = new FsPermission((short) 0640);
    int files = 0;
    for (final FileStatus f : fs.listStatus(dir)) {
      if (f.isFile() && !f.getPath().getName().startsWith(".")) {
        fs.setPermission(f.getPath(), restricted);
        files++;
      }
    }
    Assertions.assertTrue(files > 0);

    run("ERASE FROM TABLE " + tblName + " FOR IDENTITY VALUES (" + userId + ")");

    Assertions.assertEquals(0L, rowsWith("telephone"));
    for (final FileStatus f : fs.listStatus(dir)) {
      if (f.isFile() && !f.getPath().getName().startsWith(".")) {
        Assertions.assertEquals(restricted, f.getPermission(), "permission of " + f.getPath().getName());
      }
    }
  }

  @Test
  public void explainOfAnErasureCommandIsRefusedAndChangesNothing() throws Exception {
    createArchive();
    loadAndActivate(telPolicy, RULES_TELEPHONE);
    execute(attachStatement(telPolicy));

    final CommandProcessorException erase = Assertions.assertThrows(CommandProcessorException.class,
        () -> execute("EXPLAIN ERASE FROM TABLE " + tblName + " FOR IDENTITY VALUES (" + userId + ")"));
    Assertions.assertTrue(String.valueOf(erase.getMessage()).contains("EXPLAIN is not supported"),
        erase.getMessage());
    Assertions.assertThrows(CommandProcessorException.class,
        () -> execute("EXPLAIN DETACH DATA ERASURE POLICY ON TABLE " + tblName + " COLUMN " + bColName));

    Assertions.assertTrue(rowsWith("telephone") > 0, "nothing was erased");
    run("ERASE FROM TABLE " + tblName + " FOR IDENTITY VALUES (" + userId + ")");
    Assertions.assertEquals(0L, rowsWith("telephone"),
        "the EXPLAIN left the binding in place and took no run-lock, so the ERASE runs");
  }

  @Test
  public void explainAttachMakesNoBinding() throws Exception {
    createArchive();
    loadAndActivate(telPolicy, RULES_TELEPHONE);

    execute("EXPLAIN " + attachStatement(telPolicy));

    final CommandProcessorException noBinding = Assertions.assertThrows(CommandProcessorException.class,
        () -> run("ERASE FROM TABLE " + tblName + " FOR IDENTITY VALUES (" + userId + ")"));
    Assertions.assertTrue(String.valueOf(noBinding.getMessage()).contains("no erasure-policy binding"),
        "EXPLAIN ATTACH is a dry run: " + noBinding.getMessage());
  }

  @Test
  public void eraseRefusesAPartitionedTableBeforeTakingTheLock() throws Exception {
    final String part = "t_tectp_" + Long.toString(System.nanoTime(), 36);
    execute("CREATE TABLE " + part + " (m int, o bigint, b string) PARTITIONED BY (d string) STORED AS ORC");
    try {
      final CommandProcessorException e = Assertions.assertThrows(CommandProcessorException.class,
          () -> run("ERASE FROM TABLE " + part + " FOR IDENTITY VALUES (1)"));
      Assertions.assertTrue(String.valueOf(e.getMessage()).contains("is partitioned"), e.getMessage());
      final CommandProcessorException release = Assertions.assertThrows(CommandProcessorException.class,
          () -> execute("RELEASE ERASURE LOCK ON TABLE " + part + " WITH REASON 'test'"));
      Assertions.assertTrue(String.valueOf(release.getMessage()).contains("no RUNNING erasure run lock"),
          release.getMessage());
    } finally {
      execute("DROP TABLE IF EXISTS " + part);
    }
  }

  @Test
  public void extractWithoutAnIndexFindsTheSubjectInProtobufMessages() throws Exception {
    createArchive(ColumnInternalFormat.PROTOBUF);
    loadAndActivate(telPolicy, RULES_TELEPHONE);
    execute(attachStatement(telPolicy).replace("COLUMN FORMAT (JSON)", "COLUMN FORMAT (PROTOBUF)"));
    final java.nio.file.Path out = java.nio.file.Paths.get("target", "tect-extract-" + tblName + ".json")
        .toAbsolutePath();

    // The completion hook writes the output file, so the statement runs with the hook.
    run("EXTRACT FROM TABLE " + tblName + " COLUMN " + bColName + " FOR IDENTITY VALUES (" + userId
        + ") TO '" + out + "'");

    final String json = new String(Files.readAllBytes(out)).trim();
    Assertions.assertTrue(json.length() > 2 && json.contains("telephone"),
        "the subject's messages must be returned, got: " + json);
  }

  @Test
  public void auditExecutionsRefusesATimeBoundItCannotRead() throws Exception {
    createArchive();
    execute("AUDIT ERASURE EXECUTIONS ON TABLE " + tblName + " FROM '2020-01-01' UNTIL '2099-12-31 23:59:59'"
        + " BY USER someone");
    final CommandProcessorException e = Assertions.assertThrows(CommandProcessorException.class,
        () -> execute("AUDIT ERASURE EXECUTIONS ON TABLE " + tblName + " FROM 'last tuesday'"));
    Assertions.assertTrue(String.valueOf(e.getMessage()).contains("Cannot read the time bound"), e.getMessage());
  }

  private void createArchive() throws CommandProcessorException {
    createArchive(ColumnInternalFormat.JSON);
  }

  private void createArchive(final ColumnInternalFormat format) throws CommandProcessorException {
    this.internalFormat = format;
    this.fileType = FileType.ORC;
    final String suffix = Long.toString(System.nanoTime() % 100_000_000_000L, 36);
    this.tblName = "t_tect_" + suffix;
    this.telPolicy = "tect_tel_" + suffix;
    this.cityPolicy = "tect_cty_" + suffix;
    this.strPolicy = "tect_str_" + suffix;
    created.add(telPolicy);
    created.add(cityPolicy);
    created.add(strPolicy);
    create();
    truncate();
    insert();
  }

  private void loadAndActivate(final String policy, final String rules)
      throws CommandProcessorException, IOException {
    final java.nio.file.Path policyFile = Files.createTempFile(policy + "_", ".erp");
    Files.write(policyFile, rules.getBytes());
    execute("LOAD ERASURE POLICY " + policy + " FROM '" + policyFile + "'");
    execute("VALIDATE ERASURE POLICY " + policy);
    execute("ACTIVATE ERASURE POLICY " + policy);
  }

  private String attachStatement(final String policies) {
    return ("ATTACH DATA ERASURE POLICY %s ON TABLE %s COLUMN %s"
        + " WITH ( SCHEMA FIELD (%s), ROW LOCATOR (%s), COLUMN FORMAT (JSON) )"
        + " RESOLUTION ( EXPLICIT )").formatted(policies, tblName, bColName, mColName, oColName);
  }

  /** Runs a statement with the completion hook on both outcomes, as HiveServer2 is configured. */
  private void run(final String statement) throws CommandProcessorException {
    final HiveConf hookConf = new HiveConf(conf);
    hookConf.setVar(HiveConf.ConfVars.POST_EXEC_HOOKS, ErasureRunCompletionHook.class.getName());
    hookConf.setVar(HiveConf.ConfVars.ON_FAILURE_HOOKS, ErasureRunCompletionHook.class.getName());
    final Driver hookDriver = new Driver(hookConf);
    try {
      hookDriver.run(statement);
    } finally {
      hookDriver.close();
    }
  }

  /** Messages of the subject in which the named field still holds a value. */
  private long rowsWith(final String field) throws CommandProcessorException {
    return count("SELECT count(*) FROM " + tblName + " WHERE " + bColName + " LIKE '%\"userId\":" + userId
        + ",%' AND " + bColName + " NOT LIKE '%\"" + field + "\":\"\"%'");
  }

  private long count(final String sql) throws CommandProcessorException {
    final List<Object> rows = execute(sql);
    return Long.parseLong(String.valueOf(rows.get(0)).trim());
  }
}
