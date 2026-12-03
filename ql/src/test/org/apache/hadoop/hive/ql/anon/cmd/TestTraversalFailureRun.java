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
import java.util.Map;
import java.util.TreeMap;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.api.ColumnInternalFormat;
import org.apache.hadoop.hive.metastore.api.ErasureRunAudit;
import org.apache.hadoop.hive.metastore.api.ErasureRunStatus;
import org.apache.hadoop.hive.ql.Driver;
import org.apache.hadoop.hive.ql.anon.FileType;
import org.apache.hadoop.hive.ql.anon.TestUtils;
import org.apache.hadoop.hive.ql.anon.builders.EraseStatementBuilder;
import org.apache.hadoop.hive.ql.anon.builders.InsertStatementBuilder;
import org.apache.hadoop.hive.ql.anon.e2e.BaseEndToEndTest;
import org.apache.hadoop.hive.ql.anon.hooks.ErasureRunCompletionHook;
import org.apache.hadoop.hive.ql.processors.CommandProcessorException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/**
 * What a whole ERASE run does when the traversal meets a rule path the schema lacks, a
 * stored message it cannot decode, or a message of a schema the policy does not name.
 *
 * <p>The archive holds one file per insert: three files with the subject's six messages, one
 * with another subject's, and in two scenarios a fifth file with the odd message. ERASE
 * runs without an index, so every message of a governed schema is decoded.
 */
public class TestTraversalFailureRun extends BaseEndToEndTest {

  private static final String RULES_OK =
      """
      VERSION v1
      IDENTITY userId TYPE INT
      SCHEMA   TYPE INT
      FOR SCHEMA 3
          ERASE country, city, telephone
      """;

  private static final String RULES_UNKNOWN_FIELD =
      """
      VERSION v1
      IDENTITY userId TYPE INT
      SCHEMA   TYPE INT
      FOR SCHEMA 3
          ERASE country, noSuchField, telephone
      """;

  private final String suffix = Long.toString(System.nanoTime() % 100_000_000L, 36);
  private final String badPolicy = "ttfr_bad_" + suffix;
  private final String laterPolicy = "ttfr_lat_" + suffix;
  private final String uncheckedPolicy = "ttfr_unc_" + suffix;
  private final String malformedPolicy = "ttfr_mal_" + suffix;
  private final String ungovernedPolicy = "ttfr_ung_" + suffix;

  @Override
  protected String[] managedErasurePolicies() {
    return new String[] {badPolicy, laterPolicy, uncheckedPolicy, malformedPolicy, ungovernedPolicy};
  }

  @Test
  public void attachRefusesARulePathTheBoundTypeLacks() throws Exception {
    createArchive(null, 0);
    loadAndActivate(badPolicy, RULES_UNKNOWN_FIELD);

    final CommandProcessorException e = Assertions.assertThrows(CommandProcessorException.class,
        () -> execute(attachStatement(badPolicy)),
        "ATTACH names the column format, so the path can be checked against the bound type");
    Assertions.assertTrue(String.valueOf(e.getMessage()).contains("noSuchField"),
        "the refusal must name the field: " + e.getMessage());
    Assertions.assertTrue(String.valueOf(e.getMessage()).contains("FOR SCHEMA 3"),
        "the refusal must name the schema block: " + e.getMessage());

    final CommandProcessorException noBinding = Assertions.assertThrows(CommandProcessorException.class,
        this::eraseSubject);
    Assertions.assertTrue(String.valueOf(noBinding.getMessage()).contains("no erasure-policy binding"),
        "the refused ATTACH left no binding behind: " + noBinding.getMessage());
  }

  @Test
  public void eraseRefusesAVersionActivatedLaterWhoseRulePathDoesNotFit() throws Exception {
    createArchive(null, 0);
    loadAndActivate(laterPolicy, RULES_OK);
    execute(attachStatement(laterPolicy));
    loadAndActivate(laterPolicy, RULES_UNKNOWN_FIELD.replace("VERSION v1", "VERSION v2"));
    final Map<String, Long> before = fileTimes();

    final CommandProcessorException e = Assertions.assertThrows(CommandProcessorException.class, this::eraseSubject,
        "the new version supersedes without a new ATTACH, so ERASE checks the rule set before it starts");
    Assertions.assertTrue(String.valueOf(e.getMessage()).contains("noSuchField"), e.getMessage());
    Assertions.assertTrue(String.valueOf(e.getMessage()).contains("SemanticException"),
        "the refusal comes from analysis, before any task runs: " + e.getMessage());

    Assertions.assertEquals(before, fileTimes(), "no file is touched");
    Assertions.assertEquals(6L, subjectRowsWithTelephone());
    Assertions.assertThrows(CommandProcessorException.class, this::eraseSubject,
        "the refused ERASE released the run-lock, so the next one is admitted and refused the same way");
    final CommandProcessorException release = Assertions.assertThrows(CommandProcessorException.class,
        () -> execute("RELEASE ERASURE LOCK ON TABLE " + tblName + " WITH REASON 'test'"));
    Assertions.assertTrue(String.valueOf(release.getMessage()).contains("no RUNNING erasure run lock"),
        release.getMessage());
  }

  @Test
  public void withTheCheckOffARulePathTheSchemaLacksFailsTheRunAndChangesNoFile() throws Exception {
    createArchive(null, 0);
    loadAndActivate(uncheckedPolicy, RULES_UNKNOWN_FIELD);
    run(false, attachStatement(uncheckedPolicy));
    final Map<String, Long> before = fileTimes();

    final CommandProcessorException e = Assertions.assertThrows(CommandProcessorException.class,
        () -> run(false, eraseStatement()),
        "with the check disabled the path is found when the anonymiser applies the rule");
    Assertions.assertTrue(String.valueOf(e.getMessage()).contains("noSuchField"),
        "the failure must name the field: " + e.getMessage());

    Assertions.assertEquals(before, fileTimes(), "no file may be replaced by a run whose rule cannot be applied");
    Assertions.assertEquals(6L, subjectRowsWithTelephone(), "the subject's six messages are still in place");
    final ErasureRunAudit run = singleRun();
    Assertions.assertEquals(ErasureRunStatus.FAILED, run.getStatus(), "the run is recorded as FAILED");

    Assertions.assertThrows(CommandProcessorException.class, () -> run(false, eraseStatement()));
    Assertions.assertEquals(2, runs().size(),
        "the failed run released the run-lock: the next ERASE was admitted and recorded");
  }

  @Test
  public void undecodableMessageFailsTheRunAfterTheOtherFilesAreErased() throws Exception {
    provision(malformedPolicy, RULES_OK, "garbage{", 3);
    final Map<String, Long> before = fileTimes();
    Assertions.assertEquals(5, before.size());

    Assertions.assertThrows(CommandProcessorException.class, this::eraseSubject,
        "a message of a governed schema that cannot be decoded must fail the run");

    final Map<String, Long> after = fileTimes();
    int replaced = 0;
    for (final Map.Entry<String, Long> f : before.entrySet()) {
      if (!f.getValue().equals(after.get(f.getKey()))) {
        replaced++;
      }
    }
    Assertions.assertEquals(4, replaced, "every file that decodes is rewritten and swapped");
    Assertions.assertEquals(0L, subjectRowsWithTelephone(), "the subject is erased from the files that decode");
    Assertions.assertEquals(1L, count("SELECT count(*) FROM " + tblName + " WHERE " + bColName + " = 'garbage{'"),
        "the file holding the undecodable message is left as it was");
    final ErasureRunAudit run = singleRun();
    Assertions.assertEquals(ErasureRunStatus.FAILED, run.getStatus(),
        "the run is FAILED although four files were erased, so the operator sees it is incomplete");
    Assertions.assertEquals(4, run.getFilesRewritten());
  }

  @Test
  public void messageOfAnUngovernedSchemaIsCarriedThroughUntouched() throws Exception {
    provision(ungovernedPolicy, RULES_OK, "garbage{", 77);

    eraseSubject();

    Assertions.assertEquals(0L, subjectRowsWithTelephone());
    Assertions.assertEquals(1L, count("SELECT count(*) FROM " + tblName + " WHERE " + mColName + " = 77 AND "
        + bColName + " = 'garbage{'"), "a message whose schema has no FOR SCHEMA block is neither decoded nor changed");
    Assertions.assertEquals(ErasureRunStatus.SUCCEEDED, singleRun().getStatus());
  }

  private void provision(final String policy, final String rules, final String oddBody, final int oddSchema)
      throws CommandProcessorException, IOException {
    createArchive(oddBody, oddSchema);
    loadAndActivate(policy, rules);
    execute(attachStatement(policy));
  }

  private void createArchive(final String oddBody, final int oddSchema) throws CommandProcessorException {
    this.internalFormat = ColumnInternalFormat.JSON;
    this.fileType = FileType.ORC;
    this.tblName = "t_ttfr_" + Long.toString(System.nanoTime(), 36);
    create();
    truncate();
    insert();
    if (oddBody != null) {
      execute(new InsertStatementBuilder(1, tblName, oddSchema, 999, oddBody,
          TestUtils.getBodyType(internalFormat)).build());
    }
  }

  private void loadAndActivate(final String policy, final String rules)
      throws CommandProcessorException, IOException {
    final java.nio.file.Path policyFile = Files.createTempFile(policy + "_", ".erp");
    Files.write(policyFile, rules.getBytes());
    execute("LOAD ERASURE POLICY " + policy + " FROM '" + policyFile + "'");
    execute("VALIDATE ERASURE POLICY " + policy);
    execute("ACTIVATE ERASURE POLICY " + policy);
  }

  private String attachStatement(final String policy) {
    return ("ATTACH DATA ERASURE POLICY %s ON TABLE %s COLUMN %s"
        + " WITH ( SCHEMA FIELD (%s), ROW LOCATOR (%s), COLUMN FORMAT (JSON) )"
        + " RESOLUTION ( EXPLICIT )").formatted(policy, tblName, bColName, mColName, oColName);
  }

  private String eraseStatement() {
    return new EraseStatementBuilder(tblName).withIds(userId).build();
  }

  private void eraseSubject() throws CommandProcessorException {
    run(true, eraseStatement());
  }

  /**
   * Runs a statement with the completion hook on both outcomes, as HiveServer2 is
   * configured, and with the rule-path check on or off.
   */
  private void run(final boolean checkRulePaths, final String statement) throws CommandProcessorException {
    final HiveConf hookConf = new HiveConf(conf);
    hookConf.setVar(HiveConf.ConfVars.POST_EXEC_HOOKS, ErasureRunCompletionHook.class.getName());
    hookConf.setVar(HiveConf.ConfVars.ON_FAILURE_HOOKS, ErasureRunCompletionHook.class.getName());
    hookConf.setBoolean("anon.policy.check.rule.paths", checkRulePaths);
    final Driver hookDriver = new Driver(hookConf);
    try {
      hookDriver.run(statement);
    } finally {
      hookDriver.close();
    }
  }

  private Map<String, Long> fileTimes() throws IOException {
    final Path dir = new Path(TestUtils.WH_DIR, tblName.toLowerCase());
    final FileSystem fs = dir.getFileSystem(conf);
    final Map<String, Long> times = new TreeMap<>();
    for (final FileStatus f : fs.listStatus(dir)) {
      if (f.isFile() && !f.getPath().getName().startsWith(".")) {
        times.put(f.getPath().getName(), f.getModificationTime());
      }
    }
    return times;
  }

  private long subjectRowsWithTelephone() throws CommandProcessorException {
    return count("SELECT count(*) FROM " + tblName + " WHERE " + bColName + " LIKE '%\"userId\":" + userId
        + ",%' AND " + bColName + " NOT LIKE '%\"telephone\":\"\"%'");
  }

  private long count(final String sql) throws CommandProcessorException {
    final List<Object> rows = execute(sql);
    return Long.parseLong(String.valueOf(rows.get(0)).trim());
  }

  private List<ErasureRunAudit> runs() throws Exception {
    final long tblId = hive.getTable(tblName).getTTable().getId();
    return hive.getErasureRunsForTable(tblId, Long.MIN_VALUE, Long.MAX_VALUE, null, null);
  }

  private ErasureRunAudit singleRun() throws Exception {
    final List<ErasureRunAudit> all = runs();
    Assertions.assertEquals(1, all.size(), "exactly one run is recorded for the table");
    return all.get(0);
  }
}
