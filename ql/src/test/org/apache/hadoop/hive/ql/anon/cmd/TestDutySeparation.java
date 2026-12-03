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
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.ql.anon.BaseTest;
import org.apache.hadoop.hive.ql.anon.consts.AnonConst;
import org.apache.hadoop.hive.ql.anon.utils.PolicyPrivilegeUtils;
import org.apache.hadoop.hive.ql.metadata.HiveException;
import org.apache.hadoop.hive.ql.processors.CommandProcessorException;
import org.apache.hadoop.hive.ql.security.HiveAuthenticationProvider;
import org.apache.hadoop.hive.ql.session.ISessionAuthState;
import org.apache.hadoop.hive.ql.session.SessionState;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;

/**
 * History-based separation of duties: the principal that validated a policy version may not
 * activate it, and neither the validator nor the activator may run ERASE under it, whatever
 * privileges an administrator has granted.
 *
 * <p>The session principal is switched through a stand-in authenticator. Only compile-time
 * commands run under the stand-in names; the one ERASE that executes runs as the session's
 * own user, so the Tez run is the ordinary one.
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
public class TestDutySeparation extends BaseTest {

  private static final String ADMIN = "tds_admin";
  private static final String DPO = "tds_dpo";
  private static final String ENG = "tds_eng";
  private static final String SOLO = "tds_solo";

  private static final String POLICY = "tds_pii";
  private static final String POLICY_SOLO = "tds_pii_solo";

  private static final String POLICY_DSL =
      """
      VERSION v1
      IDENTITY userId TYPE INT
      SCHEMA   TYPE INT
      FOR SCHEMA 4
          ERASE telephone, country
      """;

  private final String table = "tds_" + Long.toString(System.nanoTime(), 36);
  private static String me;
  private static Path policyFile;
  private static HiveAuthenticationProvider originalAuthenticator;
  private static final SwitchableAuthenticator AUTH = new SwitchableAuthenticator();

  /** Reports whatever user the test sets, so one session can act as several principals. */
  private static final class SwitchableAuthenticator implements HiveAuthenticationProvider {
    private volatile String user;
    private Configuration conf;

    @Override
    public String getUserName() {
      return user;
    }

    @Override
    public List<String> getGroupNames() {
      return Collections.emptyList();
    }

    @Override
    public void destroy() throws HiveException {
    }

    @Override
    public void setSessionState(final ISessionAuthState ss) {
    }

    @Override
    public void setConf(final Configuration conf) {
      this.conf = conf;
    }

    @Override
    public Configuration getConf() {
      return conf;
    }
  }

  @Override
  protected String[] managedErasurePolicies() {
    return new String[] { POLICY, POLICY_SOLO };
  }

  private static void as(final String principal) {
    AUTH.user = principal;
  }

  private void set(final String key, final String value) {
    conf.set(key, value);
    if (driver != null) {
      driver.getConf().set(key, value);
    }
  }

  private String[][] grants() {
    return new String[][] {
        { AnonConst.PRIV_POLICY_VALIDATE, DPO }, { AnonConst.PRIV_ERASE, DPO },
        { AnonConst.PRIV_POLICY_ACTIVATE, ENG }, { AnonConst.PRIV_POLICY_MANAGE, ENG },
        { AnonConst.PRIV_ERASE, ENG },
        { AnonConst.PRIV_POLICY_VALIDATE, SOLO }, { AnonConst.PRIV_POLICY_ACTIVATE, SOLO },
        { AnonConst.PRIV_POLICY_MANAGE, SOLO }, { AnonConst.PRIV_ERASE, SOLO },
        { AnonConst.PRIV_ERASE, me },
    };
  }

  private void revokeAll() {
    as(ADMIN);
    for (final String[] g : grants()) {
      try {
        execute("REVOKE " + g[0] + " ON ALL ERASURE POLICIES FROM USER " + g[1]);
      } catch (Exception ignored) {
        // not granted (first run) or already revoked
      }
    }
  }

  @BeforeAll
  public void provision() throws IOException, CommandProcessorException {
    me = SessionState.get().getAuthenticator().getUserName();
    Assertions.assertNotNull(me, "the test session must carry a principal");
    originalAuthenticator = SessionState.get().getAuthenticator();
    as(me);
    SessionState.get().setAuthenticator(AUTH);

    policyFile = Files.createTempFile("tds_", ".erp");
    Files.write(policyFile, POLICY_DSL.getBytes());

    set(AnonConst.ANON_POLICY_ENFORCE_PRIVILEGES, "false");
    execute("CREATE TABLE " + table + " (m INT, o BIGINT, b STRING) STORED AS ORC");
    execute("INSERT INTO " + table + " VALUES "
        + "(4, 100, '{\"userId\":42,\"telephone\":\"+44-555-0042\",\"country\":\"GB\"}'), "
        + "(4, 101, '{\"userId\":99,\"telephone\":\"+44-555-0099\",\"country\":\"DE\"}')");

    set(AnonConst.ANON_POLICY_GRANT_ADMIN_USERS, ADMIN);
    set(AnonConst.ANON_POLICY_ENFORCE_PRIVILEGES, "true");
    set(AnonConst.ANON_POLICY_ENFORCE_DUTY_SEPARATION, "true");
    revokeAll();                       // leftovers of an interrupted earlier run
    as(ADMIN);
    for (final String[] g : grants()) {
      execute("GRANT " + g[0] + " ON ALL ERASURE POLICIES TO USER " + g[1]);
    }
  }

  @AfterAll
  public void restore() {
    try {
      set(AnonConst.ANON_POLICY_ENFORCE_PRIVILEGES, "true");
      revokeAll();
    } finally {
      set(AnonConst.ANON_POLICY_ENFORCE_PRIVILEGES, "false");
      set(AnonConst.ANON_POLICY_GRANT_ADMIN_USERS, "");
      conf.unset(AnonConst.ANON_POLICY_ENFORCE_DUTY_SEPARATION);
      driver.getConf().unset(AnonConst.ANON_POLICY_ENFORCE_DUTY_SEPARATION);
      as(me);
      SessionState.get().setAuthenticator(originalAuthenticator);
      try {
        execute("DROP TABLE IF EXISTS " + table);
      } catch (Exception ignored) {
        // an audited table is pinned by its audit rows; leaving it is harmless
      }
    }
  }

  private void assertRefused(final String sql, final String expected) {
    final CommandProcessorException ex = Assertions.assertThrows(
        CommandProcessorException.class, () -> execute(sql), "must be refused: " + sql);
    final StringBuilder chain = new StringBuilder();
    for (Throwable t = ex; t != null; t = t.getCause()) {
      chain.append(t.getMessage()).append(" | ");
    }
    Assertions.assertTrue(chain.toString().contains(expected),
        "refusal must say '" + expected + "'; got: " + chain);
  }

  @Test
  @Order(1)
  public void holderOfEveryPrivilegeCannotActivateItsOwnValidation() throws CommandProcessorException {
    as(SOLO);
    execute("LOAD ERASURE POLICY " + POLICY_SOLO + " FROM '" + policyFile + "'");
    execute("VALIDATE ERASURE POLICY " + POLICY_SOLO);
    assertRefused("ACTIVATE ERASURE POLICY " + POLICY_SOLO,
        "the principal that validated a version may not activate it");
  }

  @Test
  @Order(2)
  public void ruleCanBeSwitchedOffByConfiguration() throws CommandProcessorException {
    as(SOLO);
    set(AnonConst.ANON_POLICY_ENFORCE_DUTY_SEPARATION, "false");
    try {
      execute("ACTIVATE ERASURE POLICY " + POLICY_SOLO);
    } finally {
      set(AnonConst.ANON_POLICY_ENFORCE_DUTY_SEPARATION, "true");
    }
  }

  @Test
  @Order(3)
  public void threeDistinctPrincipalsCompleteTheChain() throws CommandProcessorException {
    as(DPO);
    execute("LOAD ERASURE POLICY " + POLICY + " FROM '" + policyFile + "'");
    execute("VALIDATE ERASURE POLICY " + POLICY);

    as(ENG);
    execute("ACTIVATE ERASURE POLICY " + POLICY);
    execute("ATTACH DATA ERASURE POLICY " + POLICY + " ON TABLE " + table + " COLUMN b "
        + "WITH ( SCHEMA FIELD (m), ROW LOCATOR (o), COLUMN FORMAT (JSON) ) RESOLUTION ( EXPLICIT )");

    as(DPO);
    assertRefused("ERASE FROM TABLE " + table + " FOR IDENTITY VALUES (42)",
        "the principal that validated a version may not execute it");

    as(ENG);
    assertRefused("ERASE FROM TABLE " + table + " FOR IDENTITY VALUES (42)",
        "the principal that activated a version may not execute it");

    as(me);
    execute("ERASE FROM TABLE " + table + " FOR IDENTITY VALUES (42)");

    set(AnonConst.ANON_POLICY_ENFORCE_PRIVILEGES, "false");
    try {
      final List<Object> rows = execute("SELECT o, b FROM " + table + " ORDER BY o");
      final String all = rows.toString();
      Assertions.assertFalse(all.contains("+44-555-0042"),
          "the third principal's ERASE must blank the erased identity's telephone; got: " + all);
      Assertions.assertTrue(all.contains("+44-555-0099"),
          "the other identity must be left untouched; got: " + all);
    } finally {
      set(AnonConst.ANON_POLICY_ENFORCE_PRIVILEGES, "true");
    }
  }

  @Test
  @Order(4)
  public void conflictRule() {
    Assertions.assertNull(PolicyPrivilegeUtils.dutyConflict("eng", false, "dpo", null),
        "another principal may activate what the validator validated");
    Assertions.assertNotNull(PolicyPrivilegeUtils.dutyConflict("dpo", false, "dpo", null),
        "the validator may not activate");
    Assertions.assertNull(PolicyPrivilegeUtils.dutyConflict("op", true, "dpo", "eng"),
        "a third principal may execute");
    Assertions.assertNotNull(PolicyPrivilegeUtils.dutyConflict("dpo", true, "dpo", "eng"),
        "the validator may not execute");
    Assertions.assertNotNull(PolicyPrivilegeUtils.dutyConflict("eng", true, "dpo", "eng"),
        "the activator may not execute");
    Assertions.assertNotNull(PolicyPrivilegeUtils.dutyConflict("eng", false, null, null),
        "a version without a recorded validator is refused");
    Assertions.assertNotNull(PolicyPrivilegeUtils.dutyConflict("op", true, "dpo", null),
        "an ERASE under a version without a recorded activator is refused");
  }
}
