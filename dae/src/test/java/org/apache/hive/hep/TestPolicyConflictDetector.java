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

package org.apache.hive.hep;

import org.apache.hive.hep.ParsedPolicy.ActionKind;
import org.apache.hive.hep.PolicyConflictDetector.ConflictClass;
import org.apache.hive.hep.PolicyConflictDetector.Report;
import org.apache.hive.hep.PolicyConflictDetector.ResolutionMode;
import org.apache.hive.hep.PolicyConflictDetector.ResolvedRule;
import org.junit.Test;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Tests for the §5.6 conflict detector. Each test loads two .erp fixtures
 * from {@code src/test/resources/policies/}, hands them to the detector,
 * and checks the produced report.
 */
public class TestPolicyConflictDetector {

  // ---------------------------------------------------------------------------
  // C1 — action conflict (ERASE vs REPLACE on the same field).
  // ---------------------------------------------------------------------------

  @Test
  public void c1ActionConflictDetected() {
    Report r = analyse(
        ResolutionMode.EXPLICIT,
        "conflict-c1-erase-email.erp",
        "conflict-c1-replace-email.erp");
    assertEquals(1, r.conflicts.size());
    assertEquals(ConflictClass.C1_ACTION, r.conflicts.get(0).kind);
  }

  @Test
  public void c1StrictestEscalatesToErase() {
    Report r = analyse(
        ResolutionMode.STRICTEST,
        "conflict-c1-erase-email.erp",
        "conflict-c1-replace-email.erp");
    assertEquals(1, r.resolvedRules.size());
    ResolvedRule rr = r.resolvedRules.get(0);
    assertEquals("email", rr.rule.fieldPath);
    assertEquals(ActionKind.ERASE, rr.rule.action);
    assertTrue(rr.resolutionNote != null && rr.resolutionNote.contains("C1"));
  }

  // ---------------------------------------------------------------------------
  // C2 — value conflict (two REPLACEs with different literal values).
  // ---------------------------------------------------------------------------

  @Test
  public void c2ValueConflictDetected() {
    Report r = analyse(
        ResolutionMode.EXPLICIT,
        "conflict-c2-replace-unknown.erp",
        "conflict-c2-replace-eu.erp");
    assertEquals(1, r.conflicts.size());
    assertEquals(ConflictClass.C2_VALUE, r.conflicts.get(0).kind);
  }

  @Test
  public void c2StrictestEscalatesToErase() {
    Report r = analyse(
        ResolutionMode.STRICTEST,
        "conflict-c2-replace-unknown.erp",
        "conflict-c2-replace-eu.erp");
    assertEquals(1, r.resolvedRules.size());
    assertEquals(ActionKind.ERASE, r.resolvedRules.get(0).rule.action);
    assertTrue(r.resolvedRules.get(0).resolutionNote.contains("C2"));
  }

  // ---------------------------------------------------------------------------
  // C3 — path-prefix conflict (outer path is a strict prefix of inner).
  // ---------------------------------------------------------------------------

  @Test
  public void c3PathPrefixConflictDetected() {
    Report r = analyse(
        ResolutionMode.EXPLICIT,
        "conflict-c3-erase-profile.erp",
        "conflict-c3-replace-profile-first.erp");
    assertEquals(1, r.conflicts.size());
    assertEquals(ConflictClass.C3_PATH_PREFIX, r.conflicts.get(0).kind);
  }

  @Test
  public void c3StrictestDropsInner() {
    Report r = analyse(
        ResolutionMode.STRICTEST,
        "conflict-c3-erase-profile.erp",
        "conflict-c3-replace-profile-first.erp");
    // The inner profile:firstName rule is subsumed by the outer wildcard
    // ERASE profile:*, which covers every descendant of the profile
    // sub-object under the §4.2 wildcard-terminal semantics.
    assertEquals(1, r.resolvedRules.size());
    assertEquals("profile:*", r.resolvedRules.get(0).rule.fieldPath);
    assertEquals(ActionKind.ERASE, r.resolvedRules.get(0).rule.action);
  }

  /** Two rules that change nothing must not resolve to an ERASE of the covering path. */
  @Test
  public void c3StrictestKeepsNonDestructivePair() {
    Report r = analyse(
        ResolutionMode.STRICTEST,
        "conflict-c3-flag-profile.erp",
        "conflict-c3-inspect-profile-first.erp");
    assertEquals(2, r.resolvedRules.size());
    for (PolicyConflictDetector.ResolvedRule rr : r.resolvedRules) {
      assertTrue(rr.rule.fieldPath + " resolved to " + rr.rule.action,
          rr.rule.action == ActionKind.FLAG || rr.rule.action == ActionKind.INSPECT);
    }
  }

  /** A covering FLAG leaves an inner ERASE as written: only the named leaf is destroyed. */
  @Test
  public void c3StrictestCoveringFlagDoesNotWidenInnerErase() {
    Report r = analyse(
        ResolutionMode.STRICTEST,
        "conflict-c3-flag-profile.erp",
        "conflict-c3-erase-profile-first.erp");
    assertEquals(2, r.resolvedRules.size());
    for (PolicyConflictDetector.ResolvedRule rr : r.resolvedRules) {
      if (rr.rule.action == ActionKind.ERASE) {
        assertEquals("profile:firstName", rr.rule.fieldPath);
      } else {
        assertEquals(ActionKind.FLAG, rr.rule.action);
        assertEquals("profile:*", rr.rule.fieldPath);
      }
    }
  }

  /**
   * Legacy backward-compatibility: a bare sub-object path (without the
   * {@code :*} wildcard) is still detected as a C3 covering rule against a
   * deeper leaf path. The §4.2 anonymisability check is expected to reject
   * such bare-prefix policies before they reach the detector, but the
   * detector treats them as covering for defence in depth.
   */
  @Test
  public void c3LegacyBarePrefixStillDetectedForCompatibility() {
    Report r = analyse(
        ResolutionMode.EXPLICIT,
        "conflict-c3-erase-legacy-profile.erp",
        "conflict-c3-replace-profile-first.erp");
    assertEquals(1, r.conflicts.size());
    assertEquals(ConflictClass.C3_PATH_PREFIX, r.conflicts.get(0).kind);
  }

  // ---------------------------------------------------------------------------
  // C4 — cross-schema rules commute (no conflict expected).
  // ---------------------------------------------------------------------------

  @Test
  public void crossSchemaRulesDoNotConflict() {
    Report r = analyse(
        ResolutionMode.EXPLICIT,
        "conflict-cross-schema-erase-m1.erp",
        "conflict-cross-schema-replace-m2.erp");
    assertTrue(r.conflicts.isEmpty());
  }

  // ---------------------------------------------------------------------------
  // Non-conflict cases.
  // ---------------------------------------------------------------------------

  @Test
  public void identicalRulesProduceNoConflict() {
    // Same fixture loaded twice -- a's and b's contents are identical.
    Report r = analyse(
        ResolutionMode.EXPLICIT,
        "conflict-c2-replace-unknown.erp",
        "conflict-c2-replace-unknown.erp");
    assertTrue(r.conflicts.isEmpty());
  }

  @Test
  public void distinctIndexedPathsDoNotConflict() {
    Report r = analyse(
        ResolutionMode.EXPLICIT,
        "conflict-distinct-indices-erase-0.erp",
        "conflict-distinct-indices-replace-1.erp");
    assertTrue("distinct indexed paths target distinct elements", r.conflicts.isEmpty());
  }

  // ---------------------------------------------------------------------------
  // Edge cases.
  // ---------------------------------------------------------------------------

  @Test
  public void emptyInputProducesEmptyReport() {
    Report r = PolicyConflictDetector.analyse(new LinkedHashMap<>(), ResolutionMode.EXPLICIT);
    assertFalse(r.hasConflicts());
    assertTrue(r.resolvedRules.isEmpty());
  }

  @Test
  public void singlePolicyHasNoConflictsButHasResolvedRules() {
    Map<String, ParsedPolicy> one = new LinkedHashMap<>();
    one.put("solo", loadPolicy("conflict-single-mixed.erp"));

    Report r = PolicyConflictDetector.analyse(one, ResolutionMode.STRICTEST);
    assertTrue(r.conflicts.isEmpty());
    assertEquals(2, r.resolvedRules.size());
  }

  // ---------------------------------------------------------------------------

  // ---------------------------------------------------------------------------
  // Indexed detection must agree exactly with the all-pairs reference.
  // ---------------------------------------------------------------------------

  private static final String[] PATHS = {
      "a", "a:*", "a:b", "a:b:*", "a:b:c", "a:b:c:d", "a[*]:x", "a[k=v]:x", "a[*]:*",
      "b", "b:*", "b:c", "b:#x", "ab", "ab:c", "c:*:d", "c:*", "c:e"};

  private static Map<String, ParsedPolicy> randomBinding(Random rnd) {
    Map<String, ParsedPolicy> m = new LinkedHashMap<>();
    int policies = 2 + rnd.nextInt(6);
    for (int p = 0; p < policies; p++) {
      List<ParsedPolicy.Statement> statements = new ArrayList<>();
      int schemas = 1 + rnd.nextInt(2);
      for (int sc = 0; sc < schemas; sc++) {
        List<ParsedPolicy.Rule> rules = new ArrayList<>();
        int n = 1 + rnd.nextInt(8);
        for (int i = 0; i < n; i++) {
          String path = PATHS[rnd.nextInt(PATHS.length)];
          switch (rnd.nextInt(5)) {
            case 0:
              rules.add(ParsedPolicy.Rule.replace(path, "v" + rnd.nextInt(3), ParsedPolicy.LiteralKind.STRING));
              break;
            case 1:
              rules.add(ParsedPolicy.Rule.flag(path));
              break;
            case 2:
              rules.add(ParsedPolicy.Rule.inspect(path));
              break;
            default:
              rules.add(ParsedPolicy.Rule.erase(path));
              break;
          }
        }
        statements.add(new ParsedPolicy.Statement("s" + sc, ParsedPolicy.LiteralKind.STRING, rules));
      }
      m.put("p" + p, new ParsedPolicy("userId", ParsedPolicy.LiteralKind.INT,
          ParsedPolicy.LiteralKind.STRING, statements));
    }
    return m;
  }

  private static void assertSameReport(String label, Report expected, Report actual) {
    assertEquals(label + ": conflict count", expected.conflicts.size(), actual.conflicts.size());
    for (int i = 0; i < expected.conflicts.size(); i++) {
      PolicyConflictDetector.Conflict e = expected.conflicts.get(i);
      PolicyConflictDetector.Conflict a = actual.conflicts.get(i);
      assertEquals(label + ": kind of conflict " + i, e.kind, a.kind);
      assertEquals(label + ": schema of conflict " + i, e.schemaId, a.schemaId);
      assertEquals(label + ": first policy of conflict " + i, e.first.policyName, a.first.policyName);
      assertEquals(label + ": second policy of conflict " + i, e.second.policyName, a.second.policyName);
      assertTrue(label + ": first rule of conflict " + i, e.first.rule == a.first.rule);
      assertTrue(label + ": second rule of conflict " + i, e.second.rule == a.second.rule);
    }
    assertEquals(label + ": resolved count", expected.resolvedRules.size(), actual.resolvedRules.size());
    for (int i = 0; i < expected.resolvedRules.size(); i++) {
      ResolvedRule e = expected.resolvedRules.get(i);
      ResolvedRule a = actual.resolvedRules.get(i);
      assertEquals(label + ": resolved schema " + i, e.schemaId, a.schemaId);
      assertEquals(label + ": resolved path " + i, e.rule.fieldPath, a.rule.fieldPath);
      assertEquals(label + ": resolved action " + i, e.rule.action, a.rule.action);
      assertEquals(label + ": resolved value " + i, e.rule.replaceValue, a.rule.replaceValue);
      assertEquals(label + ": contributing " + i, e.contributingPolicies, a.contributingPolicies);
      assertEquals(label + ": note " + i, e.resolutionNote, a.resolutionNote);
    }
  }

  @Test
  public void indexedDetectionMatchesPairwiseReference() {
    Random rnd = new Random(20261125L);
    int withConflicts = 0;
    for (int round = 0; round < 3000; round++) {
      Map<String, ParsedPolicy> binding = randomBinding(rnd);
      for (ResolutionMode mode : ResolutionMode.values()) {
        Report reference = PolicyConflictDetector.analyse(binding, mode, true);
        Report indexed = PolicyConflictDetector.analyse(binding, mode, false);
        assertSameReport("round " + round + " " + mode, reference, indexed);
        if (reference.hasConflicts()) {
          withConflicts++;
        }
      }
    }
    assertTrue("the random bindings must exercise conflicts", withConflicts > 1000);
  }

  @Test
  public void manyAgreeingPoliciesStayCheap() {
    // 256 policies x 2048 identical ERASE rules: no conflicts, so the indexed detector does
    // one pass over ~524k rules. The all-pairs scan would compare ~1.4e11 rule pairs.
    List<ParsedPolicy.Rule> rules = new ArrayList<>();
    for (int i = 0; i < 2048; i++) {
      rules.add(ParsedPolicy.Rule.erase("f" + i));
    }
    Map<String, ParsedPolicy> m = new LinkedHashMap<>();
    for (int p = 0; p < 256; p++) {
      m.put("p" + p, new ParsedPolicy("userId", ParsedPolicy.LiteralKind.INT, ParsedPolicy.LiteralKind.STRING,
          java.util.Collections.singletonList(
              new ParsedPolicy.Statement("s", ParsedPolicy.LiteralKind.STRING, rules))));
    }
    long t0 = System.nanoTime();
    Report r = PolicyConflictDetector.analyse(m, ResolutionMode.STRICTEST);
    long ms = (System.nanoTime() - t0) / 1_000_000L;
    assertFalse(r.hasConflicts());
    assertEquals(2048, r.resolvedRules.size());
    assertTrue("indexed detection took " + ms + " ms", ms < 20_000L);
  }

  private static ParsedPolicy loadPolicy(String name) {
    return ErasurePolicyValidator.parse(PolicyTestResources.load(name));
  }

  /** Load two policies from fixtures and analyse them under the given mode. */
  private static Report analyse(ResolutionMode mode, String fixtureA, String fixtureB) {
    Map<String, ParsedPolicy> m = new LinkedHashMap<>();
    m.put("policy_a", loadPolicy(fixtureA));
    m.put("policy_b", loadPolicy(fixtureB));
    return PolicyConflictDetector.analyse(m, mode);
  }
}
