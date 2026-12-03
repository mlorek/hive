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

package org.apache.hadoop.hive.ql.anon.format;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.metastore.api.ColumnInternalFormat;
import org.apache.hadoop.hive.ql.anon.TestUtils;
import org.apache.hadoop.hive.ql.anon.anonymize.AnonymizerFactory;
import org.apache.hadoop.hive.ql.anon.anonymize.RowAnonymizer;
import org.apache.hadoop.hive.ql.anon.anonymize.RulePathChecker;
import org.apache.hadoop.hive.ql.anon.convert.BodyConverter;
import org.apache.hadoop.hive.ql.anon.convert.BodyConverterFactory;
import org.apache.hadoop.hive.ql.anon.model.Msg3;
import org.apache.hadoop.hive.ql.anon.policy.DataErasurePolicy;
import org.apache.hadoop.hive.ql.anon.policy.DataErasureRule;
import org.apache.hadoop.hive.ql.anon.policy.DataErasureStatement;
import org.apache.hadoop.hive.ql.anon.proto.TestMessages;
import org.apache.hadoop.hive.ql.anon.utils.AvroUtils;
import org.apache.hadoop.hive.ql.anon.utils.MessageUtils;
import org.apache.hadoop.hive.ql.anon.utils.ProtoUtils;
import org.apache.hadoop.io.BytesWritable;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.Writable;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import static org.apache.hadoop.hive.ql.anon.consts.AnonConst.ANON_COLUMN_INTERNAL_FORMAT;
import static org.apache.hadoop.hive.ql.anon.consts.MsgConst.MSG_MSG_3;

/**
 * Pins what the traversal does when a rule or a stored message does not fit the schema
 * the message is bound to, for all five body formats.
 *
 * <p>Two outcomes exist. The traversal either throws, which fails the file's task and
 * leaves that file as it was, or it leaves the body untouched. It never writes a body
 * it could not fully decode and never applies a rule to a field other than the one the
 * path names.
 */
public class TestTraversalFailureModes {

  private static final ColumnInternalFormat[] ALL = {ColumnInternalFormat.JSON, ColumnInternalFormat.XML,
      ColumnInternalFormat.MSGPACK, ColumnInternalFormat.PROTOBUF, ColumnInternalFormat.AVRO};

  private static final IntWritable SCHEMA_3 = new IntWritable(MSG_MSG_3);

  private static Object seed(final ColumnInternalFormat f) {
    switch (f) {
      case PROTOBUF:
        return ProtoUtils.createMsg3(7, 20);
      case AVRO:
        return AvroUtils.createMsg3(7, 20);
      default:
        return MessageUtils.createMsg3(7, 20);
    }
  }

  private static DataErasureStatement erase(final String path) {
    final DataErasureStatement s = new DataErasureStatement();
    s.schemaId = String.valueOf(MSG_MSG_3);
    final DataErasureRule r = new DataErasureRule();
    r.path = path;
    r.action = "ERASE";
    s.rules.add(r);
    return s;
  }

  private static boolean textual(final ColumnInternalFormat f) {
    return f == ColumnInternalFormat.JSON || f == ColumnInternalFormat.XML;
  }

  private static byte[] bytes(final Writable w) {
    return w instanceof Text ? ((Text) w).copyBytes() : ((BytesWritable) w).copyBytes();
  }

  private static Writable body(final ColumnInternalFormat f, final byte[] b) {
    return textual(f) ? new Text(b) : new BytesWritable(b);
  }

  private static byte[] encoded(final ColumnInternalFormat f) {
    return bytes(BodyConverterFactory.getBodyConverter(f).convertMessage(seed(f)));
  }

  private static String rootMessage(final Throwable t) {
    Throwable r = t;
    while (r.getCause() != null) {
      r = r.getCause();
    }
    return String.valueOf(r.getMessage());
  }

  private static void assertRuleRejected(final ColumnInternalFormat f, final String path, final String expect) {
    final RuntimeException e = Assertions.assertThrows(RuntimeException.class,
        () -> AnonymizerFactory.getAnonymizer(f).anonymize(seed(f), erase(path)),
        f + ": rule path '" + path + "' must be rejected");
    Assertions.assertTrue(rootMessage(e).contains(expect),
        f + ": rejection of '" + path + "' must name the cause, got: " + rootMessage(e));
  }

  @Test
  public void ruleNamingAFieldTheSchemaLacksIsRejected() {
    for (final ColumnInternalFormat f : ALL) {
      assertRuleRejected(f, "noSuchField", "noSuchField");
      assertRuleRejected(f, "bankDetails:noSuchField", "noSuchField");
    }
  }

  @Test
  public void rulePathContinuingPastAScalarIsRejected() {
    for (final ColumnInternalFormat f : ALL) {
      assertRuleRejected(f, "country:x", "path descends through a non-message field");
    }
  }

  @Test
  public void rulePathEndingOnASubObjectIsRejected() {
    for (final ColumnInternalFormat f : ALL) {
      assertRuleRejected(f, "bankDetails", "bankDetails");
    }
  }

  @Test
  public void rejectedRuleLeavesTheMessageUnchanged() {
    for (final ColumnInternalFormat f : ALL) {
      final BodyConverter c = BodyConverterFactory.getBodyConverter(f);
      final Object msg = seed(f);
      final byte[] before = bytes(c.convertMessage(msg));
      Assertions.assertThrows(RuntimeException.class,
          () -> AnonymizerFactory.getAnonymizer(f).anonymize(msg, erase("country:x")));
      Assertions.assertArrayEquals(before, bytes(c.convertMessage(msg)),
          f + ": a rejected rule must not alter the message");
    }
  }

  @Test
  public void undecodableBodyIsRejected() {
    for (final ColumnInternalFormat f : ALL) {
      final BodyConverter c = BodyConverterFactory.getBodyConverter(f);
      final byte[] good = encoded(f);
      final byte[][] bad = {
          new byte[0],
          Arrays.copyOf(good, good.length / 2),
          Arrays.copyOf(good, good.length - 1),
          "\u0001\u0002not a messageÿþ".getBytes(StandardCharsets.ISO_8859_1),
      };
      for (int i = 0; i < bad.length; i++) {
        final byte[] b = bad[i];
        Assertions.assertThrows(RuntimeException.class, () -> c.convertBody(SCHEMA_3, body(f, b)),
            f + ": undecodable body #" + i + " must be rejected, not partially decoded");
      }
    }
  }

  @Test
  public void undecodableBodyFailsTheRowRatherThanPassingThrough() {
    for (final ColumnInternalFormat f : ALL) {
      final RowAnonymizer rows = rowAnonymizer(f);
      Assertions.assertThrows(RuntimeException.class,
          () -> rows.anonymize(SCHEMA_3, body(f, "garbage".getBytes(StandardCharsets.UTF_8))),
          f + ": a body of a governed schema that cannot be decoded must fail the row");
    }
  }

  @Test
  public void messageOfASchemaThePolicyDoesNotNameIsLeftUntouched() {
    for (final ColumnInternalFormat f : ALL) {
      final byte[] good = encoded(f);
      final Writable out = rowAnonymizer(f).anonymize(new IntWritable(999), body(f, good));
      Assertions.assertArrayEquals(good, bytes(out),
          f + ": a message whose schema has no FOR SCHEMA block must come back byte-identical");
      final byte[] junk = "garbage".getBytes(StandardCharsets.UTF_8);
      Assertions.assertArrayEquals(junk, bytes(rowAnonymizer(f).anonymize(new IntWritable(999), body(f, junk))),
          f + ": such a message is not decoded at all, so an undecodable one passes through as well");
    }
  }

  @Test
  public void bodyBoundToTheWrongStrictSchemaIsRejected() {
    for (final ColumnInternalFormat f : new ColumnInternalFormat[] {ColumnInternalFormat.PROTOBUF,
        ColumnInternalFormat.AVRO}) {
      final BodyConverter c = BodyConverterFactory.getBodyConverter(f);
      final Object msg1 = f == ColumnInternalFormat.PROTOBUF ? ProtoUtils.createMsg1(7L) : AvroUtils.createMsg1(7L);
      Assertions.assertThrows(RuntimeException.class, () -> c.convertBody(SCHEMA_3, c.convertMessage(msg1)),
          f + ": a body written with another schema must not decode under this one");
    }
  }

  @Test
  public void jsonFieldAddedByANewerWriterSurvivesTheRewrite() {
    final ColumnInternalFormat f = ColumnInternalFormat.JSON;
    final BodyConverter c = BodyConverterFactory.getBodyConverter(f);
    final String newer = new String(encoded(f), StandardCharsets.UTF_8)
        .replaceFirst("\\{", "{\"loyaltyTier\":\"GOLD\",");
    final Object out = AnonymizerFactory.getAnonymizer(f).anonymize(c.convertBody(SCHEMA_3, new Text(newer)),
        erase("telephone"));
    final String rewritten = new String(bytes(c.convertMessage(out)), StandardCharsets.UTF_8);
    Assertions.assertTrue(rewritten.contains("\"telephone\":\"\""), "the ruled field must be erased: " + rewritten);
    Assertions.assertTrue(rewritten.contains("\"loyaltyTier\":\"GOLD\""),
        "a field the bound class does not model must be carried through the rewrite: " + rewritten);
  }

  @Test
  public void ruleCannotReachAFieldTheBoundClassDoesNotModel() {
    final ColumnInternalFormat f = ColumnInternalFormat.JSON;
    final BodyConverter c = BodyConverterFactory.getBodyConverter(f);
    final String newer = new String(encoded(f), StandardCharsets.UTF_8)
        .replaceFirst("\\{", "{\"loyaltyTier\":\"GOLD\",");
    final RuntimeException e = Assertions.assertThrows(RuntimeException.class,
        () -> AnonymizerFactory.getAnonymizer(f).anonymize(c.convertBody(SCHEMA_3, new Text(newer)),
            erase("loyaltyTier")));
    Assertions.assertTrue(rootMessage(e).contains("loyaltyTier"), rootMessage(e));
  }

  @Test
  public void protobufFieldAddedByANewerWriterSurvivesTheRewrite() throws Exception {
    final ColumnInternalFormat f = ColumnInternalFormat.PROTOBUF;
    final BodyConverter c = BodyConverterFactory.getBodyConverter(f);
    final byte[] good = encoded(f);
    final byte[] newer = Arrays.copyOf(good, good.length + 3);
    newer[good.length] = (byte) 0x98;      // field 99, varint
    newer[good.length + 1] = 0x06;
    newer[good.length + 2] = 0x2a;         // value 42
    final Object out = AnonymizerFactory.getAnonymizer(f).anonymize(
        c.convertBody(SCHEMA_3, new BytesWritable(newer)), erase("telephone"));
    final TestMessages.Msg3 back = TestMessages.Msg3.parseFrom(bytes(c.convertMessage(out)));
    Assertions.assertEquals("", back.getTelephone(), "the ruled field must be erased");
    Assertions.assertTrue(back.getUnknownFields().hasField(99),
        "a field the bound descriptor does not know must be carried through the rewrite");
  }

  @Test
  public void protobufBodyLackingARequiredFieldIsRejected() {
    final BodyConverter c = BodyConverterFactory.getBodyConverter(ColumnInternalFormat.PROTOBUF);
    final byte[] older = ProtoUtils.createMsg3(7, 20).toBuilder().clearTelephone().buildPartial().toByteArray();
    final RuntimeException e = Assertions.assertThrows(RuntimeException.class,
        () -> c.convertBody(SCHEMA_3, new BytesWritable(older)));
    Assertions.assertTrue(rootMessage(e).contains("telephone"), rootMessage(e));
  }

  @Test
  public void jsonBodyLackingTheRuledFieldIsRewrittenWithTheFieldEmpty() {
    final ColumnInternalFormat f = ColumnInternalFormat.JSON;
    final BodyConverter c = BodyConverterFactory.getBodyConverter(f);
    final String older = new String(encoded(f), StandardCharsets.UTF_8)
        .replaceFirst("\"telephone\":\"[^\"]*\",", "");
    Assertions.assertFalse(older.contains("telephone"));
    final Msg3 out = (Msg3) AnonymizerFactory.getAnonymizer(f).anonymize(c.convertBody(SCHEMA_3, new Text(older)),
        erase("telephone"));
    Assertions.assertEquals("", out.getTelephone());
    Assertions.assertEquals(7, out.getUserId(), "the fields the body does carry must be retained");
  }

  /**
   * A limit of binding a self-describing format to a class: a field the class models and
   * the stored body lacks is written back explicitly, as null or as the numeric default.
   */
  @Test
  public void jsonBodyLackingAModelledFieldGainsItOnRewrite() {
    final ColumnInternalFormat f = ColumnInternalFormat.JSON;
    final BodyConverter c = BodyConverterFactory.getBodyConverter(f);
    final String older = new String(encoded(f), StandardCharsets.UTF_8)
        .replaceFirst("\"city\":\"[^\"]*\",", "");
    Assertions.assertFalse(older.contains("\"city\""));
    final Object out = AnonymizerFactory.getAnonymizer(f).anonymize(c.convertBody(SCHEMA_3, new Text(older)),
        erase("telephone"));
    final String rewritten = new String(bytes(c.convertMessage(out)), StandardCharsets.UTF_8);
    Assertions.assertTrue(rewritten.contains("\"city\":null"),
        "the absent field comes back as an explicit null: " + rewritten);
  }

  @Test
  public void absentSubObjectOnTheRulePathIsSkipped() {
    for (final ColumnInternalFormat f : new ColumnInternalFormat[] {ColumnInternalFormat.JSON,
        ColumnInternalFormat.XML, ColumnInternalFormat.MSGPACK}) {
      final Msg3 msg = MessageUtils.createMsg3(7, 20);
      msg.setBankDetails(null);
      final Msg3 out = (Msg3) AnonymizerFactory.getAnonymizer(f).anonymize(msg, erase("bankDetails:bankName"));
      Assertions.assertNull(out.getBankDetails(), f + ": an absent sub-object must stay absent");
      Assertions.assertNotEquals("", out.getTelephone(), f + ": no other field may change");
    }
  }

  @Test
  public void jsonValueOfTheWrongTypeIsRejected() {
    final ColumnInternalFormat f = ColumnInternalFormat.JSON;
    final BodyConverter c = BodyConverterFactory.getBodyConverter(f);
    final String wrong = new String(encoded(f), StandardCharsets.UTF_8)
        .replaceFirst("\"userId\":\\d+", "\"userId\":\"abc\"");
    Assertions.assertThrows(RuntimeException.class, () -> c.convertBody(SCHEMA_3, new Text(wrong)));
  }

  @Test
  public void checkerAcceptsThePolicyTheFormatsAreTestedWith() {
    for (final ColumnInternalFormat f : ALL) {
      Assertions.assertEquals(java.util.Collections.emptyList(), RulePathChecker.check(f, TestUtils.getTestPolicy()),
          f + ": a policy whose paths fit must pass the check");
    }
  }

  @Test
  public void checkerReportsEachRuleThatDoesNotFit() {
    final DataErasurePolicy policy = DataErasurePolicy.fromDsl(String.join("\n",
        "VERSION v1", "IDENTITY userId TYPE INT", "SCHEMA TYPE INT",
        "FOR SCHEMA 3",
        "    ERASE telephone, noSuchField, country:x, bankDetails, bankDetails:bankName, bankDetails:*",
        "    REPLACE userId = 'abc'",
        "    INSPECT alsoMissing",
        "FOR SCHEMA 999",
        "    ERASE whatever", ""));
    for (final ColumnInternalFormat f : ALL) {
      final java.util.List<String> problems = RulePathChecker.check(f, policy);
      Assertions.assertEquals(4, problems.size(), f + ": four rules do not fit, got " + problems);
      Assertions.assertTrue(problems.get(0).startsWith("FOR SCHEMA 3: ERASE noSuchField: "), problems.get(0));
      Assertions.assertTrue(problems.get(1).startsWith("FOR SCHEMA 3: ERASE country:x: "), problems.get(1));
      Assertions.assertTrue(problems.get(2).startsWith("FOR SCHEMA 3: ERASE bankDetails: "), problems.get(2));
      Assertions.assertTrue(problems.get(3).startsWith("FOR SCHEMA 3: REPLACE userId: "), problems.get(3));
    }
  }

  private static RowAnonymizer rowAnonymizer(final ColumnInternalFormat f) {
    final Configuration conf = new Configuration(false);
    conf.set(ANON_COLUMN_INTERNAL_FORMAT, f.name());
    return new RowAnonymizer(conf, TestUtils.getTestPolicy());
  }
}
