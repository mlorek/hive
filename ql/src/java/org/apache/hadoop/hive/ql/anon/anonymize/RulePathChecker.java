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

package org.apache.hadoop.hive.ql.anon.anonymize;

import java.util.ArrayList;
import java.util.List;
import org.apache.hadoop.hive.metastore.api.ColumnInternalFormat;
import org.apache.hadoop.hive.ql.anon.convert.BodyConverter;
import org.apache.hadoop.hive.ql.anon.convert.BodyConverterFactory;
import org.apache.hadoop.hive.ql.anon.policy.DataErasurePolicy;
import org.apache.hadoop.hive.ql.anon.policy.DataErasureRule;
import org.apache.hadoop.hive.ql.anon.policy.DataErasureStatement;

/**
 * Checks the body-mutating rules of a policy against the message types a column format
 * binds to the policy's schema identifiers, before any stored message is touched.
 *
 * <p>The check is a dry run: each ERASE or REPLACE rule is applied, alone, to a populated
 * sample message of the bound type, by the same anonymiser that later applies it to the
 * archive. A rule is therefore refused here exactly when it would be refused at run time
 * on a message that carries every field: a path naming a field the type lacks, a path
 * continuing past a scalar, a path ending on a sub-object without the wildcard, or a
 * REPLACE literal the field's type does not accept.
 *
 * <p>A schema identifier the converter does not bind to a type has no sample and is not
 * checked. Messages of such a schema that reach the anonymiser fail in the converter.
 */
public final class RulePathChecker {

  private RulePathChecker() {
  }

  /** Returns one line per rule that cannot be applied; empty when every checked rule fits. */
  public static List<String> check(final ColumnInternalFormat format, final DataErasurePolicy policy) {
    final List<String> problems = new ArrayList<>();
    if (format == null || policy == null || policy.statements == null) {
      return problems;
    }
    final BodyConverter converter = BodyConverterFactory.getBodyConverter(format);
    final Anonymizer anonymizer = AnonymizerFactory.getAnonymizer(format);
    for (final DataErasureStatement statement : policy.statements) {
      final Integer schemaId = intOrNull(statement.schemaId);
      if (schemaId == null || statement.rules == null) {
        continue;
      }
      for (final DataErasureRule rule : statement.rules) {
        final String action = rule.resolvedAction();
        if (!"ERASE".equals(action) && !"REPLACE".equals(action)) {
          continue;
        }
        final Object sample = converter.sample(schemaId);
        if (sample == null) {
          break;
        }
        final DataErasureStatement single = new DataErasureStatement();
        single.schemaId = statement.schemaId;
        single.rules.add(rule);
        try {
          anonymizer.anonymize(sample, single);
        } catch (RuntimeException e) {
          problems.add("FOR SCHEMA " + statement.schemaId + ": " + action + " " + rule.path
              + ": " + rootMessage(e));
        }
      }
    }
    return problems;
  }

  private static Integer intOrNull(final String s) {
    try {
      return s == null ? null : Integer.valueOf(s.trim());
    } catch (NumberFormatException e) {
      return null;
    }
  }

  private static String rootMessage(final Throwable t) {
    Throwable r = t;
    while (r.getCause() != null) {
      r = r.getCause();
    }
    return String.valueOf(r.getMessage());
  }
}
