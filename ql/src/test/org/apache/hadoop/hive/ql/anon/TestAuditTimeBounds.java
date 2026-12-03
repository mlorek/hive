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

package org.apache.hadoop.hive.ql.anon;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import org.apache.hadoop.hive.ql.parse.SemanticException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/** The time bounds of the audit commands. */
public class TestAuditTimeBounds {

  @Test
  public void anAbsentBoundGivesTheFallback() throws Exception {
    Assertions.assertEquals(Long.MIN_VALUE, AnonStatementAnalyzer.parseTsOrDefault(null, Long.MIN_VALUE));
    Assertions.assertEquals(Long.MAX_VALUE, AnonStatementAnalyzer.parseTsOrDefault("  ", Long.MAX_VALUE));
  }

  @Test
  public void epochMillisecondsAreTakenAsGiven() throws Exception {
    Assertions.assertEquals(1700000000000L, AnonStatementAnalyzer.parseTsOrDefault("1700000000000", 0L));
  }

  @Test
  public void aDateIsTheStartOfThatDay() throws Exception {
    final long expected = LocalDate.of(2024, 1, 31).atStartOfDay(ZoneId.systemDefault()).toInstant().toEpochMilli();
    Assertions.assertEquals(expected, AnonStatementAnalyzer.parseTsOrDefault("2024-01-31", 0L));
  }

  @Test
  public void aDateAndTimeIsRead() throws Exception {
    final long expected = LocalDateTime.of(2024, 1, 31, 12, 30, 0).atZone(ZoneId.systemDefault())
        .toInstant().toEpochMilli();
    Assertions.assertEquals(expected, AnonStatementAnalyzer.parseTsOrDefault("2024-01-31 12:30:00", 0L));
  }

  @Test
  public void aBoundThatCannotBeReadIsRefused() {
    Assertions.assertThrows(SemanticException.class,
        () -> AnonStatementAnalyzer.parseTsOrDefault("last tuesday", Long.MIN_VALUE));
  }
}
