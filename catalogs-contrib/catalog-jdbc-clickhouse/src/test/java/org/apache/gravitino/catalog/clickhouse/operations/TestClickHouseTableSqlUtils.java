/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.gravitino.catalog.clickhouse.operations;

import static org.apache.gravitino.catalog.clickhouse.operations.ClickHouseClusterUtils.escapeSingleQuotes;

import java.util.Map;
import org.apache.gravitino.rel.expressions.NamedReference;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.expressions.transforms.Transforms;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class TestClickHouseTableSqlUtils {

  @Test
  void testEscapeSingleQuotesNormal() {
    Assertions.assertEquals("my_db", escapeSingleQuotes("my_db"));
  }

  @Test
  void testEscapeSingleQuotesWithQuote() {
    Assertions.assertEquals("test''db", escapeSingleQuotes("test'db"));
  }

  @Test
  void testEscapeSingleQuotesMultiple() {
    Assertions.assertEquals("a''b''c", escapeSingleQuotes("a'b'c"));
  }

  @Test
  void testEscapeSingleQuotesEmpty() {
    Assertions.assertEquals("", escapeSingleQuotes(""));
  }

  // ---------------------------------------------------------------------------
  // toPartitionExpression round-trip with day/month/year transforms
  // ---------------------------------------------------------------------------

  @Test
  void testToPartitionExpressionDay() {
    Transform day = Transforms.day("dt");
    Assertions.assertEquals("toYYYYMMDD(`dt`)", ClickHouseTableSqlUtils.toPartitionExpression(day));
  }

  @Test
  void testToPartitionExpressionMonth() {
    Transform month = Transforms.month("dt");
    Assertions.assertEquals("toYYYYMM(`dt`)", ClickHouseTableSqlUtils.toPartitionExpression(month));
  }

  @Test
  void testToPartitionExpressionYear() {
    Transform year = Transforms.year("dt");
    Assertions.assertEquals("toYear(`dt`)", ClickHouseTableSqlUtils.toPartitionExpression(year));
  }

  @Test
  void testToPartitionExpressionIdentity() {
    Transform identity = Transforms.identity(new String[] {"col"});
    Assertions.assertEquals("`col`", ClickHouseTableSqlUtils.toPartitionExpression(identity));
  }

  // ---------------------------------------------------------------------------
  // extractInnermostField — nested function unwrapping
  // ---------------------------------------------------------------------------

  @Test
  void testExtractInnermostFieldSimple() {
    Assertions.assertEquals("dt", ClickHouseTableSqlUtils.extractInnermostField("dt"));
  }

  @Test
  void testExtractInnermostFieldBacktickQuoted() {
    Assertions.assertEquals("dt", ClickHouseTableSqlUtils.extractInnermostField("`dt`"));
  }

  @Test
  void testExtractInnermostFieldSingleWrapper() {
    Assertions.assertEquals("dt", ClickHouseTableSqlUtils.extractInnermostField("toDate(dt)"));
  }

  @Test
  void testExtractInnermostFieldNested() {
    Assertions.assertEquals(
        "dt", ClickHouseTableSqlUtils.extractInnermostField("toDate(toDate(dt))"));
  }

  @Test
  void testExtractInnermostFieldNestedYear() {
    Assertions.assertEquals(
        "dt", ClickHouseTableSqlUtils.extractInnermostField("toDate(toDate(toDate(dt)))"));
  }

  @Test
  void testExtractInnermostFieldNullOnComplex() {
    Assertions.assertNull(ClickHouseTableSqlUtils.extractInnermostField("intDiv(col, 100)"));
  }

  // ---------------------------------------------------------------------------
  // parsePartitioning — round-trip verification
  // ---------------------------------------------------------------------------

  @Test
  void testParsePartitioningRoundTripDay() {
    Transform[] parsed = ClickHouseTableSqlUtils.parsePartitioning("toYYYYMMDD(dt)");
    Assertions.assertEquals(1, parsed.length);
    Assertions.assertEquals("day", parsed[0].name());
    Assertions.assertEquals("dt", ((NamedReference) parsed[0].arguments()[0]).fieldName()[0]);
    Assertions.assertEquals(
        "toYYYYMMDD(`dt`)", ClickHouseTableSqlUtils.toPartitionExpression(parsed[0]));
  }

  @Test
  void testParsePartitioningRoundTripMonth() {
    Transform[] parsed = ClickHouseTableSqlUtils.parsePartitioning("toYYYYMM(dt)");
    Assertions.assertEquals(1, parsed.length);
    Assertions.assertEquals("month", parsed[0].name());
    Assertions.assertEquals(
        "toYYYYMM(`dt`)", ClickHouseTableSqlUtils.toPartitionExpression(parsed[0]));
  }

  @Test
  void testParsePartitioningRoundTripYear() {
    Transform[] parsed = ClickHouseTableSqlUtils.parsePartitioning("toYear(dt)");
    Assertions.assertEquals(1, parsed.length);
    Assertions.assertEquals("year", parsed[0].name());
    Assertions.assertEquals(
        "toYear(`dt`)", ClickHouseTableSqlUtils.toPartitionExpression(parsed[0]));
  }

  @Test
  void testParsePartitioningNestedToYYYYMM() {
    Transform[] parsed =
        ClickHouseTableSqlUtils.parsePartitioning(
            "toYYYYMM(toDate(dt))", Map.of("dt", "Date", "event-time", "Date"));
    Assertions.assertEquals(1, parsed.length);
    Assertions.assertEquals("month", parsed[0].name());
    Assertions.assertEquals("dt", ((NamedReference) parsed[0].arguments()[0]).fieldName()[0]);
  }

  @Test
  void testParsePartitioningNestedToYear() {
    Transform[] parsed =
        ClickHouseTableSqlUtils.parsePartitioning(
            "toYear(toDate(dt))", Map.of("dt", "Date", "event-time", "Date"));
    Assertions.assertEquals(1, parsed.length);
    Assertions.assertEquals("year", parsed[0].name());
    Assertions.assertEquals("dt", ((NamedReference) parsed[0].arguments()[0]).fieldName()[0]);
  }

  @Test
  void testParsePartitioningParenthesizedTuple() {
    // ClickHouse 26.5+ reports PARTITION BY (tuple(a, b)) as "(tuple(a, b))" and
    // PARTITION BY (tuple()) as "(tuple())".
    for (String key : new String[] {"tuple(a, b)", "(tuple(a, b))", "(a, b)", "((a, b))"}) {
      Transform[] parsed = ClickHouseTableSqlUtils.parsePartitioning(key);
      Assertions.assertEquals(2, parsed.length, key);
      Assertions.assertEquals("identity", parsed[0].name(), key);
      Assertions.assertEquals("a", ((NamedReference) parsed[0].arguments()[0]).fieldName()[0], key);
      Assertions.assertEquals("b", ((NamedReference) parsed[1].arguments()[0]).fieldName()[0], key);
    }
    Assertions.assertEquals(0, ClickHouseTableSqlUtils.parsePartitioning("(tuple())").length);
  }

  @Test
  void testParsePartitioningParenthesizedFunctionArguments() {
    // ClickHouse 26.5+ reports PARTITION BY toYYYYMM((day)) as "toYYYYMM((day))".
    Map<String, String> types = Map.of("day", "Date", "event-time", "Date", "ts", "DateTime");
    Assertions.assertArrayEquals(
        new Transform[] {Transforms.month("day")},
        ClickHouseTableSqlUtils.parsePartitioning("toYYYYMM((day))", types));
    Assertions.assertArrayEquals(
        new Transform[] {Transforms.month("day"), Transforms.year("day")},
        ClickHouseTableSqlUtils.parsePartitioning("(toYYYYMM((day)), toYear(((day))))", types));
    Assertions.assertArrayEquals(
        new Transform[] {Transforms.day("event-time")},
        ClickHouseTableSqlUtils.parsePartitioning("toYYYYMMDD((`event-time`))", types));
    Assertions.assertArrayEquals(
        new Transform[] {Transforms.month("day")},
        ClickHouseTableSqlUtils.parsePartitioning("toYYYYMM((toDate((day))))", types));
    Assertions.assertArrayEquals(
        new Transform[] {Transforms.year("ts")},
        ClickHouseTableSqlUtils.parsePartitioning("toYear((toDateTime((ts))))", types));
  }

  @Test
  void testParsePartitioningParenthesizedElements() {
    // ClickHouse 26.5+ reports PARTITION BY ((a), (b)) as "((a), (b))".
    for (String key : new String[] {"((a), (b))", "(a), (b)", "(a, (b))"}) {
      Transform[] parsed = ClickHouseTableSqlUtils.parsePartitioning(key);
      Assertions.assertArrayEquals(
          new Transform[] {Transforms.identity("a"), Transforms.identity("b")}, parsed, key);
    }
    Assertions.assertArrayEquals(
        new Transform[] {Transforms.month("dt"), Transforms.identity("b")},
        ClickHouseTableSqlUtils.parsePartitioning("((toYYYYMM(dt)), (b))"));
  }

  @Test
  void testParsePartitioningKeepsExpressionOfTwoQuotedColumns() {
    // "`a-b` + `x-y`" is an expression, not a quoted column named "a-b` + `x-y".
    Assertions.assertEquals(0, ClickHouseTableSqlUtils.parsePartitioning("`a-b` + `x-y`").length);
    Assertions.assertArrayEquals(
        new Transform[] {Transforms.identity("a-b")},
        ClickHouseTableSqlUtils.parsePartitioning("`a-b`"));
  }

  @Test
  void testUnsupportedNestedExpressionsRemainUnsupported() {
    for (String expression :
        new String[] {
          "toYear(toString(dt))",
          "toYYYYMM(abs(dt))",
          "toYYYYMMDD(toYear(dt))",
          "toDate(toDateTime(dt, 'UTC'))",
          "toYear(dt + 1)",
          "tuple(toYYYYMMDD(dt), toYear(abs(dt)))"
        }) {
      Assertions.assertEquals(
          0, ClickHouseTableSqlUtils.parsePartitioning(expression).length, expression);
    }
    Assertions.assertNull(ClickHouseTableSqlUtils.extractInnermostField(null));
    Assertions.assertNull(ClickHouseTableSqlUtils.extractInnermostField("toDateTime(dt)"));
    Assertions.assertNull(
        ClickHouseTableSqlUtils.extractInnermostField(
            "toDate(".repeat(10) + "dt" + ")".repeat(10)));
  }

  @Test
  void testNestedDayAndQuotedColumn() {
    Transform[] parsed =
        ClickHouseTableSqlUtils.parsePartitioning(
            "toYYYYMMDD(toDate(`event-time`))", Map.of("dt", "Date", "event-time", "Date"));
    Assertions.assertEquals(1, parsed.length);
    Assertions.assertEquals(
        "toYYYYMMDD(`event-time`)", ClickHouseTableSqlUtils.toPartitionExpression(parsed[0]));
    Assertions.assertEquals(
        "day", ClickHouseTableSqlUtils.parsePartitioning("toDate(dt)")[0].name());
  }

  @Test
  void testNestedConversionsRequireSafeNativeColumnType() {
    for (String type :
        new String[] {
          "String",
          "UInt32",
          "DateTime",
          "Date32",
          "DateTime64(0)",
          "DateTime64(3)",
          "DateTime('Asia/Shanghai')"
        }) {
      Assertions.assertEquals(
          0,
          ClickHouseTableSqlUtils.parsePartitioning("toYYYYMM(toDate(dt))", Map.of("dt", type))
              .length,
          type);
    }
    Assertions.assertEquals(
        0, ClickHouseTableSqlUtils.parsePartitioning("toYYYYMM(toDate(dt))").length);
    for (String type : new String[] {"String", "UInt32", "DateTime", "Date32", "DateTime64(3)"}) {
      Assertions.assertEquals(
          0,
          ClickHouseTableSqlUtils.parsePartitioning("toDate(dt)", Map.of("dt", type)).length,
          type);
    }
  }
}
