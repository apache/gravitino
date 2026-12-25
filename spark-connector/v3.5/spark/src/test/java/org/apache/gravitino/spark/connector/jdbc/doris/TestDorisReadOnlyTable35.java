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

package org.apache.gravitino.spark.connector.jdbc.doris;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.sql.Timestamp;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BooleanSupplier;
import org.apache.doris.spark.client.DorisFrontendClient;
import org.apache.doris.spark.config.DorisConfig;
import org.apache.doris.spark.read.DorisScanBuilder;
import org.apache.doris.spark.rest.models.Field;
import org.apache.gravitino.spark.connector.jdbc.SparkJdbcTable;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.SupportsWrite;
import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.connector.catalog.TableCapability;
import org.apache.spark.sql.connector.expressions.Expression;
import org.apache.spark.sql.connector.expressions.Expressions;
import org.apache.spark.sql.connector.expressions.filter.Predicate;
import org.apache.spark.sql.connector.read.Scan;
import org.apache.spark.sql.connector.read.SupportsPushDownV2Filters;
import org.apache.spark.sql.execution.datasources.v2.jdbc.JDBCScan;
import org.apache.spark.sql.execution.datasources.v2.jdbc.JDBCScanBuilder;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedConstruction;

/** Tests for the specialized Doris batch-read table and native reader boundaries. */
public class TestDorisReadOnlyTable35 {

  private final DorisScanBuilder nativeBuilder = mock(DorisScanBuilder.class);
  private final JDBCScanBuilder jdbcBuilder = mock(JDBCScanBuilder.class);
  private final BooleanSupplier schemaMatches = mock(BooleanSupplier.class);
  private final JDBCScan jdbcScan = mock(JDBCScan.class);

  @Test
  void testOnlyBatchReadIsExposed() {
    Table table = new DorisReadOnlyTable35(mock(SparkJdbcTable.class));

    assertEquals(Set.of(TableCapability.BATCH_READ), table.capabilities());
    assertFalse(table instanceof SupportsWrite);
  }

  @Test
  void testOrdinaryReadOptionsReachTheJdbcDelegate() {
    SparkJdbcTable jdbcTable = mock(SparkJdbcTable.class);
    JDBCScanBuilder scanBuilder = mock(JDBCScanBuilder.class);
    CaseInsensitiveStringMap options = new CaseInsensitiveStringMap(Map.of("fetchsize", "100"));
    when(jdbcTable.newScanBuilder(options)).thenReturn(scanBuilder);

    assertSame(scanBuilder, new DorisReadOnlyTable35(jdbcTable).newScanBuilder(options));
    verify(jdbcTable).newScanBuilder(options);
  }

  @Test
  void testProtectedScanOptionsAreRejectedBeforeCallingTheDelegate() {
    SparkJdbcTable jdbcTable = mock(SparkJdbcTable.class);
    DorisReadOnlyTable35 table = new DorisReadOnlyTable35(jdbcTable);
    for (String key :
        List.of(
            "URL",
            "password",
            "query",
            "prepareQuery",
            "sessionInitStatement",
            "DBNAME",
            "createDatabaseIfNotExist")) {
      assertThrows(
          IllegalArgumentException.class,
          () -> table.newScanBuilder(new CaseInsensitiveStringMap(Map.of(key, "override"))));
    }
    verifyNoInteractions(jdbcTable);
  }

  @Test
  void testJdbcValidationPrecedesNativePlanning() {
    SparkJdbcTable jdbcTable = mock(SparkJdbcTable.class);
    CaseInsensitiveStringMap options = new CaseInsensitiveStringMap(Map.of());
    when(jdbcTable.newScanBuilder(options)).thenThrow(new IllegalStateException("changed"));
    DorisReadOnlyTable35 table =
        new DorisReadOnlyTable35(
            jdbcTable,
            jdbc -> {
              throw new AssertionError("Native planning preceded connection validation");
            });
    assertThrows(IllegalStateException.class, () -> table.newScanBuilder(options));
  }

  @Test
  void testRequiresExactNativeColumnNamesAndTypes() throws Exception {
    StructType schema = new StructType().add("id", DataTypes.IntegerType);
    Field id = new Field("id", "INT", "", 0, 0, "");
    assertTrue(DorisHybridScanBuilder35.schemasCompatible(schema, List.of(id), false));
    assertFalse(DorisHybridScanBuilder35.schemasCompatible(schema, List.of(), false));
    assertFalse(
        DorisHybridScanBuilder35.schemasCompatible(
            new StructType().add("id", DataTypes.LongType), List.of(id), false));
    for (String name : List.of("ID", "a`b", "a.b")) {
      id.setName(name);
      StructType logical =
          name.equals("ID") ? schema : new StructType().add(name, DataTypes.IntegerType);
      assertFalse(DorisHybridScanBuilder35.schemasCompatible(logical, List.of(id), false));
    }
  }

  @Test
  void testFailedSchemaLoadClosesFrontendAndRedactsCause() throws Exception {
    try (MockedConstruction<DorisFrontendClient> frontends =
        mockConstruction(
            DorisFrontendClient.class,
            (frontend, context) ->
                when(frontend.getTableSchema("db", "table"))
                    .thenThrow(new IllegalStateException("test-secret")))) {
      Identifier identifier = Identifier.of(new String[] {"db"}, "table");
      DorisConfig config = new DorisConfig();
      IllegalArgumentException failure =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  DorisHybridScanBuilder35.matchesPhysicalSchema(
                      identifier, new StructType(), config));
      assertFalse(failure.toString().contains("test-secret"));
      assertNull(failure.getCause());
      verify(frontends.constructed().get(0)).close();
    }
  }

  @Test
  void testJdbcOnlyProjectionsSkipNativeValidation() {
    StructType schema =
        new StructType()
            .add("EVENT_TIME", DataTypes.TimestampType)
            .add("local_time", DataTypes.TimestampNTZType);
    for (StructType required :
        List.of(
            new StructType(),
            new StructType().add("event_time", DataTypes.TimestampType),
            new StructType().add("local_time", DataTypes.TimestampNTZType))) {
      DorisHybridScanBuilder35 builder = builder(schema);
      builder.pruneColumns(required);
      assertJdbcOnly(builder);
      verify(jdbcBuilder).pruneColumns(required);
      verify(nativeBuilder, never()).pruneColumns(any());
    }
  }

  @ParameterizedTest(name = "nativeRejects={0}")
  @ValueSource(booleans = {true, false})
  void testPredicatesRejectedByEitherDelegateRemainResidual(boolean nativeRejects) {
    DorisHybridScanBuilder35 builder = builder(new StructType());
    Predicate supported = predicate("id", 1);
    Predicate residual = predicate("name", "one");
    SupportsPushDownV2Filters rejecting = nativeRejects ? nativeBuilder : jdbcBuilder;
    when(rejecting.pushPredicates(any())).thenReturn(new Predicate[] {residual});
    assertArrayEquals(
        new Predicate[] {residual}, builder.pushPredicates(new Predicate[] {supported, residual}));
    assertArrayEquals(new Predicate[] {supported}, builder.pushedPredicates());
    verify(jdbcBuilder).pushPredicates(new Predicate[] {supported, residual});
    verify(nativeBuilder)
        .pushPredicates(
            nativeRejects ? new Predicate[] {supported, residual} : new Predicate[] {supported});
    StructType required = new StructType().add("id", DataTypes.IntegerType);
    builder.pruneColumns(required);
    verify(nativeBuilder).pruneColumns(required);
    verify(jdbcBuilder).pruneColumns(required);
    Scan scan = mock(Scan.class);
    when(schemaMatches.getAsBoolean()).thenReturn(true);
    when(nativeBuilder.build()).thenReturn(scan);
    assertSame(scan, builder.build());
  }

  @Test
  void testIncompatibleSchemaKeepsJdbcProjection() {
    StructType required = new StructType().add("id", DataTypes.IntegerType);
    DorisHybridScanBuilder35 builder = builder(required);
    builder.pruneColumns(required);
    assertSame(jdbcScan, builder.build());
    verify(schemaMatches).getAsBoolean();
    verify(jdbcBuilder).pruneColumns(required);
  }

  @Test
  void testLimitRoutesToJdbcAndOffsetDoesNotMakeLimitNonpositive() {
    DorisHybridScanBuilder35 builder = builder(new StructType());
    when(jdbcBuilder.pushLimit(10)).thenReturn(true);
    assertTrue(builder.pushLimit(10));
    assertFalse(builder.pushOffset(10));
    verify(jdbcBuilder, never()).pushOffset(10);
    assertJdbcOnly(builder);
  }

  @Test
  void testAcceptedAggregateUsesJdbc() {
    DorisHybridScanBuilder35 builder = builder(new StructType());
    when(jdbcBuilder.pushAggregation(null)).thenReturn(true);
    assertTrue(builder.pushAggregation(null));
    assertJdbcOnly(builder);
  }

  @Test
  void testTimestampPredicateRemainsResidualBeforeScanSelection() {
    DorisHybridScanBuilder35 builder =
        builder(new StructType().add("event_time", DataTypes.TimestampType));
    Predicate timestamp = predicate("event_time", Timestamp.valueOf("2026-01-01 00:00:00"));
    Predicate ordinary = predicate("id", 1);
    Predicate nullCheck =
        new Predicate("IS_NOT_NULL", new Expression[] {Expressions.column("event_time")});
    assertArrayEquals(
        new Predicate[] {timestamp},
        builder.pushPredicates(new Predicate[] {timestamp, ordinary, nullCheck}));
    Predicate[] pushed = new Predicate[] {ordinary, nullCheck};
    verify(nativeBuilder).pushPredicates(pushed);
    verify(jdbcBuilder).pushPredicates(pushed);
    assertArrayEquals(pushed, builder.pushedPredicates());
  }

  private void assertJdbcOnly(DorisHybridScanBuilder35 builder) {
    assertSame(jdbcScan, builder.build());
    verifyNoInteractions(schemaMatches);
  }

  private DorisHybridScanBuilder35 builder(StructType schema) {
    when(jdbcBuilder.build()).thenReturn(jdbcScan);
    when(nativeBuilder.pushPredicates(any(Predicate[].class))).thenReturn(new Predicate[0]);
    when(jdbcBuilder.pushPredicates(any(Predicate[].class))).thenReturn(new Predicate[0]);
    return new DorisHybridScanBuilder35(nativeBuilder, jdbcBuilder, schema, schemaMatches);
  }

  private static Predicate predicate(String column, Object value) {
    return new Predicate(
        "=", new Expression[] {Expressions.column(column), Expressions.literal(value)});
  }
}
