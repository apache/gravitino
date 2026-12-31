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
package org.apache.gravitino.catalog.oceanbase.operation;

import java.sql.Connection;
import java.sql.Driver;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Collections;
import java.util.List;
import java.util.stream.Stream;
import javax.sql.DataSource;
import org.apache.commons.dbcp2.BasicDataSource;
import org.apache.gravitino.catalog.jdbc.JdbcColumn;
import org.apache.gravitino.catalog.jdbc.JdbcTable;
import org.apache.gravitino.catalog.jdbc.converter.JdbcColumnDefaultValueConverter;
import org.apache.gravitino.catalog.jdbc.converter.JdbcExceptionConverter;
import org.apache.gravitino.catalog.jdbc.converter.JdbcTypeConverter;
import org.apache.gravitino.catalog.jdbc.utils.ConnectionCountingDataSource;
import org.apache.gravitino.catalog.oceanbase.converter.OceanBaseColumnDefaultValueConverter;
import org.apache.gravitino.catalog.oceanbase.converter.OceanBaseTypeConverter;
import org.apache.gravitino.exceptions.GravitinoRuntimeException;
import org.apache.gravitino.rel.TableChange;
import org.apache.gravitino.rel.expressions.distributions.Distributions;
import org.apache.gravitino.rel.expressions.literals.Literals;
import org.apache.gravitino.rel.expressions.transforms.Transforms;
import org.apache.gravitino.rel.indexes.Indexes;
import org.apache.gravitino.rel.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InOrder;
import org.mockito.Mockito;

public class TestOceanBaseTableOperationsSqlGeneration {

  private static class TestableOceanBaseTableOperations extends OceanBaseTableOperations {
    public TestableOceanBaseTableOperations() {
      super.exceptionMapper = new JdbcExceptionConverter();
      super.typeConverter = new OceanBaseTypeConverter();
      super.columnDefaultValueConverter = new JdbcColumnDefaultValueConverter();
    }

    private TestableOceanBaseTableOperations(ConnectionCountingDataSource connections) {
      this();
      dataSource = connections.dataSource();
    }

    public String createTableSql(String tableName, JdbcColumn[] columns) {
      return generateCreateTableSql(
          tableName,
          columns,
          "comment",
          Collections.emptyMap(),
          Transforms.EMPTY_TRANSFORM,
          Distributions.NONE,
          Indexes.EMPTY_INDEXES);
    }
  }

  @Test
  void testUnsupportedPropertyChanges() {
    TestableOceanBaseTableOperations ops = operationsWithTable();
    Assertions.assertThrows(
        UnsupportedOperationException.class,
        () ->
            ops.generateAlterTableSql("database", "test_table", TableChange.removeProperty("key")));
  }

  @Test
  void testInvalidTypeInLaterChangeDoesNotExecuteEarlierStatements() {
    for (TableChange invalid :
        List.of(
            TableChange.addColumn(new String[] {"flag"}, Types.BooleanType.get()),
            TableChange.updateColumnType(new String[] {"col1"}, Types.VarCharType.of(0)))) {
      ConnectionCountingDataSource connections = new ConnectionCountingDataSource();
      TestableOceanBaseTableOperations ops =
          operationsWithTable(column("old comment"), connections);
      Assertions.assertThrows(
          IllegalArgumentException.class,
          () ->
              ops.alterTable(
                  "database", "test_table", TableChange.updateComment("changed"), invalid));
      Assertions.assertTrue(
          connections.executedSql().isEmpty(), connections.executedSql().toString());
    }
  }

  @Test
  void testBinaryColumnDeclarations() {
    TestableOceanBaseTableOperations ops = operationsWithTable();
    JdbcColumn column =
        JdbcColumn.builder().withName("payload").withType(Types.BinaryType.get()).build();
    String create = ops.createTableSql("test_table", new JdbcColumn[] {column});
    String alter =
        ops.generateAlterTableSql(
            "database",
            "test_table",
            TableChange.addColumn(new String[] {"payload"}, Types.BinaryType.get()));
    Assertions.assertTrue(create.contains("`payload` longblob"), create);
    Assertions.assertTrue(alter.contains("`payload` longblob"), alter);
  }

  @ParameterizedTest
  @MethodSource("comments")
  void testCreateEscapesTableAndColumnComments(String comment, String escaped) {
    TestableOceanBaseTableOperations ops = new TestableOceanBaseTableOperations();
    String sql =
        ops.generateCreateTableSql(
            "test_table",
            new JdbcColumn[] {column(comment)},
            comment,
            Collections.emptyMap(),
            Transforms.EMPTY_TRANSFORM,
            Distributions.NONE,
            Indexes.EMPTY_INDEXES);

    Assertions.assertTrue(sql.contains("COMMENT '" + escaped + "' "), sql);
    Assertions.assertTrue(sql.endsWith("COMMENT='" + escaped + "';"), sql);
  }

  @ParameterizedTest
  @MethodSource("comments")
  void testUpdateTableCommentEscapesLiteral(String comment, String escaped) {
    TestableOceanBaseTableOperations ops = operationsWithTable();
    String sql =
        ops.generateAlterTableSql("database", "test_table", TableChange.updateComment(comment));

    Assertions.assertEquals("ALTER TABLE `test_table`\nCOMMENT '" + escaped + "';", sql);
  }

  @Test
  void testClearTableCommentWithNull() {
    TestableOceanBaseTableOperations ops = operationsWithTable();
    String sql =
        ops.generateAlterTableSql("database", "test_table", TableChange.updateComment(null));

    Assertions.assertEquals("ALTER TABLE `test_table`\nCOMMENT '';", sql);
  }

  @ParameterizedTest
  @MethodSource("comments")
  void testAddColumnEscapesComment(String comment, String escaped) {
    TestableOceanBaseTableOperations ops = operationsWithTable();
    String sql =
        ops.generateAlterTableSql(
            "database",
            "test_table",
            TableChange.addColumn(new String[] {"new_col"}, Types.IntegerType.get(), comment));

    Assertions.assertTrue(sql.contains("COMMENT '" + escaped + "' "), sql);
  }

  @ParameterizedTest
  @MethodSource("comments")
  void testModifyColumnEscapesComment(String comment, String escaped) {
    TestableOceanBaseTableOperations ops = operationsWithTable();
    String sql =
        ops.generateAlterTableSql(
            "database",
            "test_table",
            TableChange.updateColumnComment(new String[] {"col1"}, comment));

    Assertions.assertTrue(sql.contains("MODIFY COLUMN `col1`"), sql);
    Assertions.assertTrue(sql.contains("COMMENT '" + escaped + "' "), sql);
  }

  @ParameterizedTest
  @ValueSource(strings = {"0", "1"})
  void testPurgeBypassesRecycleBin(String state) throws SQLException {
    Connection connection = Mockito.mock(Connection.class);
    Statement statement = Mockito.mock(Statement.class);
    OceanBaseTableOperations ops = purgeOperations(connection, statement, state);

    Assertions.assertTrue(ops.purge("database", "test_table"));

    InOrder order = Mockito.inOrder(statement, connection);
    if ("1".equals(state)) {
      order.verify(statement).executeUpdate("SET SESSION recyclebin = OFF");
    }
    order.verify(statement).executeUpdate("DROP TABLE `test_table`");
    if ("1".equals(state)) {
      order.verify(statement).executeUpdate("SET SESSION recyclebin = ON");
    } else {
      Mockito.verify(statement, Mockito.times(1)).executeUpdate(Mockito.anyString());
    }
    order.verify(connection).close();
  }

  @ParameterizedTest
  @ValueSource(strings = {"1", "unknown"})
  void testPurgeRejectsUnavailableBypass(String state) throws SQLException {
    Connection connection = Mockito.mock(Connection.class);
    Statement statement = Mockito.mock(Statement.class);
    OceanBaseTableOperations ops = purgeOperations(connection, statement, state);
    Mockito.when(statement.executeUpdate("SET SESSION recyclebin = OFF"))
        .thenThrow(new SQLException());

    Assertions.assertThrows(
        UnsupportedOperationException.class, () -> ops.purge("database", "test_table"));
    Mockito.verify(statement, Mockito.never()).executeUpdate("DROP TABLE `test_table`");
    Mockito.verify(connection).close();
  }

  @Test
  void testPurgeDiscardsSessionOnRestoreFailure() throws SQLException {
    Connection connection = Mockito.mock(Connection.class);
    Statement statement = Mockito.mock(Statement.class);
    OceanBaseTableOperations ops = purgeOperations(connection, statement, "1");
    Mockito.when(statement.executeUpdate("SET SESSION recyclebin = ON"))
        .thenThrow(new SQLException("restore failed"));

    Assertions.assertTrue(ops.purge("database", "test_table"));
    Mockito.verify(connection).abort(Mockito.any());
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testPurgeInvalidatesPooledSessionWhenAbortFails(boolean dropSucceeds) throws SQLException {
    Driver driver = Mockito.mock(Driver.class);
    Connection validation = Mockito.mock(Connection.class);
    Connection damaged = Mockito.mock(Connection.class);
    Connection fresh = Mockito.mock(Connection.class);
    Mockito.when(validation.isValid(Mockito.anyInt())).thenReturn(true);
    Mockito.when(driver.connect(Mockito.anyString(), Mockito.any()))
        .thenReturn(validation, damaged, fresh);
    Statement statement = Mockito.mock(Statement.class);
    mockPurgeSession(damaged, statement, "1");
    Mockito.when(statement.executeUpdate("SET SESSION recyclebin = ON"))
        .thenThrow(new SQLException("restore failed"));
    Mockito.doThrow(new SQLException("abort failed")).when(damaged).abort(Mockito.any());

    try (BasicDataSource pool = new BasicDataSource()) {
      pool.setDriver(driver);
      pool.setUrl("jdbc:mock:oceanbase");
      pool.setMaxTotal(1);
      pool.setTestOnBorrow(false);
      OceanBaseTableOperations ops = purgeOperations(pool);
      if (dropSucceeds) {
        Assertions.assertTrue(ops.purge("database", "test_table"));
      } else {
        SQLException dropFailure = new SQLException("drop failed");
        Mockito.when(statement.executeUpdate("DROP TABLE `test_table`")).thenThrow(dropFailure);
        GravitinoRuntimeException failure =
            Assertions.assertThrows(
                GravitinoRuntimeException.class, () -> ops.purge("database", "test_table"));
        Assertions.assertSame(dropFailure, failure.getCause());
      }
      Mockito.verify(damaged).abort(Mockito.any());
      Mockito.verify(damaged).close();
      Assertions.assertEquals(0, pool.getNumActive());
      Assertions.assertEquals(0, pool.getNumIdle());
      Mockito.when(fresh.getCatalog()).thenReturn("fresh");
      try (Connection next = pool.getConnection()) {
        Assertions.assertEquals("fresh", next.getCatalog());
      }
    }
  }

  @Test
  void testPurgePreservesDropFailureWhenRestoreFails() throws SQLException {
    Connection connection = Mockito.mock(Connection.class);
    Statement statement = Mockito.mock(Statement.class);
    OceanBaseTableOperations ops = purgeOperations(connection, statement, "1");
    SQLException dropFailure = new SQLException("drop failed");
    Mockito.when(statement.executeUpdate("DROP TABLE `test_table`")).thenThrow(dropFailure);
    Mockito.when(statement.executeUpdate("SET SESSION recyclebin = ON"))
        .thenThrow(new SQLException("restore failed"));

    GravitinoRuntimeException failure =
        Assertions.assertThrows(
            GravitinoRuntimeException.class, () -> ops.purge("database", "test_table"));
    Assertions.assertSame(dropFailure, failure.getCause());
    Mockito.verify(connection).abort(Mockito.any());
  }

  @Test
  void testDropStillExecutesDropTable() {
    ConnectionCountingDataSource connections = new ConnectionCountingDataSource();
    TestableOceanBaseTableOperations ops = new TestableOceanBaseTableOperations(connections);

    Assertions.assertTrue(ops.drop("database", "test_table"));

    Assertions.assertEquals(List.of("DROP TABLE `test_table`"), connections.executedSql());
    Assertions.assertEquals(0, connections.borrowed());
  }

  @Test
  public void testCreateTableWithEmptyStringDefaultValue() {
    TestableOceanBaseTableOperations ops = new TestableOceanBaseTableOperations();
    String tableName = "test_table";
    JdbcColumn col1 =
        JdbcColumn.builder()
            .withName("col1")
            .withType(Types.VarCharType.of(255))
            .withNullable(false)
            .withDefaultValue(Literals.of("", Types.VarCharType.of(255)))
            .build();

    String sql = ops.createTableSql(tableName, new JdbcColumn[] {col1});
    JdbcColumnDefaultValueConverter converter = new JdbcColumnDefaultValueConverter();
    Assertions.assertTrue(
        sql.contains("DEFAULT " + converter.fromGravitino(col1.defaultValue())),
        "Should contain DEFAULT '' but was: " + sql);
  }

  @Test
  public void testCreateTableWithNonEmptyStringDefaultValue() {
    TestableOceanBaseTableOperations ops = new TestableOceanBaseTableOperations();
    String tableName = "test_table";
    JdbcColumn col1 =
        JdbcColumn.builder()
            .withName("col1")
            .withType(Types.VarCharType.of(255))
            .withNullable(false)
            .withDefaultValue(Literals.of("abc", Types.VarCharType.of(255)))
            .build();

    String sql = ops.createTableSql(tableName, new JdbcColumn[] {col1});
    JdbcColumnDefaultValueConverter converter = new JdbcColumnDefaultValueConverter();
    Assertions.assertTrue(
        sql.contains("DEFAULT " + converter.fromGravitino(col1.defaultValue())),
        "Should contain DEFAULT value but was: " + sql);
  }

  @ParameterizedTest
  @ValueSource(
      strings = {"0", "-123.4500", "0001.2300", "12345678901234567890123456789012345.6789"})
  void testAlterPreservesWideDecimalDefault(String value) {
    TestableOceanBaseTableOperations ops = operationsWithTable(wideDecimal(value));
    String[] name = {"amount"};
    String definition = " decimal(39,4) NOT NULL DEFAULT " + value + " ";
    Assertions.assertEquals(
        "ALTER TABLE `test_table`\nCHANGE COLUMN `amount` `total`" + definition + ";",
        ops.generateAlterTableSql(
            "database", "test_table", TableChange.renameColumn(name, "total")));
    Assertions.assertEquals(
        "ALTER TABLE `test_table`\nMODIFY COLUMN `amount`" + definition + "FIRST;",
        ops.generateAlterTableSql(
            "database",
            "test_table",
            TableChange.updateColumnPosition(name, TableChange.ColumnPosition.first())));
    Assertions.assertEquals(
        "ALTER TABLE `test_table`\nMODIFY COLUMN `amount`" + definition + "COMMENT 'price' ;",
        ops.generateAlterTableSql(
            "database", "test_table", TableChange.updateColumnComment(name, "price")));
  }

  @Test
  void testAlterRejectsNonNumericWideDecimalDefault() {
    TestableOceanBaseTableOperations ops = operationsWithTable(wideDecimal("0 + 1"));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            ops.generateAlterTableSql(
                "database",
                "test_table",
                TableChange.renameColumn(new String[] {"amount"}, "total")));
  }

  @Test
  void testUnparsedDecimalDefaultIsOnlyRestatedForExistingColumns() {
    JdbcColumn column = wideDecimal("0");
    TestableOceanBaseTableOperations ops = operationsWithTable(column);
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> ops.createTableSql("test_table", new JdbcColumn[] {column}));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            ops.generateAlterTableSql(
                "database",
                "test_table",
                TableChange.updateColumnDefaultValue(
                    new String[] {"amount"}, column.defaultValue())));
  }

  private static JdbcColumn wideDecimal(String value) {
    JdbcTypeConverter.JdbcTypeBean type = new JdbcTypeConverter.JdbcTypeBean("decimal");
    type.setColumnSize(39);
    type.setScale(4);
    return JdbcColumn.builder()
        .withName("amount")
        .withType(new OceanBaseTypeConverter().toGravitino(type))
        .withNullable(false)
        .withDefaultValue(
            new OceanBaseColumnDefaultValueConverter().toGravitino(type, value, false, false))
        .build();
  }

  private static JdbcColumn column(String comment) {
    return JdbcColumn.builder()
        .withName("col1")
        .withType(Types.IntegerType.get())
        .withNullable(true)
        .withComment(comment)
        .build();
  }

  private static TestableOceanBaseTableOperations operationsWithTable() {
    return operationsWithTable(column("old comment"));
  }

  private static TestableOceanBaseTableOperations operationsWithTable(JdbcColumn column) {
    return operationsWithTable(column, new ConnectionCountingDataSource());
  }

  private static TestableOceanBaseTableOperations operationsWithTable(
      JdbcColumn column, ConnectionCountingDataSource connections) {
    JdbcTable table =
        JdbcTable.builder()
            .withName("test_table")
            .withComment("old comment")
            .withColumns(new JdbcColumn[] {column})
            .build();
    return new TestableOceanBaseTableOperations(connections) {
      /** Returns the table fixture without accessing a database. */
      @Override
      public JdbcTable load(String databaseName, String tableName) {
        Assertions.assertEquals("database", databaseName);
        Assertions.assertEquals("test_table", tableName);
        return table;
      }
    };
  }

  private static Stream<Arguments> comments() {
    return Stream.of(
        Arguments.of("customer's id", "customer''s id"),
        Arguments.of("C:\\new\\trailing\\", "C:\\\\new\\\\trailing\\\\"),
        Arguments.of("backslash\\'quote; --", "backslash\\\\''quote; --"),
        Arguments.of("line1\n中文 \"double\"", "line1\n中文 \"double\""));
  }

  private static OceanBaseTableOperations purgeOperations(
      Connection connection, Statement statement, String state) throws SQLException {
    DataSource source = Mockito.mock(DataSource.class);
    Mockito.when(source.getConnection()).thenReturn(connection);
    mockPurgeSession(connection, statement, state);
    return purgeOperations(source);
  }

  private static void mockPurgeSession(Connection connection, Statement statement, String state)
      throws SQLException {
    ResultSet result = Mockito.mock(ResultSet.class);
    Mockito.when(connection.createStatement()).thenReturn(statement);
    PreparedStatement query = Mockito.mock(PreparedStatement.class);
    ResultSet table = Mockito.mock(ResultSet.class);
    Mockito.when(connection.prepareStatement(Mockito.anyString())).thenReturn(query);
    Mockito.when(query.executeQuery()).thenReturn(table);
    Mockito.when(table.next()).thenReturn(true, false);
    Mockito.when(table.getString("TABLE_TYPE")).thenReturn("BASE TABLE");
    Mockito.when(table.getString("ENGINE")).thenReturn("InnoDB");
    Mockito.when(statement.executeQuery("SELECT @@SESSION.recyclebin")).thenReturn(result);
    Mockito.when(result.next()).thenReturn(true);
    Mockito.when(result.getString(1)).thenReturn(state);
  }

  private static OceanBaseTableOperations purgeOperations(DataSource source) {
    OceanBaseTableOperations ops = new OceanBaseTableOperations();
    ops.initialize(
        source,
        new JdbcExceptionConverter(),
        new OceanBaseTypeConverter(),
        new JdbcColumnDefaultValueConverter(),
        Collections.emptyMap());
    return ops;
  }
}
