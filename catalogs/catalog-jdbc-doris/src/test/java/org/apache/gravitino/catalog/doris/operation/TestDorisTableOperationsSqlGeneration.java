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
package org.apache.gravitino.catalog.doris.operation;

import static org.apache.gravitino.catalog.doris.DorisTablePropertiesMetadata.LIGHT_SCHEMA_CHANGE;
import static org.apache.gravitino.catalog.doris.DorisTablePropertiesMetadata.REPLICATION_ALLOCATION;
import static org.apache.gravitino.catalog.doris.DorisTablePropertiesMetadata.REPLICATION_FACTOR;
import static org.apache.gravitino.rel.Column.DEFAULT_VALUE_NOT_SET;
import static org.apache.gravitino.rel.Column.DEFAULT_VALUE_OF_CURRENT_TIMESTAMP;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import javax.sql.DataSource;
import org.apache.gravitino.catalog.doris.converter.DorisColumnDefaultValueConverter;
import org.apache.gravitino.catalog.doris.converter.DorisExceptionConverter;
import org.apache.gravitino.catalog.doris.converter.DorisTypeConverter;
import org.apache.gravitino.catalog.jdbc.JdbcColumn;
import org.apache.gravitino.catalog.jdbc.JdbcTable;
import org.apache.gravitino.catalog.jdbc.converter.JdbcExceptionConverter;
import org.apache.gravitino.rel.TableChange;
import org.apache.gravitino.rel.expressions.Expression;
import org.apache.gravitino.rel.expressions.NamedReference;
import org.apache.gravitino.rel.expressions.UnparsedExpression;
import org.apache.gravitino.rel.expressions.distributions.Distribution;
import org.apache.gravitino.rel.expressions.distributions.Distributions;
import org.apache.gravitino.rel.expressions.literals.Literal;
import org.apache.gravitino.rel.expressions.literals.Literals;
import org.apache.gravitino.rel.expressions.transforms.Transforms;
import org.apache.gravitino.rel.indexes.Index;
import org.apache.gravitino.rel.indexes.Indexes;
import org.apache.gravitino.rel.types.Type;
import org.apache.gravitino.rel.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

public class TestDorisTableOperationsSqlGeneration {

  private static class TestableDorisTableOperations extends DorisTableOperations {
    private JdbcTable tableForAlter =
        JdbcTable.builder().withName("test_table").withIndexes(Indexes.EMPTY_INDEXES).build();

    public TestableDorisTableOperations() {
      this("doris-3.0.6.2-rc01-910c4249c5");
    }

    public TestableDorisTableOperations(String dorisVersion) {
      super.exceptionMapper = new JdbcExceptionConverter();
      super.typeConverter = new DorisTypeConverter();
      super.columnDefaultValueConverter = new DorisColumnDefaultValueConverter();
      try {
        super.dataSource = mockVersionDataSource(dorisVersion);
      } catch (Exception e) {
        throw new RuntimeException(e);
      }
    }

    private JdbcColumn readColumn(ResultSet row) throws SQLException {
      return getBasicJdbcColumnInfo(row).build();
    }

    void setExceptionConverter(JdbcExceptionConverter converter) {
      super.exceptionMapper = converter;
    }

    public void setDataSource(DataSource dataSource) {
      super.dataSource = dataSource;
    }

    public String createTableSql(
        String tableName, JdbcColumn[] columns, Distribution distribution) {
      return createTableSql(tableName, columns, distribution, "comment");
    }

    public String createTableSql(
        String tableName, JdbcColumn[] columns, Distribution distribution, String comment) {
      return generateCreateTableSql(
          tableName,
          columns,
          comment,
          Collections.emptyMap(),
          Transforms.EMPTY_TRANSFORM,
          distribution,
          Indexes.EMPTY_INDEXES);
    }

    public String alterTableSql(String tableName, TableChange... changes) {
      return generateAlterTableSql("database", tableName, changes);
    }

    /**
     * Generates SQL for updating the given column type.
     *
     * @param column the current JDBC column
     * @param newType the requested Gravitino type
     * @return the generated ALTER TABLE SQL
     */
    public String updateColumnTypeSql(JdbcColumn column, Type newType) {
      setTableForAlter(
          JdbcTable.builder()
              .withName("test_table")
              .withColumns(new JdbcColumn[] {column})
              .build());
      return alterTableSql(
          "test_table", TableChange.updateColumnType(new String[] {column.name()}, newType));
    }

    void setTableForAlter(JdbcTable table) {
      this.tableForAlter = table;
    }

    @Override
    protected JdbcTable getOrCreateTable(
        String databaseName, String tableName, JdbcTable lazyLoadCreateTable) {
      return tableForAlter;
    }

    public String createTableSqlWithIndexes(
        String tableName, JdbcColumn[] columns, Distribution distribution, Index[] indexes) {
      return generateCreateTableSql(
          tableName,
          columns,
          "comment",
          Collections.emptyMap(),
          Transforms.EMPTY_TRANSFORM,
          distribution,
          indexes);
    }

    List<Index> indexes(Connection connection, String databaseName, String tableName)
        throws SQLException {
      return getIndexes(connection, databaseName, tableName);
    }
  }

  @Test
  void testExpressionDefaultAndComputedColumn() throws SQLException {
    TestableDorisTableOperations operations = new TestableDorisTableOperations();
    ResultSet row = Mockito.mock(ResultSet.class);
    Mockito.when(row.getString("COLUMN_NAME")).thenReturn("counter");
    Mockito.when(row.getString("TYPE_NAME")).thenReturn("int");
    Mockito.when(row.getString("IS_GENERATEDCOLUMN")).thenReturn("YES");
    Mockito.when(row.getString("COLUMN_DEF")).thenReturn("(1 + 2)", (String) null);
    JdbcColumn withDefault = operations.readColumn(row);
    Assertions.assertFalse(withDefault.generated());
    Assertions.assertEquals(UnparsedExpression.of("(1 + 2)"), withDefault.defaultValue());
    JdbcColumn computed = operations.readColumn(row);
    Assertions.assertTrue(computed.generated());
    Assertions.assertEquals(JdbcColumn.DEFAULT_VALUE_NOT_SET, computed.defaultValue());
  }

  /** Verifies a nullable column cannot be changed to not null, without querying server version. */
  @Test
  void testUnsupportedPropertyChanges() {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    Assertions.assertThrows(
        UnsupportedOperationException.class,
        () -> ops.alterTableSql("test_table", TableChange.removeProperty("key")));
  }

  @Test
  public void testUpdateColumnNullabilityRejectsNullableToNotNull() {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    DataSource versionDataSource = Mockito.mock(DataSource.class);
    ops.setDataSource(versionDataSource);
    JdbcColumn column =
        JdbcColumn.builder()
            .withName("col1")
            .withType(Types.VarCharType.of(64))
            .withNullable(true)
            .withDefaultValue(Literals.varcharLiteral(64, "owner's \"value\"\\path"))
            .build();
    ops.setTableForAlter(
        JdbcTable.builder().withName("test_table").withColumns(new JdbcColumn[] {column}).build());

    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                ops.alterTableSql(
                    "test_table",
                    TableChange.updateColumnNullability(new String[] {"col1"}, false)));
    Assertions.assertEquals(
        "Doris does not support changing nullable column col1 to not null", exception.getMessage());
    Mockito.verifyNoInteractions(versionDataSource);
  }

  /** Verifies string defaults and unchanged column attributes are preserved. */
  @Test
  public void testUpdateColumnTypePreservesStringDefaultAndColumnAttributes() {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    JdbcColumn column =
        JdbcColumn.builder()
            .withName("col1")
            .withType(Types.VarCharType.of(10))
            .withComment("comment")
            .withNullable(true)
            .withDefaultValue(Literals.of("seed", Types.VarCharType.of(10)))
            .build();

    Assertions.assertEquals(
        "ALTER TABLE `test_table`\n"
            + "MODIFY COLUMN `col1` varchar(20) NULL DEFAULT 'seed' COMMENT 'comment' ;",
        ops.updateColumnTypeSql(column, Types.VarCharType.of(20)));
  }

  /** Verifies numeric and current-timestamp defaults are preserved. */
  @Test
  public void testUpdateColumnTypePreservesNumericAndCurrentTimestampDefaults() {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    JdbcColumn numericColumn =
        JdbcColumn.builder()
            .withName("col1")
            .withType(Types.IntegerType.get())
            .withNullable(false)
            .withDefaultValue(Literals.integerLiteral(7))
            .build();
    JdbcColumn timestampColumn =
        JdbcColumn.builder()
            .withName("col1")
            .withType(Types.TimestampType.withoutTimeZone())
            .withNullable(false)
            .withDefaultValue(DEFAULT_VALUE_OF_CURRENT_TIMESTAMP)
            .build();

    Assertions.assertEquals(
        "ALTER TABLE `test_table`\nMODIFY COLUMN `col1` bigint NOT NULL DEFAULT 7 ;",
        ops.updateColumnTypeSql(numericColumn, Types.LongType.get()));
    Assertions.assertEquals(
        "ALTER TABLE `test_table`\n"
            + "MODIFY COLUMN `col1` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP ;",
        ops.updateColumnTypeSql(timestampColumn, Types.TimestampType.withoutTimeZone(6)));
  }

  /** Verifies quoted string defaults use Doris MODIFY COLUMN escaping. */
  @Test
  public void testUpdateColumnTypeUsesDorisModifyEscapingForQuotedDefaults() {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    Literal<?> defaultValue = Literals.of("owner's \"value\"\\path", Types.VarCharType.of(32));
    JdbcColumn column =
        JdbcColumn.builder()
            .withName("col1")
            .withType(Types.VarCharType.of(32))
            .withNullable(false)
            .withDefaultValue(defaultValue)
            .build();

    String sql = ops.updateColumnTypeSql(column, Types.VarCharType.of(64));

    Assertions.assertTrue(
        sql.contains(
            "DEFAULT "
                + new DorisColumnDefaultValueConverter()
                    .fromGravitinoForModifyColumn(defaultValue, true, true)),
        sql);
  }

  /**
   * Verifies nullability and position changes use the same default encoding as MODIFY COLUMN.
   *
   * @param version the Doris version
   */
  @ParameterizedTest
  @ValueSource(strings = {"1.2.7", "2.1.0", "3.0.6.2", "4.0.6"})
  public void testNullabilityAndPositionPreserveEscapedDefaults(String version) throws Exception {
    for (String value : new String[] {"O'Brien", "a\"\"b", "\\path", "trailing\\"}) {
      TestableDorisTableOperations ops = new TestableDorisTableOperations(version);
      DataSource versionDataSource = mockVersionDataSource(version);
      ops.setDataSource(versionDataSource);
      JdbcColumn column =
          JdbcColumn.builder()
              .withName("col1")
              .withType(Types.VarCharType.of(64))
              .withNullable(false)
              .withComment("column comment")
              .withDefaultValue(Literals.varcharLiteral(64, value))
              .build();
      ops.setTableForAlter(
          JdbcTable.builder()
              .withName("test_table")
              .withColumns(new JdbcColumn[] {column})
              .build());

      String sql =
          ops.alterTableSql(
              "test_table",
              TableChange.updateColumnNullability(new String[] {"col1"}, true),
              TableChange.updateColumnPosition(
                  new String[] {"col1"}, TableChange.ColumnPosition.first()),
              TableChange.updateColumnType(new String[] {"col1"}, Types.VarCharType.of(128)));

      boolean isDoris3x = version.startsWith("3.");
      String expectedDefault =
          new DorisColumnDefaultValueConverter()
              .fromGravitinoForModifyColumn(column.defaultValue(), isDoris3x, isDoris3x);
      Assertions.assertEquals(
          "ALTER TABLE `test_table`\n"
              + "MODIFY COLUMN `col1` varchar(64) NULL DEFAULT "
              + expectedDefault
              + " COMMENT 'column comment' ,\n"
              + "MODIFY COLUMN `col1` varchar(64) NOT NULL DEFAULT "
              + expectedDefault
              + " COMMENT 'column comment' FIRST,\n"
              + "MODIFY COLUMN `col1` varchar(128) NOT NULL DEFAULT "
              + expectedDefault
              + " COMMENT 'column comment' ;",
          sql);
      if (value.contains("\\") || value.contains("\"")) {
        Mockito.verify(versionDataSource, Mockito.times(1)).getConnection();
      } else {
        Mockito.verifyNoInteractions(versionDataSource);
      }
    }
  }

  /** Verifies ordinary defaults do not add a version query for nullability or position changes. */
  @Test
  public void testNullabilityAndPositionSkipVersionLookupForPlainDefaults() {
    for (Expression defaultValue :
        new Expression[] {DEFAULT_VALUE_NOT_SET, Literals.NULL, Literals.integerLiteral(7)}) {
      TestableDorisTableOperations ops = new TestableDorisTableOperations();
      DataSource versionDataSource = Mockito.mock(DataSource.class);
      ops.setDataSource(versionDataSource);
      JdbcColumn column =
          JdbcColumn.builder()
              .withName("col1")
              .withType(Types.IntegerType.get())
              .withDefaultValue(defaultValue)
              .build();
      ops.setTableForAlter(
          JdbcTable.builder()
              .withName("test_table")
              .withColumns(new JdbcColumn[] {column})
              .build());
      String sql =
          ops.alterTableSql(
              "test_table",
              TableChange.updateColumnNullability(new String[] {"col1"}, true),
              TableChange.updateColumnPosition(
                  new String[] {"col1"}, TableChange.ColumnPosition.first()));
      String expectedDefault =
          DEFAULT_VALUE_NOT_SET.equals(defaultValue)
              ? ""
              : "DEFAULT " + (Literals.NULL.equals(defaultValue) ? "NULL" : "7") + " ";
      Assertions.assertTrue(
          sql.contains(
              "int NULL "
                  + expectedDefault
                  + ",\nMODIFY COLUMN `col1` int NULL "
                  + expectedDefault
                  + "FIRST;"),
          sql);
      Mockito.verifyNoInteractions(versionDataSource);
    }
  }

  /** Verifies native unparsed defaults pass through without interpretation. */
  @Test
  public void testUpdateColumnTypePassesThroughUnparsedDefault() {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    JdbcColumn column =
        JdbcColumn.builder()
            .withName("col1")
            .withType(Types.DateType.get())
            .withNullable(false)
            .withDefaultValue(UnparsedExpression.of("CURRENT_DATE"))
            .build();

    Assertions.assertTrue(
        ops.updateColumnTypeSql(column, Types.DateType.get()).contains("DEFAULT CURRENT_DATE"),
        "Native default expression should pass through unchanged");
  }

  /** Verifies explicit NULL and an unset default remain distinct in generated SQL. */
  @Test
  public void testUpdateColumnTypePreservesNullAndUnsetDefaultDistinction() {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    JdbcColumn nullDefault =
        JdbcColumn.builder()
            .withName("col1")
            .withType(Types.IntegerType.get())
            .withNullable(true)
            .withDefaultValue(Literals.NULL)
            .build();
    JdbcColumn unsetDefault =
        JdbcColumn.builder()
            .withName("col1")
            .withType(Types.IntegerType.get())
            .withNullable(true)
            .withDefaultValue(DEFAULT_VALUE_NOT_SET)
            .build();

    Assertions.assertTrue(
        ops.updateColumnTypeSql(nullDefault, Types.LongType.get()).contains("NULL DEFAULT NULL ;"));
    Assertions.assertTrue(
        ops.updateColumnTypeSql(unsetDefault, Types.LongType.get()).contains("bigint NULL ;"));
  }

  /**
   * Verifies rejected nested-column changes follow the alter-table exception contract.
   *
   * @param change the nested-column change to reject
   */
  @ParameterizedTest
  @MethodSource("nestedColumnChanges")
  public void testRejectsNestedColumnName(TableChange change) {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();

    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class, () -> ops.alterTableSql("test_table", change));

    Assertions.assertEquals("Doris does not support nested column names.", exception.getMessage());
  }

  /** Verifies version lookup is cached across type changes in one ALTER request. */
  @Test
  public void testUpdateColumnTypeQueriesVersionOnceForAlterRequest() throws Exception {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    DataSource versionDataSource = mockVersionDataSource("doris-3.0.6.2-rc01-910c4249c5");
    ops.setDataSource(versionDataSource);
    JdbcColumn firstColumn =
        JdbcColumn.builder()
            .withName("col1")
            .withType(Types.VarCharType.of(32))
            .withDefaultValue(Literals.of("first\\value", Types.VarCharType.of(32)))
            .build();
    JdbcColumn secondColumn =
        JdbcColumn.builder()
            .withName("col2")
            .withType(Types.VarCharType.of(32))
            .withDefaultValue(Literals.of("second\"value", Types.VarCharType.of(32)))
            .build();
    ops.setTableForAlter(
        JdbcTable.builder()
            .withName("test_table")
            .withColumns(new JdbcColumn[] {firstColumn, secondColumn})
            .build());

    ops.alterTableSql(
        "test_table",
        TableChange.updateColumnType(new String[] {"col1"}, Types.VarCharType.of(64)),
        TableChange.updateColumnType(new String[] {"col2"}, Types.VarCharType.of(64)));

    Mockito.verify(versionDataSource, Mockito.times(1)).getConnection();
  }

  /** Verifies ADD and MODIFY changes share one version lookup in an ALTER request. */
  @Test
  public void testAddAndUpdateColumnTypeShareVersionLookup() throws Exception {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    DataSource versionDataSource = mockVersionDataSource("doris-3.0.6.2-rc01-910c4249c5");
    ops.setDataSource(versionDataSource);
    JdbcColumn existingColumn =
        JdbcColumn.builder()
            .withName("col1")
            .withType(Types.VarCharType.of(32))
            .withDefaultValue(Literals.of("existing\\value", Types.VarCharType.of(32)))
            .build();
    ops.setTableForAlter(
        JdbcTable.builder()
            .withName("test_table")
            .withColumns(new JdbcColumn[] {existingColumn})
            .build());

    ops.alterTableSql(
        "test_table",
        TableChange.addColumn(
            new String[] {"col2"},
            Types.VarCharType.of(32),
            Literals.of("added\\value", Types.VarCharType.of(32))),
        TableChange.updateColumnType(new String[] {"col1"}, Types.VarCharType.of(64)));

    Mockito.verify(versionDataSource, Mockito.times(1)).getConnection();
  }

  /**
   * Verifies DROP returns false for missing-table errors from different Doris versions.
   *
   * @param errorCode the JDBC error code returned by Doris
   * @throws SQLException if setting up the mocked JDBC connection fails
   */
  @ParameterizedTest
  @ValueSource(ints = {1051, 1105, 1109})
  public void testDropMissingTableReturnsFalse(int errorCode) throws SQLException {
    DataSource dataSource = Mockito.mock(DataSource.class);
    Connection connection = Mockito.mock(Connection.class);
    Statement statement = Mockito.mock(Statement.class);
    Mockito.when(dataSource.getConnection()).thenReturn(connection);
    Mockito.when(connection.createStatement()).thenReturn(statement);
    Mockito.when(statement.executeUpdate("DROP TABLE `no_such_table_xyz`"))
        .thenThrow(
            new SQLException(
                "errCode = 2, detailMessage = Unknown table 'no_such_table_xyz' in test_schema",
                "42S02",
                errorCode));

    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    ops.setDataSource(dataSource);
    ops.setExceptionConverter(new DorisExceptionConverter());

    Assertions.assertFalse(ops.drop("test_schema", "no_such_table_xyz"));
    Mockito.verify(connection).setCatalog("test_schema");
    Mockito.verify(statement).executeUpdate("DROP TABLE `no_such_table_xyz`");
    Mockito.verify(statement).close();
    Mockito.verify(connection).close();
  }

  @Test
  public void testCreateTableWithEmptyStringDefaultValue() {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    String tableName = "test_table";
    JdbcColumn col1 =
        JdbcColumn.builder()
            .withName("col1")
            .withType(Types.IntegerType.get())
            .withNullable(false)
            .withDefaultValue(Literals.of("", Types.VarCharType.of(255)))
            .build();
    // Doris requires distribution
    Distribution distribution = Distributions.hash(1, NamedReference.field("col1"));

    TestableDorisTableOperations mockOps = Mockito.spy(ops);
    Mockito.doAnswer(a -> a.getArgument(0))
        .when(mockOps)
        .appendNecessaryProperties(Mockito.anyMap());

    String sql = mockOps.createTableSql(tableName, new JdbcColumn[] {col1}, distribution);
    DorisColumnDefaultValueConverter converter = new DorisColumnDefaultValueConverter();
    Assertions.assertTrue(
        sql.contains("DEFAULT " + converter.fromGravitino(col1.defaultValue())),
        "Should contain an empty DEFAULT value but was: " + sql);
  }

  @Test
  public void testCreateTableWithNonEmptyStringDefaultValue() {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    String tableName = "test_table";
    JdbcColumn col1 =
        JdbcColumn.builder()
            .withName("col1")
            .withType(Types.IntegerType.get())
            .withNullable(false)
            .withDefaultValue(Literals.of("abc", Types.VarCharType.of(255)))
            .build();
    // Doris requires distribution
    Distribution distribution = Distributions.hash(1, NamedReference.field("col1"));

    TestableDorisTableOperations mockOps = Mockito.spy(ops);
    Mockito.doAnswer(a -> a.getArgument(0))
        .when(mockOps)
        .appendNecessaryProperties(Mockito.anyMap());

    String sql = mockOps.createTableSql(tableName, new JdbcColumn[] {col1}, distribution);
    DorisColumnDefaultValueConverter converter = new DorisColumnDefaultValueConverter();
    Assertions.assertTrue(
        sql.contains("DEFAULT " + converter.fromGravitino(col1.defaultValue())),
        "Should contain DEFAULT value but was: " + sql);
  }

  @Test
  public void testEscapeCommentsInGeneratedSql() {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    TestableDorisTableOperations mockOps = Mockito.spy(ops);
    Mockito.doAnswer(a -> a.getArgument(0))
        .when(mockOps)
        .appendNecessaryProperties(Mockito.anyMap());
    String tableComment = "owner\"; DROP TABLE marker; --";
    String columnComment = "owner's comment; DROP TABLE marker; --";
    JdbcColumn column =
        JdbcColumn.builder()
            .withName("col1")
            .withType(Types.IntegerType.get())
            .withComment(columnComment)
            .build();
    Distribution distribution = Distributions.hash(1, NamedReference.field("col1"));

    String createSql =
        mockOps.createTableSql("test_table", new JdbcColumn[] {column}, distribution, tableComment);
    Assertions.assertTrue(
        createSql.contains("COMMENT \"owner\"\"; DROP TABLE marker; --\""), createSql);
    Assertions.assertTrue(
        createSql.contains("COMMENT 'owner''s comment; DROP TABLE marker; --'"), createSql);

    String alterSql =
        mockOps.alterTableSql(
            "test_table", TableChange.updateColumnComment(new String[] {"col1"}, columnComment));
    Assertions.assertTrue(
        alterSql.contains("MODIFY COLUMN `col1` COMMENT 'owner''s comment; DROP TABLE marker; --'"),
        alterSql);
  }

  @Test
  public void testClearCommentsWithNull() {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();

    String columnSql =
        ops.alterTableSql(
            "test_table", TableChange.updateColumnComment(new String[] {"col1"}, null));
    Assertions.assertTrue(columnSql.contains("MODIFY COLUMN `col1` COMMENT ''"), columnSql);

    String tableSql = ops.alterTableSql("test_table", TableChange.updateComment(null));
    Assertions.assertTrue(tableSql.contains("MODIFY COMMENT \"\""), tableSql);
  }

  @Test
  public void testEscapeAddColumnCommentInGeneratedSql() {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    String comment = "owner\\'s \"comment\"; --";

    String alterSql =
        ops.alterTableSql(
            "test_table",
            TableChange.addColumn(new String[] {"col2"}, Types.IntegerType.get(), comment));

    Assertions.assertTrue(alterSql.contains("ADD COLUMN `col2`"), alterSql);
    Assertions.assertTrue(alterSql.contains("COMMENT 'owner\\\\''s \"comment\"; --'"), alterSql);
  }

  @Test
  public void testAddAutoIncrementColumnIsRejected() {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();

    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                ops.alterTableSql(
                    "test_table",
                    TableChange.addColumn(
                        new String[] {"id"},
                        Types.LongType.get(),
                        null,
                        TableChange.ColumnPosition.defaultPos(),
                        false,
                        true)));

    Assertions.assertEquals(
        "Doris does not support adding auto-increment column `id`; "
            + "define auto-increment columns when creating the table",
        exception.getMessage());
  }

  @Test
  public void testAddColumnDefaultValuesInGeneratedSql() {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();

    String numericDefaultSql =
        ops.alterTableSql(
            "test_table",
            TableChange.addColumn(
                new String[] {"col2"},
                Types.IntegerType.get(),
                "comment",
                TableChange.ColumnPosition.after("col1"),
                false,
                false,
                Literals.integerLiteral(7)));
    String nullDefaultSql =
        ops.alterTableSql(
            "test_table",
            TableChange.addColumn(
                new String[] {"col2"},
                Types.IntegerType.get(),
                null,
                TableChange.ColumnPosition.defaultPos(),
                true,
                false,
                Literals.NULL));
    String currentTimestampSql =
        ops.alterTableSql(
            "test_table",
            TableChange.addColumn(
                new String[] {"created_at"},
                Types.TimestampType.withoutTimeZone(),
                DEFAULT_VALUE_OF_CURRENT_TIMESTAMP));
    String unsetDefaultSql =
        ops.alterTableSql(
            "test_table",
            TableChange.addColumn(
                new String[] {"col2"},
                Types.IntegerType.get(),
                null,
                TableChange.ColumnPosition.defaultPos(),
                true,
                false,
                DEFAULT_VALUE_NOT_SET));

    Assertions.assertEquals(
        "ALTER TABLE `test_table`\n"
            + "ADD COLUMN `col2` int NOT NULL DEFAULT \"7\" COMMENT 'comment' AFTER `col1`;",
        numericDefaultSql);
    Assertions.assertEquals(
        "ALTER TABLE `test_table`\nADD COLUMN `col2` int DEFAULT NULL ;", nullDefaultSql);
    Assertions.assertEquals(
        "ALTER TABLE `test_table`\n"
            + "ADD COLUMN `created_at` datetime DEFAULT CURRENT_TIMESTAMP ;",
        currentTimestampSql);
    Assertions.assertEquals("ALTER TABLE `test_table`\nADD COLUMN `col2` int ;", unsetDefaultSql);
  }

  @Test
  public void testAddColumnEscapesStringDefaultValue() {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    Literal<?> defaultValue = Literals.of("owner's \"value\"\\path", Types.VarCharType.of(255));

    String sql =
        ops.alterTableSql(
            "test_table",
            TableChange.addColumn(new String[] {"col2"}, Types.VarCharType.of(255), defaultValue));

    Assertions.assertEquals(
        "ALTER TABLE `test_table`\n"
            + "ADD COLUMN `col2` varchar(255) DEFAULT "
            + new DorisColumnDefaultValueConverter()
                .fromGravitinoForAddColumn(defaultValue, true, true)
            + " ;",
        sql);
  }

  @Test
  public void testAddColumnKeepsStandardBackslashEscapingOutsideDoris3() {
    for (String version : new String[] {"doris-1.2.2-release", "doris-4.0.6-release-a851eab4"}) {
      TestableDorisTableOperations ops = new TestableDorisTableOperations(version);
      Literal<?> defaultValue = Literals.of("owner's \"value\"\\path", Types.VarCharType.of(255));
      String sql =
          ops.alterTableSql(
              "test_table",
              TableChange.addColumn(
                  new String[] {"col2"}, Types.VarCharType.of(255), defaultValue));

      boolean useSingleQuoteDelimiter = version.startsWith("doris-1.2.");
      Assertions.assertEquals(
          "ALTER TABLE `test_table`\n"
              + "ADD COLUMN `col2` varchar(255) DEFAULT "
              + new DorisColumnDefaultValueConverter()
                  .fromGravitinoForAddColumn(defaultValue, false, useSingleQuoteDelimiter)
              + " ;",
          sql);
    }
  }

  @Test
  public void testAddColumnDoesNotQueryVersionWithoutBackslashes() throws Exception {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    DataSource unavailableDataSource = Mockito.mock(DataSource.class);
    Mockito.when(unavailableDataSource.getConnection())
        .thenThrow(new SQLException("Version query should not run"));
    ops.setDataSource(unavailableDataSource);

    String sql =
        ops.alterTableSql(
            "test_table",
            TableChange.addColumn(
                new String[] {"col2"},
                Types.VarCharType.of(255),
                Literals.of("owner's value", Types.VarCharType.of(255))));

    Assertions.assertTrue(sql.contains("DEFAULT \"owner's value\""), sql);
  }

  @Test
  public void testAddColumnQueriesVersionForAdjacentDoubleQuotes() throws Exception {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    DataSource versionDataSource = mockVersionDataSource("doris-1.2.7-1-Unknown");
    ops.setDataSource(versionDataSource);

    String sql =
        ops.alterTableSql(
            "test_table",
            TableChange.addColumn(
                new String[] {"col2"},
                Types.VarCharType.of(255),
                Literals.of("before\"\"after", Types.VarCharType.of(255))));

    Assertions.assertTrue(sql.contains("DEFAULT 'before\"\"after'"), sql);
    Mockito.verify(versionDataSource).getConnection();
  }

  @Test
  public void testAddColumnsQueryVersionOncePerAlterRequest() throws Exception {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    DataSource versionDataSource = mockVersionDataSource("doris-3.0.6.2-rc01-910c4249c5");
    ops.setDataSource(versionDataSource);

    ops.alterTableSql(
        "test_table",
        TableChange.addColumn(
            new String[] {"col2"},
            Types.VarCharType.of(255),
            Literals.of("first\\value", Types.VarCharType.of(255))),
        TableChange.addColumn(
            new String[] {"col3"},
            Types.VarCharType.of(255),
            Literals.of("second\\value", Types.VarCharType.of(255))));

    Mockito.verify(versionDataSource, Mockito.times(1)).getConnection();
  }

  @Test
  public void testAddColumnFallsBackToShowFrontendsWhenTableFunctionIsUnavailable()
      throws Exception {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    DataSource dataSource = Mockito.mock(DataSource.class);
    Connection connection = Mockito.mock(Connection.class);
    Statement statement = Mockito.mock(Statement.class);
    ResultSet resultSet = Mockito.mock(ResultSet.class);
    ResultSetMetaData metadata = Mockito.mock(ResultSetMetaData.class);
    Mockito.when(dataSource.getConnection()).thenReturn(connection);
    Mockito.when(connection.createStatement()).thenReturn(statement);
    Mockito.when(statement.executeQuery("SELECT Version FROM FRONTENDS()"))
        .thenThrow(new SQLException("FRONTENDS table-valued function is unavailable"));
    Mockito.when(statement.executeQuery("SHOW FRONTENDS")).thenReturn(resultSet);
    Mockito.when(resultSet.getMetaData()).thenReturn(metadata);
    Mockito.when(metadata.getColumnCount()).thenReturn(1);
    Mockito.when(metadata.getColumnLabel(1)).thenReturn("Version");
    Mockito.when(resultSet.next()).thenReturn(true);
    Mockito.when(resultSet.getString(1)).thenReturn("doris-1.2.7-1-Unknown");
    ops.setDataSource(dataSource);

    String sql =
        ops.alterTableSql(
            "test_table",
            TableChange.addColumn(
                new String[] {"col2"},
                Types.VarCharType.of(255),
                Literals.of("value\\path", Types.VarCharType.of(255))));

    Assertions.assertTrue(
        sql.contains(
            new DorisColumnDefaultValueConverter()
                .fromGravitinoForAddColumn(
                    Literals.of("value\\path", Types.VarCharType.of(255)), false, true)),
        sql);
    Mockito.verify(statement).executeQuery("SELECT Version FROM FRONTENDS()");
    Mockito.verify(statement).executeQuery("SHOW FRONTENDS");
  }

  @Test
  public void testAddColumnFailsClosedWhenBothVersionQueriesFail() throws Exception {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    DataSource dataSource = Mockito.mock(DataSource.class);
    Connection connection = Mockito.mock(Connection.class);
    Statement statement = Mockito.mock(Statement.class);
    SQLException frontendsFailure = new SQLException("FRONTENDS() denied");
    SQLException showFailure = new SQLException("SHOW FRONTENDS denied");
    Mockito.when(dataSource.getConnection()).thenReturn(connection);
    Mockito.when(connection.createStatement()).thenReturn(statement);
    Mockito.when(statement.executeQuery("SELECT Version FROM FRONTENDS()"))
        .thenThrow(frontendsFailure);
    Mockito.when(statement.executeQuery("SHOW FRONTENDS")).thenThrow(showFailure);
    ops.setDataSource(dataSource);

    UnsupportedOperationException exception =
        Assertions.assertThrows(
            UnsupportedOperationException.class,
            () ->
                ops.alterTableSql(
                    "test_table",
                    TableChange.addColumn(
                        new String[] {"col2"},
                        Types.VarCharType.of(255),
                        Literals.of("value\\path", Types.VarCharType.of(255)))));

    Assertions.assertTrue(
        exception.getMessage().contains("ADD COLUMN default literal compatibility check"),
        exception.getMessage());
    Assertions.assertSame(showFailure, exception.getCause());
    Assertions.assertArrayEquals(new Throwable[] {frontendsFailure}, showFailure.getSuppressed());
  }

  @Test
  public void testAddColumnFailsClosedWhenVersionQueryFails() throws Exception {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    DataSource unavailableDataSource = Mockito.mock(DataSource.class);
    Mockito.when(unavailableDataSource.getConnection())
        .thenThrow(new SQLException("SHOW FRONTENDS denied"));
    ops.setDataSource(unavailableDataSource);

    UnsupportedOperationException exception =
        Assertions.assertThrows(
            UnsupportedOperationException.class,
            () ->
                ops.alterTableSql(
                    "test_table",
                    TableChange.addColumn(
                        new String[] {"col2"},
                        Types.VarCharType.of(255),
                        Literals.of("owner's\\value", Types.VarCharType.of(255)))));

    Assertions.assertTrue(
        exception.getMessage().contains("ADD COLUMN default literal compatibility check"),
        exception.getMessage());
  }

  @Test
  public void testCreateTableWithPrimaryKeyIndex() {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    JdbcColumn idCol =
        JdbcColumn.builder()
            .withName("id")
            .withType(Types.IntegerType.get())
            .withNullable(false)
            .build();
    JdbcColumn nameCol =
        JdbcColumn.builder()
            .withName("name")
            .withType(Types.VarCharType.of(100))
            .withNullable(true)
            .build();
    Distribution distribution = Distributions.hash(1, NamedReference.field("id"));

    // PRIMARY_KEY stays in the INDEX clause (not filtered) for backward compatibility
    // with Doris 1.2.x. No USING clause — Doris defaults to the appropriate index type.
    Index[] indexes =
        new Index[] {Indexes.of(Index.IndexType.PRIMARY_KEY, "PRIMARY", new String[][] {{"id"}})};

    TestableDorisTableOperations mockOps = Mockito.spy(ops);
    Mockito.doAnswer(a -> a.getArgument(0))
        .when(mockOps)
        .appendNecessaryProperties(Mockito.anyMap());

    String sql =
        mockOps.createTableSqlWithIndexes(
            "test_pk", new JdbcColumn[] {idCol, nameCol}, distribution, indexes);
    Assertions.assertTrue(
        sql.contains("INDEX `PRIMARY` (`id`)"), "PRIMARY_KEY should be in INDEX clause: " + sql);
    Assertions.assertFalse(sql.contains("USING"), "No USING clause for PRIMARY_KEY: " + sql);
    Assertions.assertFalse(
        sql.contains("UNIQUE KEY"), "PRIMARY_KEY should not generate UNIQUE KEY: " + sql);
  }

  @Test
  public void testCreateTableWithInvertedIndex() {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    JdbcColumn idCol =
        JdbcColumn.builder()
            .withName("id")
            .withType(Types.IntegerType.get())
            .withNullable(false)
            .build();
    JdbcColumn nameCol =
        JdbcColumn.builder()
            .withName("name")
            .withType(Types.VarCharType.of(100))
            .withNullable(true)
            .build();
    Distribution distribution = Distributions.hash(1, NamedReference.field("id"));

    Index[] indexes =
        new Index[] {Indexes.of(Index.IndexType.INVERTED, "idx_name", new String[][] {{"name"}})};

    TestableDorisTableOperations mockOps = Mockito.spy(ops);
    Mockito.doAnswer(a -> a.getArgument(0))
        .when(mockOps)
        .appendNecessaryProperties(Mockito.anyMap());

    String sql =
        mockOps.createTableSqlWithIndexes(
            "test_inverted", new JdbcColumn[] {idCol, nameCol}, distribution, indexes);
    Assertions.assertTrue(
        sql.contains("INDEX `idx_name` (`name`) USING INVERTED"),
        "Should generate INVERTED index: " + sql);
  }

  @Test
  public void testCreateAndAlterInvertedIndexPropertiesUseDeterministicRendering() {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    JdbcColumn idCol =
        JdbcColumn.builder()
            .withName("id")
            .withType(Types.IntegerType.get())
            .withNullable(false)
            .build();
    JdbcColumn nameCol =
        JdbcColumn.builder()
            .withName("name")
            .withType(Types.VarCharType.of(100))
            .withNullable(true)
            .build();
    Distribution distribution = Distributions.hash(1, NamedReference.field("id"));
    Map<String, String> properties = new LinkedHashMap<>();
    properties.put("support_phrase", "true");
    properties.put("parser", "english");
    Index[] indexes =
        new Index[] {
          Indexes.of(Index.IndexType.INVERTED, "idx_name", new String[][] {{"name"}}, properties)
        };

    TestableDorisTableOperations mockOps = Mockito.spy(ops);
    Mockito.doAnswer(a -> a.getArgument(0))
        .when(mockOps)
        .appendNecessaryProperties(Mockito.anyMap());

    String expectedDefinition =
        "INDEX `idx_name` (`name`) USING INVERTED PROPERTIES (\n"
            + "\"parser\"=\"english\",\n"
            + "\"support_phrase\"=\"true\"\n)";
    String createSql =
        mockOps.createTableSqlWithIndexes(
            "test_inverted", new JdbcColumn[] {idCol, nameCol}, distribution, indexes);
    Assertions.assertTrue(createSql.contains(expectedDefinition), createSql);

    TableChange.AddIndex addIndex =
        (TableChange.AddIndex)
            TableChange.addIndex(
                Index.IndexType.INVERTED, "idx_name", new String[][] {{"name"}}, properties);
    Assertions.assertEquals(
        "ADD " + expectedDefinition, DorisTableOperations.addIndexDefinition(addIndex));
  }

  @Test
  public void testInvertedIndexPropertiesEscapeSqlLiterals() {
    TableChange.AddIndex addIndex =
        (TableChange.AddIndex)
            TableChange.addIndex(
                Index.IndexType.INVERTED,
                "idx_name",
                new String[][] {{"name"}},
                Map.of("char_filter_pattern", "owner's \"comment\" C:\\tmp,=中文"));

    Assertions.assertEquals(
        "ADD INDEX `idx_name` (`name`) USING INVERTED PROPERTIES (\n"
            + "\"char_filter_pattern\"=\"owner's \"\"comment\"\" C:\\\\tmp,=中文\"\n)",
        DorisTableOperations.addIndexDefinition(addIndex));
  }

  @Test
  public void testInvertedIndexPropertiesRejectUnsafeInput() {
    Map<String, String> nullKey = new HashMap<>();
    nullKey.put(null, "value");
    Map<String, String> blankKey = new HashMap<>();
    blankKey.put(" ", "value");
    Map<String, String> nullValue = new HashMap<>();
    nullValue.put("parser", null);

    for (Map<String, String> properties :
        List.of(
            nullKey,
            blankKey,
            nullValue,
            Map.of("bad\nkey", "value"),
            Map.of("parser", "bad\tvalue"))) {
      Assertions.assertThrows(
          IllegalArgumentException.class,
          () ->
              DorisTableOperations.addIndexDefinition(
                  (TableChange.AddIndex)
                      TableChange.addIndex(
                          Index.IndexType.INVERTED,
                          "idx_name",
                          new String[][] {{"name"}},
                          properties)));
    }
  }

  @Test
  public void testNonInvertedIndexPropertiesRemainUnchanged() {
    TableChange.AddIndex addIndex =
        (TableChange.AddIndex)
            TableChange.addIndex(
                Index.IndexType.VECTOR,
                "idx_vec",
                new String[][] {{"embedding"}},
                Map.of("index_type", "hnsw"));

    Assertions.assertEquals(
        "ADD INDEX `idx_vec` (`embedding`) USING ANN",
        DorisTableOperations.addIndexDefinition(addIndex));
  }

  @Test
  public void testCreateTableWithBitmapIndex() {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    JdbcColumn idCol =
        JdbcColumn.builder()
            .withName("id")
            .withType(Types.IntegerType.get())
            .withNullable(false)
            .build();
    JdbcColumn tagCol =
        JdbcColumn.builder()
            .withName("tag")
            .withType(Types.IntegerType.get())
            .withNullable(true)
            .build();
    Distribution distribution = Distributions.hash(1, NamedReference.field("id"));

    Index[] indexes =
        new Index[] {Indexes.of(Index.IndexType.BITMAP, "idx_tag", new String[][] {{"tag"}})};

    TestableDorisTableOperations mockOps = Mockito.spy(ops);
    Mockito.doAnswer(a -> a.getArgument(0))
        .when(mockOps)
        .appendNecessaryProperties(Mockito.anyMap());

    String sql =
        mockOps.createTableSqlWithIndexes(
            "test_bitmap", new JdbcColumn[] {idCol, tagCol}, distribution, indexes);
    Assertions.assertTrue(
        sql.contains("INDEX `idx_tag` (`tag`)") && !sql.contains("INDEX `idx_tag` (`tag`) USING"),
        "BITMAP index should omit USING clause for cross-version compatibility: " + sql);
  }

  @Test
  public void testMapDorisIndexType() {
    Assertions.assertEquals(
        Index.IndexType.PRIMARY_KEY, DorisTableOperations.mapDorisIndexType("BTREE", "PRIMARY"));
    Assertions.assertEquals(
        Index.IndexType.UNIQUE_KEY, DorisTableOperations.mapDorisIndexType("BTREE", "uk_col1"));
    Assertions.assertEquals(
        Index.IndexType.INVERTED, DorisTableOperations.mapDorisIndexType("INVERTED", "idx_name"));
    // BITMAP mapped to INVERTED for cross-version compatibility (Doris 4.0.6 removed BITMAP
    // from Nereids grammar)
    Assertions.assertEquals(
        Index.IndexType.INVERTED, DorisTableOperations.mapDorisIndexType("BITMAP", "idx_name"));
    Assertions.assertEquals(
        Index.IndexType.DATA_SKIPPING_BLOOM_FILTER,
        DorisTableOperations.mapDorisIndexType("BLOOMFILTER", "idx_name"));
    Assertions.assertEquals(
        Index.IndexType.VECTOR, DorisTableOperations.mapDorisIndexType("ANN", "idx_name"));
    UnsupportedOperationException exception =
        Assertions.assertThrows(
            UnsupportedOperationException.class,
            () -> DorisTableOperations.mapDorisIndexType("NGRAM_BF", "idx_ngram"));
    Assertions.assertEquals(
        "Doris index 'idx_ngram' uses unsupported native index type 'NGRAM_BF'",
        exception.getMessage());
    // Unknown type should fall back to INVERTED
    Assertions.assertEquals(
        Index.IndexType.INVERTED,
        DorisTableOperations.mapDorisIndexType("UNKNOWN_TYPE", "idx_name"));
    // Null index type (Doris 1.2.x without Index_type column):
    // PRIMARY index name → PRIMARY_KEY
    Assertions.assertEquals(
        Index.IndexType.PRIMARY_KEY, DorisTableOperations.mapDorisIndexType(null, "PRIMARY"));
    // Non-primary index name → UNIQUE_KEY (Doris 1.2.x indexes are all BTREE-based key indexes)
    Assertions.assertEquals(
        Index.IndexType.UNIQUE_KEY, DorisTableOperations.mapDorisIndexType(null, "idx_name"));
  }

  @Test
  public void testParseIndexProperties() {
    Assertions.assertTrue(DorisTableOperations.parseIndexProperties(null, "idx").isEmpty());
    Assertions.assertTrue(DorisTableOperations.parseIndexProperties("", "idx").isEmpty());
    Assertions.assertTrue(DorisTableOperations.parseIndexProperties("( )", "idx").isEmpty());

    Map<String, String> properties =
        DorisTableOperations.parseIndexProperties(
            "( \"support_phrase\" = \"true\", "
                + "\"char_filter_pattern\" = \"._=:,\", "
                + "\"path\" = \"C:\\tmp\" )",
            "idx");

    Assertions.assertEquals(
        Map.of(
            "support_phrase", "true",
            "char_filter_pattern", "._=:,",
            "path", "C:\\tmp"),
        properties);
  }

  @Test
  public void testParseIndexPropertiesRejectsMalformedMetadata() {
    for (String propertiesText :
        List.of(
            "\"parser\" = \"english\"",
            "(\"parser\" \"english\")",
            "(\"parser\" = \"english\",)",
            "(\"parser\" = \"english\" trailing)",
            "(\"parser\" = \"english)",
            "(\"parser\" = \"english\", \"parser\" = \"unicode\")")) {
      Assertions.assertThrows(
          IllegalArgumentException.class,
          () -> DorisTableOperations.parseIndexProperties(propertiesText, "idx_name"));
    }
  }

  @Test
  public void testGetIndexesReadsOnlyInvertedProperties() throws Exception {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    Connection connection = Mockito.mock(Connection.class);
    PreparedStatement statement = Mockito.mock(PreparedStatement.class);
    ResultSet resultSet = Mockito.mock(ResultSet.class);
    ResultSetMetaData metaData = Mockito.mock(ResultSetMetaData.class);

    Mockito.when(connection.prepareStatement("SHOW INDEX FROM `table` FROM `database`"))
        .thenReturn(statement);
    Mockito.when(statement.executeQuery()).thenReturn(resultSet);
    Mockito.when(resultSet.getMetaData()).thenReturn(metaData);
    Mockito.when(metaData.getColumnCount()).thenReturn(5);
    Mockito.when(metaData.getColumnName(1)).thenReturn("Key_name");
    Mockito.when(metaData.getColumnName(2)).thenReturn("Column_name");
    Mockito.when(metaData.getColumnName(3)).thenReturn("Index_type");
    Mockito.when(metaData.getColumnName(4)).thenReturn("Properties");
    Mockito.when(metaData.getColumnName(5)).thenReturn("Comment");
    Mockito.when(resultSet.next()).thenReturn(true, true, true, false);
    Mockito.when(resultSet.getString("Key_name")).thenReturn("idx_first", "idx_ann", "idx_second");
    Mockito.when(resultSet.getString("Column_name")).thenReturn("text_a", "text_ann", "text_b");
    Mockito.when(resultSet.getString("Index_type")).thenReturn("INVERTED", "ANN", "INVERTED");
    Mockito.when(resultSet.getString("Properties"))
        .thenReturn("(\"parser\" = \"english\")", "(\"support_phrase\" = \"true\")");

    List<Index> indexes = ops.indexes(connection, "database", "table");

    Assertions.assertEquals(3, indexes.size());
    Assertions.assertEquals(Map.of("parser", "english"), indexes.get(0).properties());
    Assertions.assertTrue(indexes.get(1).properties().isEmpty());
    Assertions.assertEquals(Map.of("support_phrase", "true"), indexes.get(2).properties());
    Mockito.verify(resultSet, Mockito.times(2)).getString("Properties");
  }

  @Test
  public void testGetIndexesWithoutPropertiesColumnKeepsEmptyMap() throws Exception {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    Connection connection = Mockito.mock(Connection.class);
    PreparedStatement statement = Mockito.mock(PreparedStatement.class);
    ResultSet resultSet = Mockito.mock(ResultSet.class);
    ResultSetMetaData metaData = Mockito.mock(ResultSetMetaData.class);

    Mockito.when(connection.prepareStatement("SHOW INDEX FROM `table` FROM `database`"))
        .thenReturn(statement);
    Mockito.when(statement.executeQuery()).thenReturn(resultSet);
    Mockito.when(resultSet.getMetaData()).thenReturn(metaData);
    Mockito.when(metaData.getColumnCount()).thenReturn(3);
    Mockito.when(metaData.getColumnName(1)).thenReturn("Key_name");
    Mockito.when(metaData.getColumnName(2)).thenReturn("Column_name");
    Mockito.when(metaData.getColumnName(3)).thenReturn("Index_type");
    Mockito.when(resultSet.next()).thenReturn(true, false);
    Mockito.when(resultSet.getString("Key_name")).thenReturn("idx_name");
    Mockito.when(resultSet.getString("Column_name")).thenReturn("text");
    Mockito.when(resultSet.getString("Index_type")).thenReturn("INVERTED");

    List<Index> indexes = ops.indexes(connection, "database", "table");

    Assertions.assertEquals(1, indexes.size());
    Assertions.assertTrue(indexes.get(0).properties().isEmpty());
    Mockito.verify(resultSet, Mockito.never()).getString("Properties");
  }

  @Test
  public void testCreateTableWithAutoIncrement() {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    JdbcColumn idCol =
        JdbcColumn.builder()
            .withName("id")
            .withType(Types.LongType.get())
            .withNullable(false)
            .withAutoIncrement(true)
            .build();
    JdbcColumn nameCol =
        JdbcColumn.builder()
            .withName("name")
            .withType(Types.VarCharType.of(100))
            .withNullable(true)
            .build();
    Distribution distribution = Distributions.hash(1, NamedReference.field("id"));

    Index[] indexes =
        new Index[] {Indexes.of(Index.IndexType.PRIMARY_KEY, "PRIMARY", new String[][] {{"id"}})};

    TestableDorisTableOperations mockOps = Mockito.spy(ops);
    Mockito.doAnswer(a -> a.getArgument(0))
        .when(mockOps)
        .appendNecessaryProperties(Mockito.anyMap());

    String sql =
        mockOps.createTableSqlWithIndexes(
            "test_auto_incr", new JdbcColumn[] {idCol, nameCol}, distribution, indexes);
    Assertions.assertTrue(sql.contains("AUTO_INCREMENT"), "Should contain AUTO_INCREMENT: " + sql);
    // PRIMARY_KEY stays in INDEX clause for backward compatibility with Doris 1.2.x
    Assertions.assertTrue(
        sql.contains("INDEX `PRIMARY` (`id`)"), "PRIMARY_KEY should be in INDEX clause: " + sql);
    Assertions.assertFalse(
        sql.contains("UNIQUE KEY"), "PRIMARY_KEY should not generate UNIQUE KEY: " + sql);
  }

  @Test
  public void testCreateTableWithUniqueKeyIndex() {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    JdbcColumn idCol =
        JdbcColumn.builder()
            .withName("id")
            .withType(Types.LongType.get())
            .withNullable(false)
            .build();
    JdbcColumn nameCol =
        JdbcColumn.builder()
            .withName("name")
            .withType(Types.VarCharType.of(100))
            .withNullable(true)
            .build();
    Distribution distribution = Distributions.hash(1, NamedReference.field("id"));

    // UNIQUE_KEY index explicitly generates UNIQUE KEY declaration (Doris 2.0+)
    Index[] indexes =
        new Index[] {Indexes.of(Index.IndexType.UNIQUE_KEY, "uk_id", new String[][] {{"id"}})};

    TestableDorisTableOperations mockOps = Mockito.spy(ops);
    Mockito.doAnswer(a -> a.getArgument(0))
        .when(mockOps)
        .appendNecessaryProperties(Mockito.anyMap());

    String sql =
        mockOps.createTableSqlWithIndexes(
            "test_uk", new JdbcColumn[] {idCol, nameCol}, distribution, indexes);
    Assertions.assertTrue(
        sql.contains("UNIQUE KEY(`id`)"), "UNIQUE_KEY should generate UNIQUE KEY: " + sql);
    Assertions.assertFalse(
        sql.contains("INDEX `"), "UNIQUE_KEY should not appear in INDEX clause: " + sql);
  }

  @Test
  public void testAddIndexDefinition() {
    // INVERTED index
    TableChange.AddIndex addIndex =
        (TableChange.AddIndex)
            TableChange.addIndex(Index.IndexType.INVERTED, "idx_name", new String[][] {{"col1"}});
    String sql = DorisTableOperations.addIndexDefinition(addIndex);
    Assertions.assertEquals("ADD INDEX `idx_name` (`col1`) USING INVERTED", sql);

    // BITMAP index — omits USING clause for cross-version compatibility
    addIndex =
        (TableChange.AddIndex)
            TableChange.addIndex(Index.IndexType.BITMAP, "idx_tag", new String[][] {{"tag"}});
    sql = DorisTableOperations.addIndexDefinition(addIndex);
    Assertions.assertEquals("ADD INDEX `idx_tag` (`tag`)", sql);

    // VECTOR index (maps to ANN)
    addIndex =
        (TableChange.AddIndex)
            TableChange.addIndex(Index.IndexType.VECTOR, "idx_vec", new String[][] {{"embedding"}});
    sql = DorisTableOperations.addIndexDefinition(addIndex);
    Assertions.assertEquals("ADD INDEX `idx_vec` (`embedding`) USING ANN", sql);
  }

  @Test
  public void testAddIndexDefinitionRejectsUnsupportedFieldShapes() {
    assertInvalidAddIndex(
        new String[][] {{"col1"}, {"col2"}},
        "Index 'idx_name' supports exactly one top-level field in Doris, but got 2");
    assertInvalidAddIndex(
        new String[][] {{"payload", "nested"}},
        "Index 'idx_name' supports exactly one top-level field in Doris, but got path "
            + "[payload, nested]");
    assertInvalidAddIndex(
        new String[0][],
        "Index 'idx_name' supports exactly one top-level field in Doris, but got 0");
    assertInvalidAddIndex(
        new String[][] {new String[0]},
        "Index 'idx_name' supports exactly one top-level field in Doris, but got path []");
    assertInvalidAddIndex(
        new String[][] {null},
        "Index 'idx_name' supports exactly one top-level field in Doris, but got path null");
    assertInvalidAddIndex(
        new String[][] {{" "}}, "Index 'idx_name' requires a non-blank top-level field in Doris");
    assertInvalidAddIndex(
        null, "Index 'idx_name' supports exactly one top-level field in Doris, but got null");
  }

  @Test
  public void testCreateAndAlterIndexUseSameFieldShapeValidation() {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    TestableDorisTableOperations mockOps = Mockito.spy(ops);
    Mockito.doAnswer(a -> a.getArgument(0))
        .when(mockOps)
        .appendNecessaryProperties(Mockito.anyMap());
    JdbcColumn idColumn =
        JdbcColumn.builder()
            .withName("id")
            .withType(Types.IntegerType.get())
            .withNullable(false)
            .build();
    Distribution distribution = Distributions.hash(1, NamedReference.field("id"));
    String[][] fields = {{"id"}, {"other"}};
    Index[] indexes = {Indexes.of(Index.IndexType.INVERTED, "idx_name", fields)};

    IllegalArgumentException createException =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                mockOps.createTableSqlWithIndexes(
                    "test_table", new JdbcColumn[] {idColumn}, distribution, indexes));
    IllegalArgumentException alterException =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                mockOps.alterTableSql(
                    "test_table",
                    TableChange.addIndex(Index.IndexType.INVERTED, "idx_name", fields)));

    Assertions.assertEquals(createException.getMessage(), alterException.getMessage());
  }

  @Test
  public void testInvalidAddIndexDoesNotExecuteJdbcStatement() throws Exception {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    DataSource dataSource = Mockito.mock(DataSource.class);
    Connection connection = Mockito.mock(Connection.class);
    Mockito.when(dataSource.getConnection()).thenReturn(connection);
    ops.setDataSource(dataSource);

    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            ops.alterTable(
                "database",
                "test_table",
                TableChange.addIndex(
                    Index.IndexType.INVERTED, "idx_name", new String[][] {{"col1"}, {"col2"}})));

    Mockito.verify(connection, Mockito.never()).createStatement();
  }

  @Test
  public void testAddPrimaryKeyIndexDefinitionThrows() {
    // PRIMARY_KEY cannot be added via ALTER TABLE ADD INDEX in Doris
    TableChange.AddIndex primaryKeyIndex =
        (TableChange.AddIndex)
            TableChange.addIndex(Index.IndexType.PRIMARY_KEY, "PRIMARY", new String[][] {{"id"}});
    Assertions.assertThrows(
        UnsupportedOperationException.class,
        () -> DorisTableOperations.addIndexDefinition(primaryKeyIndex));

    // UNIQUE_KEY cannot be added via ALTER TABLE ADD INDEX in Doris
    TableChange.AddIndex uniqueKeyIndex =
        (TableChange.AddIndex)
            TableChange.addIndex(Index.IndexType.UNIQUE_KEY, "uk_id", new String[][] {{"id"}});
    Assertions.assertThrows(
        UnsupportedOperationException.class,
        () -> DorisTableOperations.addIndexDefinition(uniqueKeyIndex));
  }

  @Test
  public void testDeleteIndexDefinition() {
    // deleteIndexDefinition should quote the index name with backticks, matching addIndexDefinition
    JdbcTable mockTable =
        JdbcTable.builder()
            .withName("t")
            .withColumns(new org.apache.gravitino.catalog.jdbc.JdbcColumn[0])
            .withIndexes(
                new Index[] {
                  Indexes.of(Index.IndexType.INVERTED, "idx_name", new String[][] {{"col1"}})
                })
            .build();
    TableChange.DeleteIndex deleteIndex =
        (TableChange.DeleteIndex) TableChange.deleteIndex("idx_name", true);
    String sql = DorisTableOperations.deleteIndexDefinition(mockTable, deleteIndex);
    Assertions.assertEquals("DROP INDEX `idx_name`", sql);
  }

  @Test
  public void testDeleteIndexDefinitionReturnsEmptyFragmentForMissingIndex() {
    JdbcTable table = tableWithIndexes("idx_existing");

    TableChange.DeleteIndex deleteIndex =
        (TableChange.DeleteIndex) TableChange.deleteIndex("idx_missing", true);
    Assertions.assertEquals("", DorisTableOperations.deleteIndexDefinition(table, deleteIndex));

    TableChange.DeleteIndex strictDeleteIndex =
        (TableChange.DeleteIndex) TableChange.deleteIndex("idx_missing", false);
    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> DorisTableOperations.deleteIndexDefinition(table, strictDeleteIndex));
    Assertions.assertEquals("Index does not exist: idx_missing", exception.getMessage());
  }

  @Test
  public void testNoOpDeleteIsFilteredFromAlterSql() {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    ops.setTableForAlter(tableWithIndexes());

    Assertions.assertEquals(
        "", ops.alterTableSql("test_table", TableChange.deleteIndex("idx_missing", true)));

    TableChange[] unrelatedChanges =
        new TableChange[] {
          TableChange.addColumn(new String[] {"col2"}, Types.IntegerType.get()),
          TableChange.updateColumnComment(new String[] {"col1"}, "updated comment"),
          TableChange.setProperty(REPLICATION_FACTOR, "1"),
          TableChange.addIndex(Index.IndexType.INVERTED, "idx_new", new String[][] {{"col1"}})
        };
    String[] unrelatedFragments =
        new String[] {
          "ADD COLUMN `col2`",
          "MODIFY COLUMN `col1` COMMENT 'updated comment'",
          "set (",
          "ADD INDEX `idx_new`"
        };
    for (int i = 0; i < unrelatedChanges.length; i++) {
      TableChange unrelatedChange = unrelatedChanges[i];
      String noOpFirstSql =
          ops.alterTableSql(
              "test_table", TableChange.deleteIndex("idx_missing", true), unrelatedChange);
      String noOpLastSql =
          ops.alterTableSql(
              "test_table", unrelatedChange, TableChange.deleteIndex("idx_missing", true));

      Assertions.assertFalse(noOpFirstSql.contains("DROP INDEX `idx_missing`"), noOpFirstSql);
      Assertions.assertFalse(noOpLastSql.contains("DROP INDEX `idx_missing`"), noOpLastSql);
      Assertions.assertTrue(noOpFirstSql.contains(unrelatedFragments[i]), noOpFirstSql);
      Assertions.assertTrue(noOpLastSql.contains(unrelatedFragments[i]), noOpLastSql);
    }
  }

  @Test
  public void testIndexChangeConflictsFailFastBeforeJdbc() throws Exception {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    DataSource dataSource = Mockito.mock(DataSource.class);
    Connection connection = Mockito.mock(Connection.class);
    Mockito.when(dataSource.getConnection()).thenReturn(connection);
    ops.setDataSource(dataSource);

    TableChange[][] duplicateDeleteChanges =
        new TableChange[][] {
          {TableChange.deleteIndex("idx", true), TableChange.deleteIndex("idx", true)},
          {TableChange.deleteIndex("idx", true), TableChange.deleteIndex("idx", false)},
          {TableChange.deleteIndex("idx", false), TableChange.deleteIndex("idx", true)},
          {TableChange.deleteIndex("idx", false), TableChange.deleteIndex("idx", false)}
        };
    ops.setTableForAlter(tableWithIndexes("idx"));
    for (TableChange[] changes : duplicateDeleteChanges) {
      assertIndexChangeConflict(
          ops,
          connection,
          "Index 'idx' cannot be deleted more than once in the same request",
          changes);
    }

    TableChange.AddIndex addIndex =
        (TableChange.AddIndex)
            TableChange.addIndex(Index.IndexType.INVERTED, "idx", new String[][] {{"col1"}});
    TableChange[][] addDeleteChanges =
        new TableChange[][] {
          {addIndex, TableChange.deleteIndex("idx", true)},
          {TableChange.deleteIndex("idx", true), addIndex},
          {addIndex, TableChange.deleteIndex("idx", false)},
          {TableChange.deleteIndex("idx", false), addIndex}
        };
    JdbcTable[] addDeleteTables =
        new JdbcTable[] {
          tableWithIndexes(), tableWithIndexes(), tableWithIndexes("idx"), tableWithIndexes("idx")
        };
    for (int i = 0; i < addDeleteChanges.length; i++) {
      ops.setTableForAlter(addDeleteTables[i]);
      assertIndexChangeConflict(
          ops,
          connection,
          "Index 'idx' cannot be added and deleted in the same request",
          addDeleteChanges[i]);
    }

    ops.setTableForAlter(tableWithIndexes());
    ops.alterTable("database", "test_table", TableChange.deleteIndex("idx_missing", true));
    Mockito.verify(connection, Mockito.never()).createStatement();
    Mockito.verify(connection, Mockito.never()).prepareStatement(Mockito.anyString());
  }

  @Test
  public void testIsVersionAtLeast() {
    // Exact match
    Assertions.assertTrue(DorisTableOperations.isVersionAtLeast("2.1.0", 2, 1, 0));
    // Higher version
    Assertions.assertTrue(DorisTableOperations.isVersionAtLeast("3.0.6.2", 2, 1, 0));
    Assertions.assertTrue(DorisTableOperations.isVersionAtLeast("4.0.6", 2, 1, 0));
    // Lower version
    Assertions.assertFalse(DorisTableOperations.isVersionAtLeast("1.2.7", 2, 1, 0));
    Assertions.assertFalse(DorisTableOperations.isVersionAtLeast("2.0.0", 2, 1, 0));
    // With suffix
    Assertions.assertTrue(DorisTableOperations.isVersionAtLeast("2.1.0-rc01", 2, 1, 0));
    Assertions.assertTrue(DorisTableOperations.isVersionAtLeast("3.0.6.2-merged", 2, 1, 0));
    // Null/empty
    Assertions.assertFalse(DorisTableOperations.isVersionAtLeast(null, 2, 1, 0));
    Assertions.assertFalse(DorisTableOperations.isVersionAtLeast("", 2, 1, 0));
    // Patch level comparison
    Assertions.assertTrue(DorisTableOperations.isVersionAtLeast("2.1.1", 2, 1, 0));
    Assertions.assertFalse(DorisTableOperations.isVersionAtLeast("2.1.0", 2, 1, 1));
  }

  @Test
  public void testAppendNecessaryPropertiesAddsReplicationNumWhenBackendsAreNotEnough()
      throws Exception {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    ops.setDataSource(mockBackendDataSource(1));

    Map<String, String> properties = ops.appendNecessaryProperties(Collections.emptyMap());

    Assertions.assertEquals("1", properties.get(REPLICATION_FACTOR));
  }

  @Test
  public void testAppendNecessaryPropertiesKeepsReplicationAllocation() throws Exception {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    ops.setDataSource(mockBackendDataSource(1));

    Map<String, String> properties = new HashMap<>();
    properties.put(REPLICATION_ALLOCATION, "tag.location.default: 1");

    Map<String, String> result = ops.appendNecessaryProperties(properties);

    Assertions.assertEquals("tag.location.default: 1", result.get(REPLICATION_ALLOCATION));
    Assertions.assertFalse(result.containsKey(REPLICATION_FACTOR));
  }

  @Test
  public void testAppendNecessaryPropertiesRejectsConflictingReplicationProperties() {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    Map<String, String> properties = new HashMap<>();
    properties.put(REPLICATION_FACTOR, "1");
    properties.put(REPLICATION_ALLOCATION, "tag.location.default: 1");

    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class, () -> ops.appendNecessaryProperties(properties));

    Assertions.assertEquals(
        "Properties 'replication_num' and 'replication_allocation' cannot be set at the same time",
        exception.getMessage());
  }

  /** Verifies renaming an existing column generates Doris SQL. */
  @Test
  public void testRenameExistingColumn() {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    JdbcColumn column =
        JdbcColumn.builder().withName("old_col").withType(Types.IntegerType.get()).build();

    ops.setTableForAlter(
        JdbcTable.builder()
            .withName("test_table")
            .withColumns(new JdbcColumn[] {column})
            .withProperties(Collections.singletonMap(LIGHT_SCHEMA_CHANGE, "true"))
            .build());

    String sql =
        ops.alterTableSql(
            "test_table", TableChange.renameColumn(new String[] {"old_col"}, "new_col"));

    Assertions.assertEquals("ALTER TABLE `test_table`\nRENAME COLUMN `old_col` `new_col`;", sql);
  }

  /** Verifies renaming a missing column identifies the missing name. */
  @Test
  public void testRenameNonExistingColumn() {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    JdbcColumn column =
        JdbcColumn.builder().withName("other_column").withType(Types.IntegerType.get()).build();

    ops.setTableForAlter(
        JdbcTable.builder()
            .withName("test_table")
            .withColumns(new JdbcColumn[] {column})
            .withProperties(Collections.singletonMap(LIGHT_SCHEMA_CHANGE, "true"))
            .build());

    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                ops.alterTableSql(
                    "test_table", TableChange.renameColumn(new String[] {"old_col"}, "new_col")));
    Assertions.assertEquals("Original column does not exist: old_col", exception.getMessage());
  }

  /** Verifies nested fields cannot be renamed on native Doris tables. */
  @Test
  public void testRenameNestedColumn() {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    JdbcColumn parent =
        JdbcColumn.builder()
            .withName("parent")
            .withType(
                Types.StructType.of(
                    Types.StructType.Field.of("child", Types.IntegerType.get(), true, null)))
            .build();

    ops.setTableForAlter(
        JdbcTable.builder()
            .withName("test_table")
            .withColumns(new JdbcColumn[] {parent})
            .withProperties(Collections.singletonMap(LIGHT_SCHEMA_CHANGE, "true"))
            .build());

    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                ops.alterTableSql(
                    "test_table",
                    TableChange.renameColumn(new String[] {"parent", "child"}, "new_col")));
    Assertions.assertEquals("Doris does not support nested column names.", exception.getMessage());
  }

  /** Verifies a rename cannot reuse an existing column name. */
  @Test
  public void testRenameToExistingColumn() {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();

    JdbcColumn column =
        JdbcColumn.builder().withName("old_col").withType(Types.IntegerType.get()).build();
    JdbcColumn otherColumn =
        JdbcColumn.builder().withName("other_column").withType(Types.IntegerType.get()).build();

    ops.setTableForAlter(
        JdbcTable.builder()
            .withName("test_table")
            .withColumns(new JdbcColumn[] {column, otherColumn})
            .withProperties(Collections.singletonMap(LIGHT_SCHEMA_CHANGE, "true"))
            .build());

    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                ops.alterTableSql(
                    "test_table",
                    TableChange.renameColumn(new String[] {"old_col"}, "other_column")));
    Assertions.assertEquals("Column already exists: other_column", exception.getMessage());
  }

  /** Verifies reserved words are quoted when used as the new column name. */
  @Test
  public void testRenameColumnToReservedWord() {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    JdbcColumn column =
        JdbcColumn.builder().withName("old_col").withType(Types.IntegerType.get()).build();

    ops.setTableForAlter(
        JdbcTable.builder()
            .withName("test_table")
            .withColumns(new JdbcColumn[] {column})
            .withProperties(Collections.singletonMap(LIGHT_SCHEMA_CHANGE, "true"))
            .build());

    String sql =
        ops.alterTableSql(
            "test_table", TableChange.renameColumn(new String[] {"old_col"}, "order"));

    Assertions.assertEquals("ALTER TABLE `test_table`\nRENAME COLUMN `old_col` `order`;", sql);
  }

  /** Verifies column lookup uses Doris's case-insensitive name matching. */
  @Test
  public void testRenameColumnMatchesOriginalNameIgnoringCase() {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    ops.setTableForAlter(renameTableWithColumns("old_col"));

    String sql =
        ops.alterTableSql(
            "test_table", TableChange.renameColumn(new String[] {"OLD_COL"}, "new_col"));

    Assertions.assertEquals("ALTER TABLE `test_table`\nRENAME COLUMN `OLD_COL` `new_col`;", sql);
  }

  /** Verifies a new name cannot conflict with another column differing only in case. */
  @Test
  public void testRenameColumnRejectsExistingNameIgnoringCase() {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    ops.setTableForAlter(renameTableWithColumns("old_col", "other_col"));

    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                ops.alterTableSql(
                    "test_table", TableChange.renameColumn(new String[] {"old_col"}, "OTHER_COL")));

    Assertions.assertEquals("Column already exists: OTHER_COL", exception.getMessage());
  }

  /**
   * Verifies renaming is supported at the minimum version and on later Doris releases.
   *
   * @param version the Doris server version to simulate
   */
  @ParameterizedTest
  @ValueSource(
      strings = {"doris-1.2.0", "doris-1.2.2", "doris-2.1.0", "doris-3.0.6.2-rc01", "doris-4.0.6"})
  public void testRenameColumnSupportedVersions(String version) {
    TestableDorisTableOperations ops = new TestableDorisTableOperations(version);
    ops.setTableForAlter(renameTableWithColumns("old_col"));

    String sql =
        ops.alterTableSql(
            "test_table", TableChange.renameColumn(new String[] {"old_col"}, "new_col"));

    Assertions.assertEquals("ALTER TABLE `test_table`\nRENAME COLUMN `old_col` `new_col`;", sql);
  }

  /** Verifies older servers fail with a version-specific error before SQL is executed. */
  @Test
  public void testRenameColumnRejectsUnsupportedVersion() {
    TestableDorisTableOperations ops = new TestableDorisTableOperations("doris-1.1.3");
    ops.setTableForAlter(renameTableWithColumns("old_col"));

    UnsupportedOperationException exception =
        Assertions.assertThrows(
            UnsupportedOperationException.class,
            () ->
                ops.alterTableSql(
                    "test_table", TableChange.renameColumn(new String[] {"old_col"}, "new_col")));

    Assertions.assertEquals(
        "RENAME COLUMN requires Doris 1.2.0 or later. Current server version: 1.1.3",
        exception.getMessage());
  }

  /**
   * Verifies renaming is rejected when light schema change is disabled or missing.
   *
   * @param value the property value, or empty to omit the property
   */
  @ParameterizedTest
  @ValueSource(strings = {"false", "FALSE", ""})
  public void testRenameColumnRequiresLightSchemaChange(String value) {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    JdbcTable table = renameTableWithColumns("old_col");
    table.properties().clear();
    if (!value.isEmpty()) {
      table.properties().put(LIGHT_SCHEMA_CHANGE, value);
    }
    ops.setTableForAlter(table);

    UnsupportedOperationException exception =
        Assertions.assertThrows(
            UnsupportedOperationException.class,
            () ->
                ops.alterTableSql(
                    "test_table", TableChange.renameColumn(new String[] {"old_col"}, "new_col")));

    Assertions.assertEquals(
        "RENAME COLUMN requires light_schema_change=true for table test_table",
        exception.getMessage());
  }

  /** Verifies the enabled light-schema-change property is parsed without case sensitivity. */
  @Test
  public void testRenameColumnAcceptsUppercaseLightSchemaChangeValue() {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    JdbcTable table = renameTableWithColumns("old_col");
    table.properties().put(LIGHT_SCHEMA_CHANGE, "TRUE");
    ops.setTableForAlter(table);

    String sql =
        ops.alterTableSql(
            "test_table", TableChange.renameColumn(new String[] {"old_col"}, "new_col"));

    Assertions.assertEquals("ALTER TABLE `test_table`\nRENAME COLUMN `old_col` `new_col`;", sql);
  }

  /**
   * Verifies rename batches are rejected before loading table metadata or borrowing a connection.
   *
   * @param description the batch scenario
   * @param firstChange the first table change
   * @param secondChange the second table change
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("renameColumnBatches")
  public void testRenameColumnWithMultipleOperationsFails(
      String description, TableChange firstChange, TableChange secondChange) {
    TestableDorisTableOperations ops = Mockito.spy(new TestableDorisTableOperations());
    DataSource dataSource = Mockito.mock(DataSource.class);
    ops.setDataSource(dataSource);

    UnsupportedOperationException exception =
        Assertions.assertThrows(
            UnsupportedOperationException.class,
            () -> ops.alterTable("database", "test_table", firstChange, secondChange));

    Assertions.assertEquals(
        "Doris column renames must be submitted individually and cannot be combined"
            + " with other table changes",
        exception.getMessage());
    Mockito.verifyNoInteractions(dataSource);
    Mockito.verify(ops, Mockito.never())
        .getOrCreateTable(Mockito.anyString(), Mockito.anyString(), Mockito.any());
  }

  private static Stream<Arguments> renameColumnBatches() {
    TableChange rename = TableChange.renameColumn(new String[] {"old_col"}, "new_col");
    TableChange add = TableChange.addColumn(new String[] {"col2"}, Types.IntegerType.get());
    return Stream.of(
        Arguments.of(
            "two renames",
            rename,
            TableChange.renameColumn(new String[] {"other_col"}, "renamed_other_col")),
        Arguments.of("rename then add", rename, add),
        Arguments.of("add then rename", add, rename),
        Arguments.of(
            "rename then type update",
            rename,
            TableChange.updateColumnType(new String[] {"old_col"}, Types.LongType.get())),
        Arguments.of(
            "comment update then rename",
            TableChange.updateColumnComment(new String[] {"old_col"}, "new comment"),
            rename),
        Arguments.of(
            "property update then rename",
            TableChange.setProperty(LIGHT_SCHEMA_CHANGE, "true"),
            rename));
  }

  private static JdbcTable renameTableWithColumns(String... names) {
    JdbcColumn[] columns = new JdbcColumn[names.length];
    for (int i = 0; i < names.length; i++) {
      columns[i] =
          JdbcColumn.builder().withName(names[i]).withType(Types.IntegerType.get()).build();
    }
    return JdbcTable.builder()
        .withName("test_table")
        .withColumns(columns)
        .withProperties(Collections.singletonMap(LIGHT_SCHEMA_CHANGE, "true"))
        .build();
  }

  private static void assertIndexChangeConflict(
      TestableDorisTableOperations ops,
      Connection connection,
      String expectedMessage,
      TableChange[] changes)
      throws Exception {
    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> ops.alterTable("database", "test_table", changes));

    Assertions.assertEquals(expectedMessage, exception.getMessage());
    Mockito.verify(connection, Mockito.never()).createStatement();
    Mockito.verify(connection, Mockito.never()).prepareStatement(Mockito.anyString());
  }

  private static JdbcTable tableWithIndexes(String... indexNames) {
    Index[] indexes = new Index[indexNames.length];
    for (int i = 0; i < indexNames.length; i++) {
      indexes[i] = Indexes.of(Index.IndexType.INVERTED, indexNames[i], new String[][] {{"col1"}});
    }
    return JdbcTable.builder().withName("test_table").withIndexes(indexes).build();
  }

  private static void assertInvalidAddIndex(String[][] fields, String expectedMessage) {
    TableChange.AddIndex addIndex =
        (TableChange.AddIndex) TableChange.addIndex(Index.IndexType.INVERTED, "idx_name", fields);

    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> DorisTableOperations.addIndexDefinition(addIndex));

    Assertions.assertEquals(expectedMessage, exception.getMessage());
  }

  private static DataSource mockBackendDataSource(int aliveBackendCount) throws Exception {
    DataSource dataSource = Mockito.mock(DataSource.class);
    Connection connection = Mockito.mock(Connection.class);
    Statement statement = Mockito.mock(Statement.class);
    ResultSet resultSet = Mockito.mock(ResultSet.class);

    Mockito.when(dataSource.getConnection()).thenReturn(connection);
    Mockito.when(connection.createStatement()).thenReturn(statement);
    Mockito.when(statement.executeQuery("show backends")).thenReturn(resultSet);
    int[] remainingAliveBackends = new int[] {aliveBackendCount};
    Mockito.when(resultSet.next()).thenAnswer(invocation -> remainingAliveBackends[0]-- > 0);
    Mockito.when(resultSet.getString("Alive")).thenReturn("true");

    return dataSource;
  }

  @Test
  public void testCreateTableStringDefaultUsesVersionLiteralForm() throws Exception {
    String singleQuoted = "'O''Brien \\\\ \"x\"'";
    String doubleQuoted = "\"O'Brien \\\\ \\\"x\\\"\"";
    Map<String, String> expectedDefaults = new LinkedHashMap<>();
    expectedDefaults.put("doris-1.2.7-1-Unknown", singleQuoted);
    expectedDefaults.put("doris-2.1.0-rc11-1", doubleQuoted);
    expectedDefaults.put("doris-3.0.6.2-rc01-910c4249c5", doubleQuoted);
    expectedDefaults.put("doris-4.0.6-release-a851eab4", doubleQuoted);
    for (Map.Entry<String, String> entry : expectedDefaults.entrySet()) {
      String version = entry.getKey();
      String expectedDefault = entry.getValue();
      TestableDorisTableOperations ops = new TestableDorisTableOperations();
      DataSource versionDataSource = mockVersionDataSource(version);
      ops.setDataSource(versionDataSource);
      JdbcColumn[] columns = {
        JdbcColumn.builder().withName("id").withType(Types.IntegerType.get()).build(),
        JdbcColumn.builder()
            .withName("owner")
            .withType(Types.VarCharType.of(64))
            .withDefaultValue(Literals.varcharLiteral(64, "O'Brien \\ \"x\""))
            .build()
      };

      String sql =
          ops.generateCreateTableSql(
              "test_table",
              columns,
              null,
              Collections.singletonMap(REPLICATION_FACTOR, "1"),
              Transforms.EMPTY_TRANSFORM,
              Distributions.hash(1, NamedReference.field("id")),
              Indexes.EMPTY_INDEXES);

      Assertions.assertTrue(sql.contains("DEFAULT " + expectedDefault + " "), sql);
      Mockito.verify(versionDataSource, Mockito.times(1)).getConnection();
    }
  }

  @Test
  public void testCreateTablePlainStringDefaultSkipsVersionLookup() throws Exception {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    DataSource versionDataSource = Mockito.mock(DataSource.class);
    ops.setDataSource(versionDataSource);
    JdbcColumn[] columns = {
      JdbcColumn.builder().withName("id").withType(Types.IntegerType.get()).build(),
      JdbcColumn.builder()
          .withName("owner")
          .withType(Types.VarCharType.of(64))
          .withDefaultValue(Literals.varcharLiteral(64, "plain"))
          .build()
    };

    String sql =
        ops.generateCreateTableSql(
            "test_table",
            columns,
            null,
            Collections.singletonMap(REPLICATION_FACTOR, "1"),
            Transforms.EMPTY_TRANSFORM,
            Distributions.hash(1, NamedReference.field("id")),
            Indexes.EMPTY_INDEXES);

    Assertions.assertTrue(sql.contains("DEFAULT 'plain' "), sql);
    Mockito.verifyNoInteractions(versionDataSource);
  }

  @Test
  public void testCreateTableWithAutoIncrementAndStringDefaultSharesVersionLookupAndValidatesFirst()
      throws Exception {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    DataSource versionDataSource = mockVersionDataSource("doris-3.0.6.2-rc01-910c4249c5");
    ops.setDataSource(versionDataSource);
    JdbcColumn[] columns = {
      JdbcColumn.builder()
          .withName("id")
          .withType(Types.LongType.get())
          .withNullable(false)
          .withAutoIncrement(true)
          .build(),
      JdbcColumn.builder()
          .withName("owner")
          .withType(Types.VarCharType.of(64))
          .withDefaultValue(Literals.varcharLiteral(64, "O'Brien \\ \"x\""))
          .build()
    };

    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            ops.generateCreateTableSql(
                "test_table",
                columns,
                null,
                Collections.singletonMap(REPLICATION_FACTOR, "1"),
                Transforms.EMPTY_TRANSFORM,
                null,
                Indexes.EMPTY_INDEXES));
    Mockito.verifyNoInteractions(versionDataSource);

    Index[] primaryKey = {
      Indexes.of(Index.IndexType.PRIMARY_KEY, "PRIMARY", new String[][] {{"id"}})
    };
    IllegalArgumentException missingDistributionException =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                ops.generateCreateTableSql(
                    "test_table",
                    columns,
                    null,
                    Collections.singletonMap(REPLICATION_FACTOR, "1"),
                    Transforms.EMPTY_TRANSFORM,
                    null,
                    primaryKey));
    Assertions.assertTrue(
        missingDistributionException.getMessage().contains("Doris must set distribution"),
        missingDistributionException.getMessage());
    Mockito.verifyNoInteractions(versionDataSource);

    String sql =
        ops.generateCreateTableSql(
            "test_table",
            columns,
            null,
            Collections.singletonMap(REPLICATION_FACTOR, "1"),
            Transforms.EMPTY_TRANSFORM,
            Distributions.hash(1, NamedReference.field("id")),
            primaryKey);

    Assertions.assertTrue(sql.contains("AUTO_INCREMENT"), sql);
    Assertions.assertTrue(sql.contains("DEFAULT \"O'Brien \\\\ \\\"x\\\"\" "), sql);
    Mockito.verify(versionDataSource, Mockito.times(1)).getConnection();
  }

  private static DataSource mockVersionDataSource(String dorisVersion) throws Exception {
    // FRONTENDS() exposes the Doris version instead of the MySQL protocol version.
    DataSource dataSource = Mockito.mock(DataSource.class);
    Connection connection = Mockito.mock(Connection.class);
    Statement statement = Mockito.mock(Statement.class);
    ResultSet resultSet = Mockito.mock(ResultSet.class);
    Mockito.when(dataSource.getConnection()).thenReturn(connection);
    Mockito.when(connection.createStatement()).thenReturn(statement);
    Mockito.when(statement.executeQuery("SELECT Version FROM FRONTENDS()")).thenReturn(resultSet);
    Mockito.when(resultSet.next()).thenReturn(true);
    Mockito.when(resultSet.getString(1)).thenReturn(dorisVersion);
    return dataSource;
  }

  private static Stream<TableChange> nestedColumnChanges() {
    String[] fieldName = {"parent", "child"};
    return Stream.of(
        TableChange.addColumn(fieldName, Types.LongType.get()),
        TableChange.updateColumnComment(fieldName, "new comment"),
        TableChange.updateColumnPosition(fieldName, TableChange.ColumnPosition.first()),
        TableChange.deleteColumn(fieldName, false),
        TableChange.updateColumnType(fieldName, Types.LongType.get()),
        TableChange.renameColumn(fieldName, "renamed_col"));
  }

  @Test
  public void testSetPropertyEscapesKeyAndValue() {
    TestableDorisTableOperations ops = new TestableDorisTableOperations();
    String sql =
        ops.alterTableSql(
            "test_table",
            TableChange.setProperty("key\"name", "owner's \"comment\" C:\\tmp\"); --"),
            TableChange.setProperty("plain", "value"));
    Assertions.assertEquals(
        "ALTER TABLE `test_table`\n"
            + "set (\"key\"\"name\" = \"owner's \"\"comment\"\" C:\\\\tmp\"\"); --\",\n"
            + "\"plain\" = \"value\");",
        sql);
  }
}
