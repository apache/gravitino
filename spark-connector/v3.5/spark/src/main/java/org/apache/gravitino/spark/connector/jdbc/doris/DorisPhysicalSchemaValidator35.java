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

import com.google.common.collect.ImmutableSet;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.types.Type;
import org.apache.gravitino.rel.types.Types;
import org.apache.gravitino.spark.connector.SparkTypeConverter;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.execution.datasources.jdbc.JDBCOptions;
import org.apache.spark.sql.jdbc.JdbcDialects;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

/** Validates one authorized Doris table against FE and JDBC physical metadata. */
final class DorisPhysicalSchemaValidator35 {

  private static final Set<String> ORDINARY_TYPES =
      ImmutableSet.of(
          "bigint",
          "boolean",
          "date",
          "datev2",
          "datetime",
          "datetimev2",
          "decimal",
          "decimalv3",
          "double",
          "int",
          "integer",
          "smallint",
          "string",
          "text",
          "tinyint",
          "varchar");

  private DorisPhysicalSchemaValidator35() {}

  static void validate(
      Identifier identifier,
      Table logicalTable,
      StructType sparkPhysicalSchema,
      JDBCOptions jdbcOptions,
      SparkTypeConverter typeConverter) {
    List<PhysicalColumn> jdbcColumns;
    List<PhysicalColumn> feColumns;
    String stage = "JDBC connection";
    try (Connection connection =
        JdbcDialects.get(jdbcOptions.url()).createConnectionFactory(jdbcOptions).apply(-1)) {
      stage = "JDBC column metadata";
      jdbcColumns = loadJdbcColumns(connection, identifier);
      stage = "FE SHOW COLUMNS";
      feColumns = loadFeColumns(connection, identifier);
      stage = "JDBC connection close";
    } catch (SQLException | RuntimeException e) {
      throw physicalAccessFailure(identifier, stage, e);
    }
    validateColumns(
        identifier, logicalTable, sparkPhysicalSchema, jdbcColumns, feColumns, typeConverter);
  }

  private static List<PhysicalColumn> loadJdbcColumns(Connection connection, Identifier identifier)
      throws SQLException {
    DatabaseMetaData metadata = connection.getMetaData();
    String database = identifier.namespace()[0];
    String table = identifier.name();
    List<PhysicalColumn> columns = new ArrayList<>();
    try (ResultSet resultSet = metadata.getColumns(database, database, table, "%")) {
      while (resultSet.next()) {
        if (!table.equals(resultSet.getString("TABLE_NAME"))
            || (!database.equals(resultSet.getString("TABLE_CAT"))
                && !database.equals(resultSet.getString("TABLE_SCHEM")))) {
          continue;
        }
        String typeName = resultSet.getString("TYPE_NAME");
        columns.add(
            new PhysicalColumn(
                resultSet.getString("COLUMN_NAME"),
                typeName,
                nullableValue(resultSet.getInt("NULLABLE")),
                resultSet.getInt("ORDINAL_POSITION"),
                nullableInt(resultSet, "COLUMN_SIZE"),
                nullableInt(resultSet, "DECIMAL_DIGITS")));
      }
    }
    columns.sort(Comparator.comparingInt(PhysicalColumn::ordinal));
    return columns;
  }

  private static List<PhysicalColumn> loadFeColumns(Connection connection, Identifier identifier)
      throws SQLException {
    String database = quote(identifier.namespace()[0]);
    String table = quote(identifier.name());
    List<PhysicalColumn> columns = new ArrayList<>();
    try (Statement statement = connection.createStatement();
        ResultSet resultSet =
            statement.executeQuery("SHOW COLUMNS FROM " + database + "." + table)) {
      int ordinal = 0;
      while (resultSet.next()) {
        String typeName = resultSet.getString(2);
        columns.add(
            new PhysicalColumn(
                resultSet.getString(1),
                typeName,
                nullableValue(resultSet.getString(3)),
                ordinal++));
      }
    }
    return columns;
  }

  static void validateColumns(
      Identifier identifier,
      Table logicalTable,
      StructType sparkPhysicalSchema,
      List<PhysicalColumn> jdbcColumns,
      List<PhysicalColumn> feColumns,
      SparkTypeConverter typeConverter) {
    Column[] logicalColumns = logicalTable.columns();
    StructField[] sparkColumns = sparkPhysicalSchema.fields();
    if (logicalColumns.length != sparkColumns.length
        || logicalColumns.length != jdbcColumns.size()
        || logicalColumns.length != feColumns.size()) {
      throw mismatch(
          identifier, "column counts differ across logical, FE, JDBC, and Spark schemas");
    }

    Set<String> names = new HashSet<>();
    for (int index = 0; index < logicalColumns.length; index++) {
      Column logical = logicalColumns[index];
      StructField spark = sparkColumns[index];
      PhysicalColumn jdbc = jdbcColumns.get(index);
      PhysicalColumn fe = feColumns.get(index);
      if (!names.add(logical.name().toLowerCase(Locale.ROOT))) {
        throw mismatch(identifier, "duplicate logical column names");
      }
      if (!logical.name().equalsIgnoreCase(spark.name())
          || !logical.name().equalsIgnoreCase(jdbc.name())
          || !logical.name().equalsIgnoreCase(fe.name())) {
        throw mismatch(identifier, "column names or order differ");
      }
      Type logicalType = logical.dataType();
      // A JDBC display width can supply precision only when the logical schema also declares it.
      boolean hasLogicalDatetimePrecision =
          logicalType instanceof Types.TimestampType
              && ((Types.TimestampType) logicalType).hasPrecisionSet();
      String jdbcSignature = jdbc.signature(hasLogicalDatetimePrecision);
      String feSignature = fe.signature(false);
      if (jdbcSignature == null || feSignature == null) {
        throw mismatch(
            identifier, "invalid or conflicting DATETIME metadata for " + logical.name());
      }
      boolean sameTypeFamily = baseType(jdbc.typeName()).equals(baseType(fe.typeName()));
      boolean sameTypeSignature = jdbcSignature.equals(feSignature);
      if (!sameTypeFamily && !sameTypeSignature) {
        throw mismatch(identifier, "FE and JDBC type families differ for " + logical.name());
      }
      if (!sameTypeSignature) {
        throw mismatch(identifier, "FE and JDBC type signatures differ for " + logical.name());
      }
      boolean logicalJson =
          logicalType instanceof Types.ExternalType
              && "json".equalsIgnoreCase(((Types.ExternalType) logicalType).catalogString());
      boolean physicalJson = "json".equals(feSignature);
      if (logicalJson != physicalJson) {
        throw mismatch(identifier, "logical and physical JSON types differ for " + logical.name());
      }
      if (!physicalJson && !ORDINARY_TYPES.contains(baseType(fe.typeName()))) {
        throw mismatch(identifier, "unsupported Doris type for " + logical.name());
      }
      DataType expected = typeConverter.toSparkType(logical.dataType());
      // Spark 3.5.3 JdbcUtils.getCatalystType maps SMALLINT to IntegerType:
      // https://github.com/apache/spark/blob/v3.5.3/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/jdbc/JdbcUtils.scala
      // The existing JDBC table still scans it with the logical ShortType schema and JDBC
      // getShort().
      boolean compatibleSmallInt =
          "smallint".equals(baseType(jdbc.typeName()))
              && "smallint".equals(baseType(fe.typeName()))
              && DataTypes.ShortType.equals(expected)
              && DataTypes.IntegerType.equals(spark.dataType());
      if (!expected.equals(spark.dataType()) && !compatibleSmallInt) {
        throw mismatch(identifier, "logical and Spark physical types differ for " + logical.name());
      }
      validateLogicalTypeSignature(identifier, logical, feSignature);
      if (!jdbc.nullabilityKnown() || !fe.nullabilityKnown()) {
        throw mismatch(identifier, "FE or JDBC nullability is unknown for " + logical.name());
      }
      if (!Objects.equals(jdbc.nullable(), fe.nullable())) {
        throw mismatch(identifier, "FE and JDBC nullability differs for " + logical.name());
      }
      if (logical.nullable() != fe.nullable()) {
        throw mismatch(
            identifier, "logical and physical nullability differs for " + logical.name());
      }
    }
  }

  private static void validateLogicalTypeSignature(
      Identifier identifier, Column logical, String physicalSignature) {
    Type logicalType = logical.dataType();
    String expectedSignature = null;
    if (logicalType instanceof Types.VarCharType) {
      expectedSignature = "varchar(" + ((Types.VarCharType) logicalType).length() + ")";
    } else if (logicalType instanceof Types.FixedCharType) {
      expectedSignature = "char(" + ((Types.FixedCharType) logicalType).length() + ")";
    } else if (logicalType instanceof Types.DecimalType) {
      Types.DecimalType decimalType = (Types.DecimalType) logicalType;
      expectedSignature = "decimal(" + decimalType.precision() + "," + decimalType.scale() + ")";
    } else if (logicalType instanceof Types.TimestampType) {
      Types.TimestampType timestampType = (Types.TimestampType) logicalType;
      if (timestampType.hasPrecisionSet()) {
        expectedSignature = "datetime(" + timestampType.precision() + ")";
      }
    }
    if (expectedSignature != null && !expectedSignature.equals(physicalSignature)) {
      throw mismatch(
          identifier, "logical and physical type signatures differ for " + logical.name());
    }
  }

  private static String baseType(String typeName) {
    if (typeName == null) {
      return "";
    }
    String normalized = typeName.trim().toLowerCase(Locale.ROOT);
    int openingParenthesis = normalized.indexOf('(');
    return openingParenthesis < 0 ? normalized : normalized.substring(0, openingParenthesis).trim();
  }

  @Nullable
  private static String typeSignature(
      String typeName, Integer size, Integer scale, boolean inferDatetimePrecision) {
    if (typeName == null) {
      return "";
    }
    String normalized = typeName.trim().toLowerCase(Locale.ROOT).replace(" ", "");
    String base = baseType(normalized);
    switch (base) {
      case "datev2":
        return "date";
      case "datetime":
      case "datetimev2":
        return datetimeSignature(normalized, base, size, scale, inferDatetimePrecision);
      case "decimalv3":
        base = "decimal";
        break;
      case "string":
      case "text":
      case "longvarchar":
        return "string";
      default:
        break;
    }

    String parameters = parameters(normalized);
    if (parameters.isEmpty() && size != null) {
      if ("decimal".equals(base) && scale != null) {
        parameters = "(" + size + "," + scale + ")";
      } else if ("char".equals(base) || "varchar".equals(base)) {
        parameters = "(" + size + ")";
      }
    }
    return base + parameters;
  }

  @Nullable
  private static String datetimeSignature(
      String typeName, String base, Integer size, Integer scale, boolean inferPrecision) {
    Integer precision = scale;
    if (!typeName.equals(base)) {
      String suffix = typeName.substring(base.length());
      if (!suffix.matches("\\([0-6]\\)")) {
        return null;
      }
      int declared = suffix.charAt(1) - '0';
      if (scale != null && scale != declared) {
        return null;
      }
      precision = declared;
    }
    if (precision != null && (precision < 0 || precision > 6)) {
      return null;
    }
    // Connector/J 8.0.33 can report a NULL scale for DATETIME. Its getColumns width
    // includes 19 date/time characters and, for fractional values, a dot and the precision.
    if (size != null && (size == 19 || (size >= 21 && size <= 26))) {
      int widthPrecision = size == 19 ? 0 : size - 20;
      if (precision != null && precision != widthPrecision) {
        return null;
      }
      if (precision == null && widthPrecision > 0) {
        if (!inferPrecision) {
          return null;
        }
        precision = widthPrecision;
      }
    }
    return "datetime(" + (precision == null ? 0 : precision) + ")";
  }

  private static String parameters(String typeName) {
    int openingParenthesis = typeName.indexOf('(');
    if (openingParenthesis < 0 || !typeName.endsWith(")")) {
      return "";
    }
    return typeName.substring(openingParenthesis);
  }

  private static Integer nullableInt(ResultSet resultSet, String column) throws SQLException {
    int value = resultSet.getInt(column);
    return resultSet.wasNull() ? null : value;
  }

  private static String quote(String identifier) {
    return "`" + identifier.replace("`", "``") + "`";
  }

  private static Boolean nullableValue(int value) {
    if (value == DatabaseMetaData.columnNoNulls) {
      return Boolean.FALSE;
    }
    if (value == DatabaseMetaData.columnNullable) {
      return Boolean.TRUE;
    }
    return null;
  }

  private static Boolean nullableValue(String value) {
    if ("YES".equalsIgnoreCase(value)) {
      return Boolean.TRUE;
    }
    if ("NO".equalsIgnoreCase(value)) {
      return Boolean.FALSE;
    }
    return null;
  }

  private static IllegalArgumentException mismatch(Identifier identifier, String reason) {
    return new IllegalArgumentException("Doris schema mismatch for " + identifier + ": " + reason);
  }

  static IllegalArgumentException physicalAccessFailure(
      Identifier identifier, String stage, Exception cause) {
    String diagnostics = "";
    if (cause instanceof SQLException) {
      SQLException sqlException = (SQLException) cause;
      String state = sqlException.getSQLState();
      if (state != null && state.matches("[A-Za-z0-9]{5}")) {
        diagnostics = " (SQLState " + state + ", vendor code " + sqlException.getErrorCode() + ")";
      }
    }
    return new IllegalArgumentException(
        "Doris physical schema validation failed during "
            + stage
            + " for "
            + identifier
            + diagnostics);
  }

  static final class PhysicalColumn {
    private final String name;
    private final String typeName;
    private final Boolean nullable;
    private final int ordinal;
    private final Integer size;
    private final Integer scale;

    PhysicalColumn(String name, String typeName, Boolean nullable, int ordinal) {
      this(name, typeName, nullable, ordinal, null, null);
    }

    private PhysicalColumn(
        String name, String typeName, Boolean nullable, int ordinal, Integer size, Integer scale) {
      this.name = name;
      this.typeName = typeName;
      this.nullable = nullable;
      this.ordinal = ordinal;
      this.size = size;
      this.scale = scale;
    }

    String name() {
      return name;
    }

    String typeName() {
      return typeName;
    }

    @Nullable
    String signature(boolean inferDatetimePrecision) {
      return typeSignature(typeName, size, scale, inferDatetimePrecision);
    }

    Boolean nullable() {
      return nullable;
    }

    boolean nullabilityKnown() {
      return nullable != null;
    }

    int ordinal() {
      return ordinal;
    }
  }
}
