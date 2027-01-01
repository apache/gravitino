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
package org.apache.gravitino.catalog.sqlserver;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Locale;
import java.util.Objects;
import java.util.regex.Pattern;
import javax.annotation.Nullable;
import org.apache.gravitino.catalog.jdbc.converter.JdbcTypeConverter;
import org.apache.gravitino.rel.types.Type;
import org.apache.gravitino.rel.types.Types;

final class SqlServerTypeConverter extends JdbcTypeConverter {
  private static final Pattern COLLATION_NAME = Pattern.compile("[A-Za-z0-9_]+");
  private static final String UTF16 = "UTF-16";
  private static final String UCS2 = "UCS-2";

  @Override
  public Type toGravitino(JdbcTypeBean type) {
    // JDBC sizes national types in two-byte units. The native metadata path receives bytes.
    String name = type.getTypeName().toLowerCase(Locale.ROOT);
    int size = Objects.requireNonNullElse(type.getColumnSize(), 0);
    int bytes =
        switch (name) {
          case "nchar", "nvarchar" -> size < 0 || size > 4000 ? -1 : size * 2;
          case "varchar", "varbinary" -> size > 8000 ? -1 : size;
          default -> size;
        };
    return readType(name, bytes, size, Objects.requireNonNullElse(type.getScale(), 0), null);
  }

  static Type readType(
      String name, int bytes, int precision, int scale, @Nullable Collation collation) {
    String nativeType = name.toLowerCase(Locale.ROOT);
    return switch (nativeType) {
      case "char", "varchar", "nchar", "nvarchar" -> {
        boolean national = nativeType.startsWith("n");
        String charset = collation == null ? null : collation.charset(national);
        String collate = collation == null ? null : collation.name();
        int length = national ? bytes / 2 : bytes;
        if (bytes == -1) {
          yield Types.StringType.of(charset, collate);
        }
        yield nativeType.endsWith("varchar")
            ? Types.VarCharType.of(length, charset, collate)
            : Types.FixedCharType.of(length, charset, collate);
      }
      case "bit" -> Types.BooleanType.get();
      case "tinyint" -> Types.ByteType.unsigned();
      case "smallint" -> Types.ShortType.get();
      case "int" -> Types.IntegerType.get();
      case "bigint" -> Types.LongType.get();
      case "real" -> Types.FloatType.get();
      case "float" -> precision <= 24 ? Types.FloatType.get() : Types.DoubleType.get();
      case "decimal", "numeric" -> Types.DecimalType.of(precision, scale);
      case "date" -> Types.DateType.get();
      case "time" -> Types.TimeType.of(scale);
      case "datetime2" -> Types.TimestampType.withoutTimeZone(scale);
      case "datetimeoffset" -> Types.TimestampType.withTimeZone(scale);
      case "uniqueidentifier" -> Types.UUIDType.get();
      case "binary" -> Types.FixedType.of(bytes);
      case "varbinary" ->
          bytes == -1 ? Types.BinaryType.get() : Types.ExternalType.of("varbinary(" + bytes + ")");
      default -> Types.ExternalType.of(name);
    };
  }

  @Override
  public String fromGravitino(Type type) {
    if (type instanceof Type.CharacterType character) {
      return renderCharacter(character, isNational(character));
    }
    return switch (type.name()) {
      case BOOLEAN -> "bit";
      case BYTE -> ((Type.IntegralType) type).signed() ? "smallint" : "tinyint";
      case SHORT -> ((Type.IntegralType) type).signed() ? "smallint" : "int";
      case INTEGER -> ((Type.IntegralType) type).signed() ? "int" : "bigint";
      case LONG -> ((Type.IntegralType) type).signed() ? "bigint" : "decimal(20,0)";
      case FLOAT -> "real";
      case DOUBLE -> "float(53)";
      case DECIMAL -> {
        Types.DecimalType decimal = (Types.DecimalType) type;
        yield "decimal(" + decimal.precision() + "," + decimal.scale() + ")";
      }
      case DATE -> "date";
      case TIME -> {
        Types.TimeType time = (Types.TimeType) type;
        yield temporalType("time", time.hasPrecisionSet() ? time.precision() : 7);
      }
      case TIMESTAMP -> {
        Types.TimestampType timestamp = (Types.TimestampType) type;
        yield temporalType(
            timestamp.hasTimeZone() ? "datetimeoffset" : "datetime2",
            timestamp.hasPrecisionSet() ? timestamp.precision() : 7);
      }
      case UUID -> "uniqueidentifier";
      case BINARY -> "varbinary(max)";
      case FIXED -> characterType("binary", ((Types.FixedType) type).length(), 8000);
      default -> throw new IllegalArgumentException("Unsupported SQL Server column type: " + type);
    };
  }

  String render(Connection connection, Type type, @Nullable Type previous) throws SQLException {
    if (!(type instanceof Type.CharacterType requested)) {
      return fromGravitino(type);
    }
    String charset = requested.charset().orElse(null);
    String collation = requested.collation().orElse(null);
    boolean national = isNational(requested);
    if (previous instanceof Type.CharacterType old && charset == null) {
      national = isNational(old);
      if (collation == null) {
        collation = old.collation().orElse(null);
      }
    }

    String sql = renderCharacter(requested, national);
    if (charset == null && collation == null) {
      return sql;
    }
    Collation resolved = resolveCollation(connection, collation);
    String effectiveCharset = resolved.charset(national);
    if (charset != null && !charset.equalsIgnoreCase(effectiveCharset)) {
      throw new IllegalArgumentException(
          "SQL Server collation "
              + resolved.name()
              + " uses "
              + effectiveCharset
              + " for "
              + sql
              + ", which does not match "
              + charset);
    }
    // Write the verified collation even if inferred from the database default for an explicit
    // charset. This keeps SQL Server from choosing another code page during ALTER.
    return sql + " COLLATE " + resolved.name();
  }

  private static boolean isNational(Type.CharacterType type) {
    return type.charset()
        .map(charset -> UTF16.equalsIgnoreCase(charset) || UCS2.equalsIgnoreCase(charset))
        .orElse(false);
  }

  private static String renderCharacter(Type.CharacterType type, boolean national) {
    String prefix = national ? "n" : "";
    int limit = national ? 4000 : 8000;
    return switch (type.name()) {
      case STRING -> prefix + "varchar(max)";
      case VARCHAR -> characterType(prefix + "varchar", ((Types.VarCharType) type).length(), limit);
      case FIXEDCHAR ->
          characterType(prefix + "char", ((Types.FixedCharType) type).length(), limit);
      default ->
          throw new IllegalArgumentException("Unsupported SQL Server character type: " + type);
    };
  }

  private static String temporalType(String name, int precision) {
    if (precision < 0 || precision > 7) {
      throw new IllegalArgumentException(
          "SQL Server " + name + " precision must be between 0 and 7");
    }
    return name + "(" + precision + ")";
  }

  private static Collation resolveCollation(Connection connection, @Nullable String collation)
      throws SQLException {
    String sql =
        "SELECT name, CONVERT(int, COLLATIONPROPERTY(name, 'CodePage')) AS code_page,"
            + " CONVERT(int, COLLATIONPROPERTY(name, 'Version')) AS collation_version"
            + " FROM sys.fn_helpcollations() WHERE name = COALESCE(?,"
            + " CONVERT(nvarchar(128), DATABASEPROPERTYEX(DB_NAME(), 'Collation')))";
    if (collation != null && !COLLATION_NAME.matcher(collation).matches()) {
      throw new IllegalArgumentException("Invalid SQL Server collation name: " + collation);
    }
    try (PreparedStatement query = connection.prepareStatement(sql)) {
      query.setNString(1, collation);
      try (ResultSet rows = query.executeQuery()) {
        if (!rows.next()) {
          throw new IllegalArgumentException("Unknown SQL Server collation: " + collation);
        }
        return new Collation(
            rows.getNString("name"), rows.getInt("code_page"), rows.getInt("collation_version"));
      }
    }
  }

  record Collation(String name, int codePage, int version) {
    Collation {
      if (!COLLATION_NAME.matcher(name).matches()) {
        throw new IllegalArgumentException("Invalid SQL Server collation name: " + name);
      }
    }

    String charset(boolean national) {
      if (national) {
        String upper = name.toUpperCase(Locale.ROOT);
        return version >= 3
                || upper.endsWith("_SC")
                || upper.contains("_SC_")
                || upper.endsWith("_UTF8")
            ? UTF16
            : UCS2;
      }
      if (codePage == 65001) {
        return "UTF-8";
      }
      if (codePage >= 1250 && codePage <= 1258) {
        return "windows-" + codePage;
      }
      if (codePage <= 0) {
        throw new IllegalArgumentException(
            "SQL Server collation has no non-national code page: " + name);
      }
      return "CP" + codePage;
    }
  }
}
