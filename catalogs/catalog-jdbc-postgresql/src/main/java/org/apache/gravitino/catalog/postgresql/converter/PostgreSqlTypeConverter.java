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
package org.apache.gravitino.catalog.postgresql.converter;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import java.util.Optional;
import java.util.regex.Pattern;
import javax.annotation.Nullable;
import org.apache.gravitino.catalog.jdbc.converter.JdbcTypeConverter;
import org.apache.gravitino.rel.types.Type;
import org.apache.gravitino.rel.types.Types;
import org.apache.gravitino.rel.types.Types.ListType;

public class PostgreSqlTypeConverter extends JdbcTypeConverter {

  static final String BOOL = "bool";
  static final String INT_2 = "int2";
  static final String INT_4 = "int4";
  static final String INT_8 = "int8";
  static final String FLOAT_4 = "float4";
  static final String FLOAT_8 = "float8";

  static final String TIMESTAMP_TZ = "timestamptz";
  static final String NUMERIC = "numeric";
  static final String BPCHAR = "bpchar";
  static final String BYTEA = "bytea";
  static final String UUID = "uuid";
  static final String JSON = "json";
  static final String JSONB = "jsonb";
  static final String SERIAL = "serial";
  static final String SMALLSERIAL = "smallserial";
  static final String BIGSERIAL = "bigserial";
  @VisibleForTesting static final String JDBC_ARRAY_PREFIX = "_";
  @VisibleForTesting static final String ARRAY_TOKEN = "[]";

  private static final int MAX_NUMERIC_PRECISION = 1000;

  // Match a type declaration, not an arbitrary SQL fragment. Quoted identifiers may contain SQL
  // punctuation safely; modifier tokens and array suffixes cannot introduce DDL clauses.
  private static final String TYPE_IDENTIFIER =
      "(?:[\\p{L}_][\\p{L}\\p{N}_$]*|\"(?:[^\"]|\"\")++\")";
  private static final String TYPE_MODIFIER = "(?:[+-]?\\d++|" + TYPE_IDENTIFIER + ")";
  private static final String TYPE_MODIFIERS =
      "(?:\\s*\\(\\s*" + TYPE_MODIFIER + "(?:\\s*,\\s*" + TYPE_MODIFIER + ")*+\\s*\\))?";
  private static final Pattern EXTERNAL_TYPE_DECLARATION =
      Pattern.compile(
          "(?:"
              + TYPE_IDENTIFIER
              + "(?:\\s*\\.\\s*"
              + TYPE_IDENTIFIER
              + ")?"
              + TYPE_MODIFIERS
              + "|(?:double\\s+precision|(?:character|char|bit)\\s+varying|national\\s+(?:character|char)(?:\\s+varying)?)"
              + TYPE_MODIFIERS
              + "|(?:timestamp|time)"
              + TYPE_MODIFIERS
              + "\\s+(?:with|without)\\s+time\\s+zone"
              + "|interval\\s+(?:year|month|day|hour|minute|second)(?:\\s+to\\s+(?:month|day|hour|minute|second))?"
              + TYPE_MODIFIERS
              + ")(?:\\s+ARRAY(?:\\s*\\[\\s*\\d*+\\s*\\])?|(?:\\s*\\[\\s*\\d*+\\s*\\])*+)",
          Pattern.CASE_INSENSITIVE);

  @Override
  public Type toGravitino(JdbcTypeBean typeBean) {
    String typeName = typeBean.getTypeName().toLowerCase();
    if (typeName.startsWith(JDBC_ARRAY_PREFIX)) {
      return toGravitinoArrayType(typeName, typeBean);
    }
    switch (typeName) {
      case BOOL:
        return Types.BooleanType.get();
      case SMALLSERIAL:
      case INT_2:
        return Types.ShortType.get();
      case SERIAL:
      case INT_4:
        return Types.IntegerType.get();
      case BIGSERIAL:
      case INT_8:
        return Types.LongType.get();
      case FLOAT_4:
        return Types.FloatType.get();
      case FLOAT_8:
        return Types.DoubleType.get();
      case DATE:
        return Types.DateType.get();
      case TIME:
        return Optional.ofNullable(typeBean.getDatetimePrecision())
            .map(Types.TimeType::of)
            .orElseGet(Types.TimeType::get);
      case TIMESTAMP:
        return Optional.ofNullable(typeBean.getDatetimePrecision())
            .map(Types.TimestampType::withoutTimeZone)
            .orElseGet(Types.TimestampType::withoutTimeZone);
      case TIMESTAMP_TZ:
        return Optional.ofNullable(typeBean.getDatetimePrecision())
            .map(Types.TimestampType::withTimeZone)
            .orElseGet(Types.TimestampType::withTimeZone);
      case NUMERIC:
        Integer columnSize = typeBean.getColumnSize();
        Integer scale = typeBean.getScale();
        // An unconstrained NUMERIC accepts values whose precision and scale vary per row, up to
        // 131072 digits before and 16383 after the decimal point, which no DecimalType can
        // describe, so it is reported as an external type. The driver reports column size 0 for it,
        // null is handled defensively.
        if (columnSize == null || columnSize == 0) {
          return Types.ExternalType.of(NUMERIC);
        }
        int numericScale = scale == null ? 0 : scale;
        // PostgreSQL stores scale as a signed 11-bit value. JDBC metadata can expose the
        // unsigned representation, for example 2045 for NUMERIC(2, -3).
        // PostgreSQL's numeric_typmod_scale sign-extends the low 11 bits:
        // https://github.com/postgres/postgres/blob/REL_15_0/src/backend/utils/adt/numeric.c#L851-L864
        // pgjdbc 42.7.14 TypeInfoCache.getScale instead returns the low 16 bits unsigned:
        // https://github.com/pgjdbc/pgjdbc/blob/REL42.7.14/pgjdbc/src/main/java/org/postgresql/jdbc/TypeInfoCache.java#L863-L875
        if (numericScale >= 1024 && numericScale <= 2047) {
          numericScale -= 2048;
        }
        if (columnSize > 38 || numericScale < 0 || numericScale > columnSize) {
          return Types.ExternalType.of(NUMERIC + "(" + columnSize + "," + numericScale + ")");
        }
        return Types.DecimalType.of(columnSize, numericScale);
      case VARCHAR:
        // Table metadata normalizes unbounded declarations to zero. Also accept pgjdbc's default
        // sentinel for callers supplying driver metadata directly.
        return typeBean.getColumnSize() == null
                || typeBean.getColumnSize() <= 0
                || typeBean.getColumnSize() == Integer.MAX_VALUE
            ? Types.StringType.get()
            : Types.VarCharType.of(typeBean.getColumnSize());
      case BPCHAR:
        // An unbounded bpchar ignores trailing spaces and is not equivalent to String.
        Integer length = typeBean.getColumnSize();
        return length == null || length <= 0 || length == Integer.MAX_VALUE
            ? Types.ExternalType.of(BPCHAR)
            : Types.FixedCharType.of(length);
      case TEXT:
        return Types.StringType.get();
      case BYTEA:
        return Types.BinaryType.get();
      case UUID:
        return Types.UUIDType.get();
      case JSON:
      case JSONB:
        // PostgreSQL has native json and jsonb types; map both to Gravitino's semi-structured
        // VariantType so the type carries cross-engine meaning instead of an opaque
        // ExternalType("json"/"jsonb"). Both read back as VariantType; fromGravitino writes jsonb.
        return Types.VariantType.get();
      default:
        return Types.ExternalType.of(typeBean.getTypeName());
    }
  }

  @Override
  public String fromGravitino(Type type) {
    if (type instanceof Types.BooleanType) {
      return BOOL;
    } else if (type instanceof Types.ShortType) {
      return INT_2;
    } else if (type instanceof Types.IntegerType) {
      return INT_4;
    } else if (type instanceof Types.LongType) {
      return INT_8;
    } else if (type instanceof Types.FloatType) {
      return FLOAT_4;
    } else if (type instanceof Types.DoubleType) {
      return FLOAT_8;
    } else if (type instanceof Types.StringType) {
      return TEXT;
    } else if (type instanceof Types.DateType) {
      return type.simpleString();
    } else if (type instanceof Types.TimeType) {
      return type.simpleString();
    } else if (type instanceof Types.TimestampType) {
      Types.TimestampType timestampType = (Types.TimestampType) type;
      String baseType = timestampType.hasTimeZone() ? TIMESTAMP_TZ : TIMESTAMP;
      return timestampType.hasPrecisionSet()
          ? String.format("%s(%d)", baseType, timestampType.precision())
          : baseType;
    } else if (type instanceof Types.DecimalType) {
      return NUMERIC
          + "("
          + ((Types.DecimalType) type).precision()
          + ","
          + ((Types.DecimalType) type).scale()
          + ")";
    } else if (type instanceof Types.VarCharType) {
      return VARCHAR + "(" + ((Types.VarCharType) type).length() + ")";
    } else if (type instanceof Types.FixedCharType) {
      return BPCHAR + "(" + ((Types.FixedCharType) type).length() + ")";
    } else if (type instanceof Types.BinaryType) {
      return BYTEA;
    } else if (type instanceof Types.UUIDType) {
      return UUID;
    } else if (type instanceof Types.VariantType) {
      // jsonb is the indexable, stored form; use it as the canonical write target for variant.
      return JSONB;
    } else if (type instanceof Types.ListType) {
      return fromGravitinoArrayType((ListType) type);
    } else if (type instanceof Types.ExternalType) {
      String declaration = ((Types.ExternalType) type).catalogString();
      Preconditions.checkArgument(
          isSingleTypeDeclaration(declaration),
          "PostgreSQL external type must be a single type declaration without DDL clauses: %s",
          declaration);
      return declaration;
    }
    throw new IllegalArgumentException(
        String.format(
            "Couldn't convert Gravitino type %s to PostgreSQL type", type.simpleString()));
  }

  static boolean isSingleTypeDeclaration(@Nullable String declaration) {
    return declaration != null
        && declaration.indexOf('\0') < 0
        && EXTERNAL_TYPE_DECLARATION.matcher(declaration.trim()).matches();
  }

  // PG doesn't support the multidimensional array internally. The current implementation does not
  // enforce the declared number of dimensions either. Arrays of a particular element type are all
  // considered to be of the same type, regardless of size or number of dimensions. So, declaring
  // the array size or number of dimensions in CREATE TABLE is simply documentation; it does not
  // affect run-time behavior.
  // https://www.postgresql.org/docs/current/arrays.html#ARRAYS-DECLARATION
  // PostgreSQL array elements always accept NULL and cannot be declared otherwise, so
  // elementNullable is ignored: a list declared with non-nullable elements is created as an
  // ordinary array whose elements accept NULL.
  private String fromGravitinoArrayType(ListType listType) {
    Type elementType = listType.elementType();
    Preconditions.checkArgument(
        !(elementType instanceof ListType),
        "PostgreSQL doesn't support multidimensional list internally, please use one dimensional list");
    String elementTypeString = fromGravitino(elementType);
    return elementTypeString + ARRAY_TOKEN;
  }

  private ListType toGravitinoArrayType(String typeName, JdbcTypeBean columnBean) {
    String elementTypeName = typeName.substring(JDBC_ARRAY_PREFIX.length(), typeName.length());
    // PostgreSQL has no dedicated element metadata for array columns: the driver reports the
    // element's type information (length, scale, precision) on the array column itself, encoded
    // through atttypmod. Propagate it to the element bean so constrained character, numeric and
    // temporal element types keep the same metadata as their scalar counterparts.
    JdbcTypeBean bean = new JdbcTypeBean(elementTypeName);
    Integer columnSize = columnBean.getColumnSize();
    // pgjdbc getColumns substitutes the display width (131089) when an unconstrained NUMERIC
    // array's precision is zero, because its JDBC type is ARRAY rather than NUMERIC. That width
    // is not a declared precision: PostgreSQL only allows explicit precision up to 1000.
    if (NUMERIC.equals(elementTypeName)
        && columnSize != null
        && columnSize > MAX_NUMERIC_PRECISION) {
      columnSize = 0;
    }
    bean.setColumnSize(columnSize);
    bean.setScale(columnBean.getScale());
    bean.setDatetimePrecision(columnBean.getDatetimePrecision());
    return ListType.nullable(toGravitino(bean));
  }
}
