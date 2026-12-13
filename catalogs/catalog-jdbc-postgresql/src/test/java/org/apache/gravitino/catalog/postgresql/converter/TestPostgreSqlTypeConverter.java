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

import static org.apache.gravitino.catalog.jdbc.converter.JdbcTypeConverter.DATE;
import static org.apache.gravitino.catalog.jdbc.converter.JdbcTypeConverter.TEXT;
import static org.apache.gravitino.catalog.jdbc.converter.JdbcTypeConverter.TIME;
import static org.apache.gravitino.catalog.jdbc.converter.JdbcTypeConverter.TIMESTAMP;
import static org.apache.gravitino.catalog.jdbc.converter.JdbcTypeConverter.VARCHAR;
import static org.apache.gravitino.catalog.postgresql.converter.PostgreSqlTypeConverter.ARRAY_TOKEN;
import static org.apache.gravitino.catalog.postgresql.converter.PostgreSqlTypeConverter.BIGSERIAL;
import static org.apache.gravitino.catalog.postgresql.converter.PostgreSqlTypeConverter.BOOL;
import static org.apache.gravitino.catalog.postgresql.converter.PostgreSqlTypeConverter.BPCHAR;
import static org.apache.gravitino.catalog.postgresql.converter.PostgreSqlTypeConverter.BYTEA;
import static org.apache.gravitino.catalog.postgresql.converter.PostgreSqlTypeConverter.FLOAT_4;
import static org.apache.gravitino.catalog.postgresql.converter.PostgreSqlTypeConverter.FLOAT_8;
import static org.apache.gravitino.catalog.postgresql.converter.PostgreSqlTypeConverter.INT_2;
import static org.apache.gravitino.catalog.postgresql.converter.PostgreSqlTypeConverter.INT_4;
import static org.apache.gravitino.catalog.postgresql.converter.PostgreSqlTypeConverter.INT_8;
import static org.apache.gravitino.catalog.postgresql.converter.PostgreSqlTypeConverter.JDBC_ARRAY_PREFIX;
import static org.apache.gravitino.catalog.postgresql.converter.PostgreSqlTypeConverter.JSON;
import static org.apache.gravitino.catalog.postgresql.converter.PostgreSqlTypeConverter.JSONB;
import static org.apache.gravitino.catalog.postgresql.converter.PostgreSqlTypeConverter.NUMERIC;
import static org.apache.gravitino.catalog.postgresql.converter.PostgreSqlTypeConverter.SERIAL;
import static org.apache.gravitino.catalog.postgresql.converter.PostgreSqlTypeConverter.SMALLSERIAL;
import static org.apache.gravitino.catalog.postgresql.converter.PostgreSqlTypeConverter.UUID;

import org.apache.gravitino.catalog.jdbc.converter.JdbcTypeConverter;
import org.apache.gravitino.rel.types.Type;
import org.apache.gravitino.rel.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/**
 * Unit test for {@link org.apache.gravitino.catalog.postgresql.converter.PostgreSqlTypeConverter}.
 */
public class TestPostgreSqlTypeConverter {

  private static final PostgreSqlTypeConverter POSTGRE_SQL_TYPE_CONVERTER =
      new PostgreSqlTypeConverter();
  private static final String USER_DEFINED_TYPE = "user_defined";

  @Test
  void testExternalTypeMustBeASingleDeclaration() {
    for (String declaration :
        new String[] {
          "int); CREATE TABLE injected_marker(id int); --",
          "int, extra int",
          "int DEFAULT 1",
          "int NOT NULL",
          "int CHECK (true)",
          "int UNIQUE",
          "int/*comment*/",
          "int--comment",
          "numeric(10,2), extra text",
          "int;SELECT 1",
          "geometry(Point,4326), extra int",
          "geometry(Point,4326) DEFAULT NULL",
          "geometry(Point,abs(4326))",
          "geometry(Point,4326 /*comment*/)",
          "int ARRAY NOT NULL",
          "\"closed\";SELECT 1",
          "int\u0000",
          "",
          " "
        }) {
      Assertions.assertThrows(
          IllegalArgumentException.class,
          () -> POSTGRE_SQL_TYPE_CONVERTER.fromGravitino(Types.ExternalType.of(declaration)),
          declaration);
    }
  }

  @Test
  void testNativeTypeDeclarationsRemainSupported() {
    for (String declaration :
        new String[] {
          "inet",
          "national character(3)",
          "national char(3)",
          "national character varying(3)",
          "int ARRAY",
          "int ARRAY[3]",
          "int ARRAY[]",
          "geometry(Point,4326)",
          "public.geometry(PointZ,4326)[]",
          "geography(LINESTRING,4326)",
          "numeric",
          "numeric(1000,0)",
          "numeric(2,-3)",
          "numeric(3,5)[]",
          "pg_catalog.int4",
          "\"custom schema\".\"custom type\"[]",
          "\"semi;colon\"",
          "\"quote\"\"inside\"",
          "\"user-defined\"",
          "character varying(12)",
          "double precision[]",
          "timestamp(6) without time zone",
          "time(3) with time zone",
          "bit varying(8)",
          "interval day to second(6)",
          "interval year to month"
        }) {
      Assertions.assertEquals(
          declaration,
          POSTGRE_SQL_TYPE_CONVERTER.fromGravitino(Types.ExternalType.of(declaration)),
          declaration);
    }
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            POSTGRE_SQL_TYPE_CONVERTER.fromGravitino(
                Types.ListType.nullable(Types.ExternalType.of("int, extra int"))));
  }

  @Test
  void testLongArrayDeclarationDoesNotOverflowTheValidatorStack() {
    String declaration = "int" + "[]".repeat(10000);
    Assertions.assertEquals(
        declaration, POSTGRE_SQL_TYPE_CONVERTER.fromGravitino(Types.ExternalType.of(declaration)));
  }

  @Test
  void testUnboundedVarcharDriverSentinelMapsToString() {
    checkJdbcTypeToGravitinoType(Types.StringType.get(), VARCHAR, Integer.MAX_VALUE, null, 0);
    checkJdbcTypeToGravitinoType(Types.StringType.get(), VARCHAR, null, null, 0);
    checkJdbcTypeToGravitinoType(Types.StringType.get(), VARCHAR, 0, null, 0);
    checkJdbcTypeToGravitinoType(Types.VarCharType.of(255), VARCHAR, 255, null, 0);
  }

  @Test
  public void testToGravitinoType() {
    checkJdbcTypeToGravitinoType(Types.ShortType.get(), SMALLSERIAL, null, null, 0);
    checkJdbcTypeToGravitinoType(Types.IntegerType.get(), SERIAL, null, null, 0);
    checkJdbcTypeToGravitinoType(Types.LongType.get(), BIGSERIAL, null, null, 0);
    checkJdbcTypeToGravitinoType(Types.BooleanType.get(), BOOL, null, null, 0);
    checkJdbcTypeToGravitinoType(Types.ShortType.get(), INT_2, null, null, 0);
    checkJdbcTypeToGravitinoType(Types.IntegerType.get(), INT_4, null, null, 0);
    checkJdbcTypeToGravitinoType(Types.LongType.get(), INT_8, null, null, 0);
    checkJdbcTypeToGravitinoType(Types.FloatType.get(), FLOAT_4, null, null, 0);
    checkJdbcTypeToGravitinoType(Types.DoubleType.get(), FLOAT_8, null, null, 0);
    checkJdbcTypeToGravitinoType(Types.DateType.get(), DATE, null, null, 0);
    checkJdbcTypeToGravitinoType(Types.TimeType.of(0), TIME, null, null, 0);
    checkJdbcTypeToGravitinoType(Types.TimeType.of(0), TIME, 8, null, 0);
    checkJdbcTypeToGravitinoType(Types.TimeType.of(3), TIME, 12, null, 3);
    checkJdbcTypeToGravitinoType(Types.TimeType.of(6), TIME, 15, null, 6);
    checkJdbcTypeToGravitinoType(Types.TimestampType.withoutTimeZone(0), TIMESTAMP, null, null, 0);
    checkJdbcTypeToGravitinoType(Types.TimestampType.withoutTimeZone(0), TIMESTAMP, 19, null, 0);
    checkJdbcTypeToGravitinoType(Types.TimestampType.withoutTimeZone(3), TIMESTAMP, 23, null, 3);
    checkJdbcTypeToGravitinoType(Types.TimestampType.withoutTimeZone(6), TIMESTAMP, 26, null, 6);
    checkJdbcTypeToGravitinoType(Types.DecimalType.of(10, 2), NUMERIC, 10, 2, 0);
    // Unconstrained NUMERIC (no precision) returns columnSize=0 from JDBC metadata; its precision
    // and scale vary per row, so it is reported as an external type instead of a decimal.
    checkJdbcTypeToGravitinoType(Types.ExternalType.of(NUMERIC), NUMERIC, 0, 0, 0);
    checkJdbcTypeToGravitinoType(Types.ExternalType.of(NUMERIC), NUMERIC, null, null, 0);
    checkJdbcTypeToGravitinoType(Types.DecimalType.of(9, 0), NUMERIC, 9, 0, 0);
    checkJdbcTypeToGravitinoType(Types.DecimalType.of(18, 0), NUMERIC, 18, 0, 0);
    checkJdbcTypeToGravitinoType(Types.DecimalType.of(20, 0), NUMERIC, 20, 0, 0);
    checkJdbcTypeToGravitinoType(Types.VarCharType.of(20), VARCHAR, 20, null, 0);
    checkJdbcTypeToGravitinoType(Types.FixedCharType.of(20), BPCHAR, 20, null, 0);
    checkJdbcTypeToGravitinoType(Types.StringType.get(), TEXT, null, null, 0);
    checkJdbcTypeToGravitinoType(Types.BinaryType.get(), BYTEA, null, null, 0);
    checkJdbcTypeToGravitinoType(Types.UUIDType.get(), UUID, null, null, 0);
    checkJdbcTypeToGravitinoType(
        Types.ExternalType.of(USER_DEFINED_TYPE), USER_DEFINED_TYPE, null, null, 0);
  }

  @Test
  public void testJsonType() {
    // PostgreSQL json and jsonb both map to the semi-structured VariantType on read. See #9892.
    checkJdbcTypeToGravitinoType(Types.VariantType.get(), JSON, null, null, 0);
    checkJdbcTypeToGravitinoType(Types.VariantType.get(), JSONB, null, null, 0);
    // VariantType writes back as jsonb (the indexable, stored form). json and jsonb therefore do
    // not round-trip to the same spelling; this is an intended normalization.
    checkGravitinoTypeToJdbcType(JSONB, Types.VariantType.get());
  }

  @Test
  public void testArrayType() {
    Type elmentType = Types.IntegerType.get();
    Type list1 = Types.ListType.of(elmentType, true);

    checkGravitinoTypeToJdbcType(INT_4 + ARRAY_TOKEN, list1);
    // PostgreSQL array elements are always nullable
    checkJdbcTypeToGravitinoType(list1, JDBC_ARRAY_PREFIX + INT_4, null, null, 0);

    // element nullability is not enforced, PostgreSQL cannot declare it either way
    checkGravitinoTypeToJdbcType(INT_4 + ARRAY_TOKEN, Types.ListType.of(elmentType, false));

    // not support multidimensional
    Type list2 = Types.ListType.of(list1, true);
    Assertions.assertThrowsExactly(
        IllegalArgumentException.class,
        () -> checkGravitinoTypeToJdbcType(INT_4 + ARRAY_TOKEN, list2));
  }

  @Test
  public void testCharArrayArrayType() {
    // CHAR(n)[] (type name "_bpchar") carries its element length through the column size; the
    // element bean must keep it or toGravitino unboxes a null column size and fails with an NPE.
    checkJdbcTypeToGravitinoType(
        Types.ListType.nullable(Types.FixedCharType.of(5)),
        JDBC_ARRAY_PREFIX + BPCHAR,
        5,
        null,
        null);
    checkJdbcTypeToGravitinoType(
        Types.ListType.nullable(Types.VarCharType.of(20)),
        JDBC_ARRAY_PREFIX + VARCHAR,
        20,
        null,
        null);
  }

  @Test
  void testCharArrayWithoutLengthMetadataStillLoads() {
    checkJdbcTypeToGravitinoType(
        Types.ListType.nullable(Types.ExternalType.of("bpchar")), "_bpchar", null, null, null);
    checkJdbcTypeToGravitinoType(
        Types.ListType.nullable(Types.ExternalType.of("bpchar")), "_bpchar", 0, null, null);
    checkJdbcTypeToGravitinoType(
        Types.ListType.nullable(Types.ExternalType.of("bpchar")),
        "_bpchar",
        Integer.MAX_VALUE,
        null,
        null);
    checkJdbcTypeToGravitinoType(
        Types.ExternalType.of("bpchar"), BPCHAR, Integer.MAX_VALUE, null, null);
    checkJdbcTypeToGravitinoType(
        Types.ListType.nullable(Types.StringType.get()), "_varchar", Integer.MAX_VALUE, null, null);
  }

  @Test
  void testNumericArrayElementMetadata() {
    checkJdbcTypeToGravitinoType(
        Types.ListType.nullable(Types.DecimalType.of(10, 2)), "_numeric", 10, 2, null);
    checkJdbcTypeToGravitinoType(
        Types.ListType.nullable(Types.ExternalType.of("numeric")), "_numeric", 0, 0, null);
    // pgjdbc getColumns reports display width rather than precision for unconstrained arrays.
    checkJdbcTypeToGravitinoType(
        Types.ListType.nullable(Types.ExternalType.of("numeric")), "_numeric", 131089, 0, null);
    checkJdbcTypeToGravitinoType(
        Types.ListType.nullable(Types.ExternalType.of("numeric(1000,0)")),
        "_numeric",
        1000,
        0,
        null);
    checkJdbcTypeToGravitinoType(
        Types.ListType.nullable(Types.ExternalType.of("numeric(39,0)")), "_numeric", 39, 0, null);
    checkJdbcTypeToGravitinoType(
        Types.ListType.nullable(Types.ExternalType.of("numeric(2,-3)")), "_numeric", 2, 2045, null);
  }

  @Test
  void testTemporalArrayElementMetadata() {
    for (int precision : new int[] {0, 3, 6}) {
      checkJdbcTypeToGravitinoType(
          Types.ListType.nullable(Types.TimeType.of(precision)), "_time", null, null, precision);
      checkJdbcTypeToGravitinoType(
          Types.ListType.nullable(Types.TimestampType.withoutTimeZone(precision)),
          "_timestamp",
          null,
          null,
          precision);
      checkJdbcTypeToGravitinoType(
          Types.ListType.nullable(Types.TimestampType.withTimeZone(precision)),
          "_timestamptz",
          null,
          null,
          precision);
    }
  }

  @Test
  public void testConstrainedNumericOutsideDecimalLimits() {
    checkJdbcTypeToGravitinoType(Types.ExternalType.of("numeric(39,0)"), NUMERIC, 39, 0, 0);
    checkJdbcTypeToGravitinoType(Types.ExternalType.of("numeric(1000,0)"), NUMERIC, 1000, 0, 0);
    checkJdbcTypeToGravitinoType(Types.ExternalType.of("numeric(2,-3)"), NUMERIC, 2, -3, 0);
    // PostgreSQL JDBC metadata can expose a negative scale as an unsigned 11-bit value.
    checkJdbcTypeToGravitinoType(Types.ExternalType.of("numeric(2,-3)"), NUMERIC, 2, 2045, 0);
    checkJdbcTypeToGravitinoType(Types.ExternalType.of("numeric(3,5)"), NUMERIC, 3, 5, 0);
    checkJdbcTypeToGravitinoType(Types.DecimalType.of(38, 38), NUMERIC, 38, 38, 0);
    checkJdbcTypeToGravitinoType(Types.DecimalType.of(38, 0), NUMERIC, 38, null, 0);
    for (String declaration : new String[] {"numeric(39,0)", "numeric(2,-3)", "numeric(3,5)"}) {
      checkGravitinoTypeToJdbcType(declaration, Types.ExternalType.of(declaration));
    }
  }

  @Test
  public void testFromGravitinoType() {
    checkGravitinoTypeToJdbcType(BOOL, Types.BooleanType.get());
    checkGravitinoTypeToJdbcType(INT_2, Types.ShortType.get());
    checkGravitinoTypeToJdbcType(INT_4, Types.IntegerType.get());
    checkGravitinoTypeToJdbcType(INT_8, Types.LongType.get());
    checkGravitinoTypeToJdbcType(FLOAT_4, Types.FloatType.get());
    checkGravitinoTypeToJdbcType(FLOAT_8, Types.DoubleType.get());
    checkGravitinoTypeToJdbcType(DATE, Types.DateType.get());
    checkGravitinoTypeToJdbcType(TIME, Types.TimeType.get());
    checkGravitinoTypeToJdbcType(TIMESTAMP, Types.TimestampType.withoutTimeZone());
    checkGravitinoTypeToJdbcType(NUMERIC + "(10,2)", Types.DecimalType.of(10, 2));
    checkGravitinoTypeToJdbcType(VARCHAR + "(20)", Types.VarCharType.of(20));
    checkGravitinoTypeToJdbcType(BPCHAR + "(20)", Types.FixedCharType.of(20));
    checkGravitinoTypeToJdbcType(TEXT, Types.StringType.get());
    checkGravitinoTypeToJdbcType(BYTEA, Types.BinaryType.get());
    checkGravitinoTypeToJdbcType(UUID, Types.UUIDType.get());
    checkGravitinoTypeToJdbcType(USER_DEFINED_TYPE, Types.ExternalType.of(USER_DEFINED_TYPE));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> POSTGRE_SQL_TYPE_CONVERTER.fromGravitino(Types.UnparsedType.of(USER_DEFINED_TYPE)));
  }

  protected void checkGravitinoTypeToJdbcType(String jdbcTypeName, Type gravitinoType) {
    Assertions.assertEquals(jdbcTypeName, POSTGRE_SQL_TYPE_CONVERTER.fromGravitino(gravitinoType));
  }

  protected void checkJdbcTypeToGravitinoType(
      Type gravitinoType,
      String jdbcTypeName,
      Integer columnSize,
      Integer scale,
      Integer datetimePrecision) {
    JdbcTypeConverter.JdbcTypeBean typeBean =
        createTypeBean(jdbcTypeName, columnSize, scale, datetimePrecision);
    Assertions.assertEquals(gravitinoType, POSTGRE_SQL_TYPE_CONVERTER.toGravitino(typeBean));
  }

  protected static JdbcTypeConverter.JdbcTypeBean createTypeBean(
      String typeName, Integer columnSize, Integer scale, Integer datetimePrecision) {
    return new JdbcTypeConverter.JdbcTypeBean(typeName) {
      {
        setColumnSize(columnSize);
        setScale(scale);
        setDatetimePrecision(datetimePrecision);
      }
    };
  }
}
