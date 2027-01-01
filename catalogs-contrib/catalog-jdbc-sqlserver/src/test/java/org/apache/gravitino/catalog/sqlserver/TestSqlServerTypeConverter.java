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

import org.apache.gravitino.catalog.jdbc.converter.JdbcTypeConverter.JdbcTypeBean;
import org.apache.gravitino.rel.expressions.literals.Literals;
import org.apache.gravitino.rel.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class TestSqlServerTypeConverter {
  private final SqlServerTypeConverter converter = new SqlServerTypeConverter();

  @Test
  void testByteAndCodeUnitLengths() {
    var collation = new SqlServerTypeConverter.Collation("Latin1_General_100_CI_AS_SC", 1252, 2);
    Assertions.assertEquals(
        Types.VarCharType.of(100, "windows-1252", collation.name()),
        SqlServerTypeConverter.readType("varchar", 100, 0, 0, collation));
    Assertions.assertEquals(
        Types.VarCharType.of(100, "UTF-16", collation.name()),
        SqlServerTypeConverter.readType("nvarchar", 200, 0, 0, collation));
    Assertions.assertEquals(
        Types.StringType.of("UTF-16", collation.name()),
        SqlServerTypeConverter.readType("nvarchar", -1, 0, 0, collation));
    Assertions.assertEquals("char(8000)", converter.fromGravitino(Types.FixedCharType.of(8000)));
    Assertions.assertEquals(
        "nvarchar(4000)", converter.fromGravitino(Types.VarCharType.of(4000, "UTF-16", null)));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> converter.fromGravitino(Types.VarCharType.of(4001, "UTF-16", null)));
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> converter.fromGravitino(Types.VarCharType.of(8001)));
  }

  @Test
  void testJdbcNationalLengthAndMaxSentinel() {
    JdbcTypeBean national = new JdbcTypeBean("nvarchar");
    national.setColumnSize(100);
    Assertions.assertEquals(Types.VarCharType.of(100), converter.toGravitino(national));
    national.setColumnSize(1073741823);
    Assertions.assertEquals(Types.StringType.get(), converter.toGravitino(national));
  }

  @Test
  void testNationalCharsetAccountsForCollationVersion() {
    Assertions.assertEquals(
        "UCS-2",
        new SqlServerTypeConverter.Collation("SQL_Latin1_General_CP1_CI_AS", 1252, 0)
            .charset(true));
    Assertions.assertEquals(
        "UTF-16",
        new SqlServerTypeConverter.Collation("Japanese_XJIS_140_CI_AS", 932, 3).charset(true));
    Assertions.assertEquals(
        "CP932",
        new SqlServerTypeConverter.Collation("Japanese_XJIS_140_CI_AS", 932, 3).charset(false));
    Assertions.assertEquals(
        "UTF-8",
        new SqlServerTypeConverter.Collation("Latin1_General_100_BIN2_UTF8", 65001, 2)
            .charset(false));
  }

  @Test
  void testTsqlIdentifiersAndUnicodeDefaults() {
    Assertions.assertEquals("[one]]two]", SqlServerSql.identifier("one]two"));
    var type = Types.VarCharType.of(10, "UTF-16", "Latin1_General_100_CI_AS_SC");
    var value = Literals.of("漢'O", type);
    Assertions.assertEquals("N'漢''O'", new SqlServerDefaultValues().fromGravitino(value));
    Assertions.assertEquals(value, SqlServerDefaultValues.read("(N'漢''O')", type));
    Assertions.assertEquals(
        Literals.integerLiteral(-12),
        SqlServerDefaultValues.read("((-12))", Types.IntegerType.get()));
  }
}
