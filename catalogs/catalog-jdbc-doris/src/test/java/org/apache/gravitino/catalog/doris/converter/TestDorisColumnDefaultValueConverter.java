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
package org.apache.gravitino.catalog.doris.converter;

import static org.apache.gravitino.rel.Column.DEFAULT_VALUE_NOT_SET;
import static org.apache.gravitino.rel.Column.DEFAULT_VALUE_OF_CURRENT_TIMESTAMP;

import java.time.LocalDate;
import org.apache.gravitino.catalog.jdbc.converter.JdbcTypeConverter;
import org.apache.gravitino.rel.expressions.UnparsedExpression;
import org.apache.gravitino.rel.expressions.literals.Literal;
import org.apache.gravitino.rel.expressions.literals.Literals;
import org.apache.gravitino.rel.types.Decimal;
import org.apache.gravitino.rel.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/** Tests for converting Doris column default values to SQL and Gravitino expressions. */
public class TestDorisColumnDefaultValueConverter {

  private static final DorisColumnDefaultValueConverter CONVERTER =
      new DorisColumnDefaultValueConverter();

  @Test
  void testDecimalDefaultPrecisionBoundary() {
    JdbcTypeConverter.JdbcTypeBean type = new JdbcTypeConverter.JdbcTypeBean("decimal");
    type.setScale(4);
    type.setColumnSize(38);
    Assertions.assertEquals(
        Literals.decimalLiteral(Decimal.of("0", 38, 4)),
        CONVERTER.toGravitino(type, "0", false, false));
    type.setColumnSize(39);
    Assertions.assertEquals(
        UnparsedExpression.of("0"), CONVERTER.toGravitino(type, "0", false, false));
    Assertions.assertEquals(Literals.NULL, CONVERTER.toGravitino(type, null, false, true));
  }

  @Test
  public void testEscapeStringLikeDefaultValues() {
    Assertions.assertEquals(
        "\"owner's\\\\value\"",
        CONVERTER.fromGravitinoForAddColumn(
            Literals.of("owner's\\value", Types.VarCharType.of(255)), false));
    Assertions.assertEquals(
        "\"owner's\\\\value\"",
        CONVERTER.fromGravitinoForAddColumn(
            Literals.of("owner's\\value", Types.FixedCharType.of(32)), false));
    Assertions.assertEquals(
        "\"owner's\\\\value\"",
        CONVERTER.fromGravitinoForAddColumn(Literals.stringLiteral("owner's\\value"), false));
    Assertions.assertEquals(
        "\"owner's \\\"value\\\"\\\\path\"",
        CONVERTER.fromGravitinoForAddColumn(
            Literals.of("owner's \"value\"\\path", Types.VarCharType.of(255)), false));
    Assertions.assertEquals(
        "\"\"",
        CONVERTER.fromGravitinoForAddColumn(Literals.of("", Types.VarCharType.of(255)), false));
    Assertions.assertEquals(
        "\"   \"",
        CONVERTER.fromGravitinoForAddColumn(Literals.of("   ", Types.VarCharType.of(255)), false));
  }

  @Test
  public void testNumericDefaultUsesLegacyCompatibleQuotedSyntax() {
    Assertions.assertEquals(
        "\"7\"", CONVERTER.fromGravitinoForAddColumn(Literals.integerLiteral(7), false));
    Assertions.assertEquals(
        "\"42\"",
        CONVERTER.fromGravitinoForAddColumn(Literals.of(" 42 ", Types.IntegerType.get()), false));
    Assertions.assertEquals(
        "\"\"",
        CONVERTER.fromGravitinoForAddColumn(Literals.of("", Types.IntegerType.get()), false));
    for (String invalid : new String[] {"abc", "1); DROP TABLE t; --"}) {
      IllegalArgumentException exception =
          Assertions.assertThrows(
              IllegalArgumentException.class,
              () ->
                  CONVERTER.fromGravitinoForAddColumn(
                      Literals.of(invalid, Types.IntegerType.get()), false));
      Assertions.assertEquals(
          "Invalid numeric column default value: " + invalid, exception.getMessage());
    }
  }

  @Test
  public void testDelegateNullAndExpressionDefaultValues() {
    Assertions.assertEquals("NULL", CONVERTER.fromGravitinoForAddColumn(Literals.NULL, false));
    Assertions.assertEquals(
        "CURRENT_TIMESTAMP",
        CONVERTER.fromGravitinoForAddColumn(DEFAULT_VALUE_OF_CURRENT_TIMESTAMP, false));
  }

  @Test
  public void testDoubleEscapeSequencesForDoris3Alter() {
    Literal<?> defaultValue = Literals.of("owner's \"value\"\\path", Types.VarCharType.of(255));
    Assertions.assertEquals(
        "\"owner's \\\"value\\\"\\\\\\\\path\"",
        CONVERTER.fromGravitinoForAddColumn(defaultValue, true));
  }

  @Test
  public void testSingleQuotedLegacyLiteralPreservesAdjacentDoubleQuotes() {
    Literal<?> defaultValue =
        Literals.of("owner's a\"\"b \"value\"\\path", Types.VarCharType.of(255));

    Assertions.assertEquals(
        "'owner''s a\"\"b \"value\"\\\\path'",
        CONVERTER.fromGravitinoForAddColumn(defaultValue, false, true));
    Assertions.assertEquals(
        "'owner''s a\"\"b \"value\"\\\\\\\\path'",
        CONVERTER.fromGravitinoForAddColumn(defaultValue, true, true));
  }

  @Test
  public void testRepeatedApostrophesRemainLiteralDuringWriteAndRead() {
    Literal<?> defaultValue = Literals.of("owner''s", Types.VarCharType.of(255));
    JdbcTypeConverter.JdbcTypeBean varcharType =
        new JdbcTypeConverter.JdbcTypeBean(JdbcTypeConverter.VARCHAR);
    varcharType.setColumnSize(255);

    Assertions.assertEquals(
        "'owner''''s'", CONVERTER.fromGravitinoForAddColumn(defaultValue, false, true));
    Assertions.assertEquals(
        defaultValue, CONVERTER.toGravitino(varcharType, "owner''s", false, false));
  }

  @Test
  public void testUnescapeStringLikeDefaultValues() {
    JdbcTypeConverter.JdbcTypeBean varcharType =
        new JdbcTypeConverter.JdbcTypeBean(JdbcTypeConverter.VARCHAR);
    varcharType.setColumnSize(255);
    JdbcTypeConverter.JdbcTypeBean charType =
        new JdbcTypeConverter.JdbcTypeBean(DorisTypeConverter.CHAR);
    charType.setColumnSize(32);

    Assertions.assertEquals(
        Literals.of("owner's\\value", Types.VarCharType.of(255)),
        CONVERTER.toGravitino(varcharType, "owner's\\\\value", false, false));
    Assertions.assertEquals(
        Literals.of("owner's\\value", Types.FixedCharType.of(32)),
        CONVERTER.toGravitino(charType, "owner's\\\\value", false, false));
    Assertions.assertEquals(
        Literals.stringLiteral("owner's\\value"),
        CONVERTER.toGravitino(
            new JdbcTypeConverter.JdbcTypeBean(JdbcTypeConverter.TEXT),
            "owner's\\\\value",
            false,
            false));
    Assertions.assertEquals(
        Literals.stringLiteral("owner's \"value\"\\path"),
        CONVERTER.toGravitino(
            new JdbcTypeConverter.JdbcTypeBean(DorisTypeConverter.STRING),
            "owner's \\\"value\\\"\\\\path",
            false,
            false));
    Assertions.assertEquals(
        Literals.dateLiteral(LocalDate.of(2024, 1, 2)),
        CONVERTER.toGravitino(
            new JdbcTypeConverter.JdbcTypeBean(DorisTypeConverter.DATEV2),
            "2024-01-02",
            false,
            false));
    Assertions.assertEquals(
        Literals.of("owner's \"value\"\\path", Types.VarCharType.of(255)),
        CONVERTER.toGravitino(varcharType, "owner's \\\"value\\\"\\\\path", false, false));
    Assertions.assertEquals(
        Literals.of("owner's \"value\"\\path", Types.VarCharType.of(255)),
        CONVERTER.toGravitino(varcharType, "owner's \"value\"\\path", false, false));
    Assertions.assertEquals(
        Literals.of("owner's a\"\"b \"value\"\\path", Types.VarCharType.of(255)),
        CONVERTER.toGravitino(varcharType, "owner's a\"\"b \"value\"\\\\path", false, false));
  }

  /** Verifies loaded literal and native expression defaults use MODIFY COLUMN SQL forms. */
  @Test
  public void testModifyColumnSerializesLoadedDefaultValues() {
    Assertions.assertNull(
        CONVERTER.fromGravitinoForModifyColumn(DEFAULT_VALUE_NOT_SET, false, false));
    Assertions.assertEquals(
        "NULL", CONVERTER.fromGravitinoForModifyColumn(Literals.NULL, false, false));
    Assertions.assertEquals(
        "7", CONVERTER.fromGravitinoForModifyColumn(Literals.integerLiteral(7), false, false));
    Assertions.assertEquals(
        "CURRENT_TIMESTAMP",
        CONVERTER.fromGravitinoForModifyColumn(DEFAULT_VALUE_OF_CURRENT_TIMESTAMP, false, false));
    Assertions.assertEquals(
        "CURRENT_DATE",
        CONVERTER.fromGravitinoForModifyColumn(
            UnparsedExpression.of("CURRENT_DATE"), false, false));

    Assertions.assertEquals(
        "\"owner's \\\"value\\\"\\\\path\"",
        CONVERTER.fromGravitinoForModifyColumn(
            Literals.of("owner's \"value\"\\path", Types.VarCharType.of(255)), false, false));
  }

  /** Verifies adjacent backslash and quote escaping for Doris 3.x and 4.x. */
  @Test
  public void testModifyColumnEscapesAdjacentBackslashAndQuoteByDorisVersion() {
    String defaultValue = "prefix" + "\\" + "\"" + "suffix";

    Assertions.assertEquals(
        "\"" + "prefix" + "\\".repeat(3) + "\"suffix\"",
        CONVERTER.fromGravitinoForModifyColumn(
            Literals.of(defaultValue, Types.VarCharType.of(255)), false, false));
    Assertions.assertEquals(
        "\"" + "prefix" + "\\".repeat(7) + "\"suffix\"",
        CONVERTER.fromGravitinoForModifyColumn(
            Literals.of(defaultValue, Types.VarCharType.of(255)), true, true));
  }

  @Test
  public void testCreateTableStringDefaultLiteralForms() {
    DorisColumnDefaultValueConverter converter = new DorisColumnDefaultValueConverter();
    Literal<?> value = Literals.varcharLiteral(64, "O'Brien C:\\tmp \"x\"");
    Assertions.assertEquals(
        "\"O'Brien C:\\\\tmp \\\"x\\\"\"", converter.fromGravitinoForCreateTable(value, true));
    Assertions.assertEquals(
        "'O''Brien C:\\\\tmp \"x\"'", converter.fromGravitinoForCreateTable(value, false));
    Assertions.assertEquals(
        "12", converter.fromGravitinoForCreateTable(Literals.integerLiteral(12), true));
  }
}
