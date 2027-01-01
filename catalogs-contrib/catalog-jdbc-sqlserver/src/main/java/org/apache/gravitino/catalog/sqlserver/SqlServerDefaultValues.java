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

import java.util.HexFormat;
import java.util.regex.Pattern;
import javax.annotation.Nullable;
import org.apache.gravitino.catalog.jdbc.converter.JdbcColumnDefaultValueConverter;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.expressions.Expression;
import org.apache.gravitino.rel.expressions.FunctionExpression;
import org.apache.gravitino.rel.expressions.UnparsedExpression;
import org.apache.gravitino.rel.expressions.literals.Literal;
import org.apache.gravitino.rel.expressions.literals.Literals;
import org.apache.gravitino.rel.types.Decimal;
import org.apache.gravitino.rel.types.Type;
import org.apache.gravitino.rel.types.Types;

final class SqlServerDefaultValues extends JdbcColumnDefaultValueConverter {
  private static final Pattern STRING = Pattern.compile("[Nn]?'((?:[^']|'')*+)'");
  private static final Pattern NUMBER =
      Pattern.compile("[+-]?(?:[0-9]+(?:\\.[0-9]*)?|\\.[0-9]+)(?:[eE][+-]?[0-9]+)?");

  @Override
  protected String quoteStringLiteral(String value) {
    return SqlServerSql.unicodeLiteral(value);
  }

  @Override
  protected String binaryLiteral(byte[] value) {
    return "0x" + HexFormat.of().formatHex(value);
  }

  @Override
  public String fromGravitino(Expression value) {
    if (value instanceof Literal<?> literal && literal.value() instanceof Boolean bool) {
      return bool ? "1" : "0";
    }
    if (value instanceof FunctionExpression function
        && (!CURRENT_TIMESTAMP.equalsIgnoreCase(function.functionName())
            || function.arguments().length != 0)) {
      throw new IllegalArgumentException(
          "Unsupported SQL Server default function: " + function.functionName());
    }
    return super.fromGravitino(value);
  }

  static Expression read(@Nullable String definition, Type type) {
    if (definition == null) {
      return Column.DEFAULT_VALUE_NOT_SET;
    }
    String text = definition.strip();
    while (text.startsWith("(") && text.endsWith(")")) {
      text = text.substring(1, text.length() - 1).strip();
    }
    if ("NULL".equalsIgnoreCase(text)) {
      return Literals.NULL;
    }
    if ("getdate()".equalsIgnoreCase(text) || CURRENT_TIMESTAMP.equalsIgnoreCase(text)) {
      return Column.DEFAULT_VALUE_OF_CURRENT_TIMESTAMP;
    }
    var string = STRING.matcher(text);
    if (type instanceof Type.CharacterType && string.matches()) {
      return Literals.of(string.group(1).replace("''", "'"), type);
    }
    if (NUMBER.matcher(text).matches()) {
      try {
        return switch (type.name()) {
          case BOOLEAN ->
              "0".equals(text) || "1".equals(text)
                  ? Literals.booleanLiteral("1".equals(text))
                  : UnparsedExpression.of(definition);
          case BYTE -> Literals.of(Short.parseShort(text), type);
          case SHORT -> Literals.of(Short.parseShort(text), type);
          case INTEGER -> Literals.integerLiteral(Integer.parseInt(text));
          case LONG -> Literals.longLiteral(Long.parseLong(text));
          case FLOAT -> Literals.floatLiteral(Float.parseFloat(text));
          case DOUBLE -> Literals.doubleLiteral(Double.parseDouble(text));
          case DECIMAL -> {
            Types.DecimalType decimal = (Types.DecimalType) type;
            yield Literals.decimalLiteral(Decimal.of(text, decimal.precision(), decimal.scale()));
          }
          default -> UnparsedExpression.of(definition);
        };
      } catch (IllegalArgumentException e) {
        return UnparsedExpression.of(definition);
      }
    }
    return UnparsedExpression.of(definition);
  }
}
