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
package org.apache.gravitino.catalog.clickhouse;

import java.util.ArrayList;
import java.util.List;
import javax.annotation.Nullable;

/**
 * Helpers for expressions that ClickHouse returns from its system tables.
 *
 * <p>Since 26.5, ClickHouse keeps the parentheses a user wrote around an expression when it stores
 * table metadata. For example, {@code PRIMARY KEY (`id`)} is reported as {@code (id)} in {@code
 * system.tables.primary_key}, and {@code DEFAULT (rand())} as {@code (rand())} in {@code
 * system.columns.default_expression}. Earlier versions reported {@code id} and {@code rand()}.
 * These helpers remove such redundant parentheses so metadata reads the same on every version.
 */
public final class ClickHouseExpressionUtils {

  private ClickHouseExpressionUtils() {}

  /**
   * Removes parentheses that enclose the whole expression, repeatedly. A parenthesised list is
   * unwrapped too, so {@code (a, b)} becomes {@code a, b}; use this for key and index lists.
   *
   * <p>{@code ((a))} becomes {@code a}; {@code (a) + (b)} is unchanged, because its first
   * parenthesis does not enclose the whole expression. Quoted text is skipped.
   *
   * @param expression the expression, possibly null
   * @return the trimmed expression without enclosing parentheses, or null if the input was null
   */
  @Nullable
  public static String stripEnclosingParentheses(@Nullable String expression) {
    return strip(expression, false);
  }

  /**
   * Like {@link #stripEnclosingParentheses(String)}, but keeps parentheses that make a tuple, such
   * as {@code (1, 2)} or {@code ()}. Use this for single values such as column defaults.
   *
   * @param expression the expression, possibly null
   * @return the trimmed expression without redundant enclosing parentheses, or null if the input
   *     was null
   */
  @Nullable
  public static String stripRedundantParentheses(@Nullable String expression) {
    return strip(expression, true);
  }

  /**
   * Splits an expression list on commas that are outside parentheses, brackets, braces and quotes.
   * Each part is trimmed. An empty or blank input gives an empty list.
   *
   * @param expressionList the comma-separated expressions
   * @return the expressions in order
   */
  public static List<String> splitTopLevel(@Nullable String expressionList) {
    List<String> parts = new ArrayList<>();
    if (expressionList == null || expressionList.trim().isEmpty()) {
      return parts;
    }
    int depth = 0;
    int start = 0;
    for (int i = 0; i < expressionList.length(); i++) {
      char current = expressionList.charAt(i);
      if (isQuote(current)) {
        int end = closingQuote(expressionList, i);
        if (end < 0) {
          break;
        }
        i = end;
      } else if (current == '(' || current == '[' || current == '{') {
        depth++;
      } else if (current == ')' || current == ']' || current == '}') {
        depth--;
      } else if (current == ',' && depth == 0) {
        parts.add(expressionList.substring(start, i).trim());
        start = i + 1;
      }
    }
    parts.add(expressionList.substring(start).trim());
    return parts;
  }

  /**
   * Returns the name inside a backtick-quoted identifier, or null if the value is not exactly one
   * quoted identifier. {@code `a-b`} gives {@code a-b}; {@code `a-b` + `x-y`} gives null, because
   * its first backtick is closed before the end. Escapes are decoded the way ClickHouse writes
   * them, so the reported {@code `a\`b`} gives the column name {@code a`b}.
   *
   * @param value the value, possibly null
   * @return the decoded name between the backticks, or null
   */
  @Nullable
  public static String unquoteIdentifier(@Nullable String value) {
    if (value == null) {
      return null;
    }
    String trimmed = value.trim();
    if (trimmed.length() >= 2
        && trimmed.charAt(0) == '`'
        && closingQuote(trimmed, 0) == trimmed.length() - 1) {
      return unescape(trimmed.substring(1, trimmed.length() - 1));
    }
    return null;
  }

  // Decodes the escapes ClickHouse writes in quoted names: \b, \f, \n, \r, \t and \0 stand for
  // control characters, a backslash before any other character stands for that character, and a
  // doubled backtick stands for one backtick.
  private static String unescape(String quoted) {
    StringBuilder result = new StringBuilder(quoted.length());
    for (int i = 0; i < quoted.length(); i++) {
      char current = quoted.charAt(i);
      if (current == '\\' && i + 1 < quoted.length()) {
        i++;
        char escaped = quoted.charAt(i);
        switch (escaped) {
          case 'b' -> result.append('\b');
          case 'f' -> result.append('\f');
          case 'n' -> result.append('\n');
          case 'r' -> result.append('\r');
          case 't' -> result.append('\t');
          case '0' -> result.append('\0');
          default -> result.append(escaped);
        }
      } else if (current == '`' && i + 1 < quoted.length() && quoted.charAt(i + 1) == '`') {
        result.append('`');
        i++;
      } else {
        result.append(current);
      }
    }
    return result.toString();
  }

  private static String strip(@Nullable String expression, boolean keepTuples) {
    if (expression == null) {
      return null;
    }
    String current = expression.trim();
    while (current.length() >= 2
        && current.charAt(0) == '('
        && matchingParenthesis(current, 0) == current.length() - 1) {
      String inner = current.substring(1, current.length() - 1).trim();
      if (keepTuples && (inner.isEmpty() || splitTopLevel(inner).size() > 1)) {
        break;
      }
      current = inner;
    }
    return current;
  }

  private static int matchingParenthesis(String value, int open) {
    int depth = 0;
    for (int i = open; i < value.length(); i++) {
      char current = value.charAt(i);
      if (isQuote(current)) {
        int end = closingQuote(value, i);
        if (end < 0) {
          return -1;
        }
        i = end;
      } else if (current == '(') {
        depth++;
      } else if (current == ')') {
        depth--;
        if (depth == 0) {
          return i;
        }
      }
    }
    return -1;
  }

  private static int closingQuote(String value, int open) {
    char quote = value.charAt(open);
    for (int i = open + 1; i < value.length(); i++) {
      char current = value.charAt(i);
      if (current == '\\' && i + 1 < value.length()) {
        i++;
      } else if (current == quote) {
        if (i + 1 < value.length() && value.charAt(i + 1) == quote) {
          i++;
        } else {
          return i;
        }
      }
    }
    return -1;
  }

  private static boolean isQuote(char value) {
    return value == '\'' || value == '"' || value == '`';
  }
}
