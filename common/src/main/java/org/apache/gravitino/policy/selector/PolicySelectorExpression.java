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
package org.apache.gravitino.policy.selector;

import com.google.common.base.Preconditions;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.policy.ExpressionSelector;

/**
 * Parsed boolean expression for an {@link ExpressionSelector}.
 *
 * <p>Supported v1 grammar:
 *
 * <pre>{@code
 * expression  ::= conjunction ("OR" conjunction)*
 * conjunction ::= primary ("AND" primary)*
 * primary     ::= "(" expression ")" | predicate
 * predicate   ::= "has_tag" "(" string ")"
 *               | "has_tag_value" "(" string "," string ")"
 * string      ::= "'" ([^'] | "''")+ "'"
 * }</pre>
 *
 * <p>Function names and logical operators are case-insensitive. Tag names and values are exact and
 * case-sensitive. {@code NOT} is intentionally excluded in v1.
 */
public final class PolicySelectorExpression {

  /** Maximum allowed expression length in UTF-16 code units. */
  public static final int MAX_EXPRESSION_LENGTH = 4096;

  /** Maximum allowed parenthesis nesting depth. */
  public static final int MAX_DEPTH = 64;

  /** Maximum allowed number of predicates in a single expression. */
  public static final int MAX_PREDICATES = 64;

  private final String source;
  private final Node root;
  private final Set<String> referencedTags;
  private final Map<String, Set<String>> referencedTagValues;

  private PolicySelectorExpression(
      String source,
      Node root,
      Set<String> referencedTags,
      Map<String, Set<String>> referencedTagValues) {
    this.source = source;
    this.root = root;
    this.referencedTags = Collections.unmodifiableSet(referencedTags);
    Map<String, Set<String>> unmodifiableValues = new LinkedHashMap<>();
    referencedTagValues.forEach(
        (tag, values) -> unmodifiableValues.put(tag, Collections.unmodifiableSet(values)));
    this.referencedTagValues = Collections.unmodifiableMap(unmodifiableValues);
  }

  /**
   * Parses and validates a selector expression.
   *
   * @param expression The selector expression string.
   * @return The parsed immutable expression.
   * @throws IllegalArgumentException If the expression is blank, malformed, exceeds resource
   *     limits, or uses unsupported operators such as {@code NOT}.
   */
  public static PolicySelectorExpression parse(String expression) {
    Preconditions.checkArgument(
        StringUtils.isNotBlank(expression), "Selector expression cannot be blank");
    Preconditions.checkArgument(
        expression.length() <= MAX_EXPRESSION_LENGTH,
        "Selector expression length %s exceeds maximum allowed length %s",
        expression.length(),
        MAX_EXPRESSION_LENGTH);

    List<Token> tokens = tokenize(expression);
    Parser parser = new Parser(tokens);
    Node root = parser.parseExpression(0);
    if (!parser.isAtEnd()) {
      Token unexpected = parser.peek();
      throw new IllegalArgumentException(
          String.format(
              "Unexpected token '%s' at position %d in selector expression",
              unexpected.text, unexpected.position));
    }
    return new PolicySelectorExpression(
        expression, root, parser.referencedTags, parser.referencedTagValues);
  }

  /**
   * Returns the original expression string.
   *
   * @return The expression string as submitted.
   */
  public String source() {
    return source;
  }

  /**
   * Returns all distinct tag names referenced anywhere in this expression, in appearance order.
   *
   * @return Unmodifiable set of referenced tag names.
   */
  public Set<String> referencedTags() {
    return referencedTags;
  }

  /**
   * Returns all exact values referenced by {@code has_tag_value} predicates, grouped by tag name.
   *
   * @return Unmodifiable map from tag name to unmodifiable set of referenced values.
   */
  public Map<String, Set<String>> referencedTagValues() {
    return referencedTagValues;
  }

  /**
   * Evaluates this expression in memory against an object's effective tags using short-circuit
   * boolean evaluation.
   *
   * <p>In {@code effectiveTagValues}, key presence means the tag is effectively assigned to the
   * object (even when its value set is empty), and set membership represents exact case-sensitive
   * assignment values.
   *
   * @param effectiveTagValues Map from effective tag name to its effective assignment values.
   * @return Whether the expression matches.
   */
  public boolean evaluate(Map<String, Set<String>> effectiveTagValues) {
    Objects.requireNonNull(effectiveTagValues, "effectiveTagValues must not be null");
    return root.evaluate(effectiveTagValues);
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof PolicySelectorExpression)) {
      return false;
    }
    PolicySelectorExpression that = (PolicySelectorExpression) o;
    return Objects.equals(source, that.source) && Objects.equals(root, that.root);
  }

  @Override
  public int hashCode() {
    return Objects.hash(source, root);
  }

  @Override
  public String toString() {
    return "PolicySelectorExpression{source='" + source + "'}";
  }

  private enum TokenType {
    WORD,
    STRING,
    LPAREN,
    RPAREN,
    COMMA,
    EOF
  }

  private static final class Token {
    private final TokenType type;
    private final String text;
    private final int position;

    private Token(TokenType type, String text, int position) {
      this.type = type;
      this.text = text;
      this.position = position;
    }
  }

  private static List<Token> tokenize(String input) {
    List<Token> tokens = new ArrayList<>();
    int length = input.length();
    int i = 0;
    while (i < length) {
      char c = input.charAt(i);
      if (Character.isWhitespace(c)) {
        i++;
        continue;
      }
      if (c == '(') {
        tokens.add(new Token(TokenType.LPAREN, "(", i));
        i++;
      } else if (c == ')') {
        tokens.add(new Token(TokenType.RPAREN, ")", i));
        i++;
      } else if (c == ',') {
        tokens.add(new Token(TokenType.COMMA, ",", i));
        i++;
      } else if (c == '\'') {
        int start = i;
        i++;
        StringBuilder sb = new StringBuilder();
        boolean closed = false;
        while (i < length) {
          char ch = input.charAt(i);
          if (ch == '\'') {
            if (i + 1 < length && input.charAt(i + 1) == '\'') {
              sb.append('\'');
              i += 2;
            } else {
              closed = true;
              i++;
              break;
            }
          } else {
            sb.append(ch);
            i++;
          }
        }
        if (!closed) {
          throw new IllegalArgumentException(
              String.format(
                  "Unterminated string literal starting at position %d in selector expression",
                  start));
        }
        if (sb.length() == 0) {
          throw new IllegalArgumentException(
              String.format(
                  "String literal at position %d cannot be empty in selector expression", start));
        }
        tokens.add(new Token(TokenType.STRING, sb.toString(), start));
      } else if (isWordStart(c)) {
        int start = i;
        i++;
        while (i < length && isWordPart(input.charAt(i))) {
          i++;
        }
        tokens.add(new Token(TokenType.WORD, input.substring(start, i), start));
      } else {
        throw new IllegalArgumentException(
            String.format("Unexpected character '%s' at position %d in selector expression", c, i));
      }
    }
    tokens.add(new Token(TokenType.EOF, "", length));
    return tokens;
  }

  private static boolean isWordStart(char c) {
    return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_';
  }

  private static boolean isWordPart(char c) {
    return isWordStart(c) || (c >= '0' && c <= '9');
  }

  private static final class Parser {
    private final List<Token> tokens;
    private final Set<String> referencedTags = new LinkedHashSet<>();
    private final Map<String, Set<String>> referencedTagValues = new LinkedHashMap<>();
    private int index = 0;
    private int predicateCount = 0;

    private Parser(List<Token> tokens) {
      this.tokens = tokens;
    }

    private Node parseExpression(int depth) {
      Node left = parseConjunction(depth);
      while (matchKeyword("OR")) {
        Node right = parseConjunction(depth);
        left = new OrNode(left, right);
      }
      return left;
    }

    private Node parseConjunction(int depth) {
      Node left = parsePrimary(depth);
      while (matchKeyword("AND")) {
        Node right = parsePrimary(depth);
        left = new AndNode(left, right);
      }
      return left;
    }

    private Node parsePrimary(int depth) {
      Token token = peek();
      if (token.type == TokenType.LPAREN) {
        if (depth + 1 > MAX_DEPTH) {
          throw new IllegalArgumentException(
              String.format(
                  "Selector expression nesting depth exceeds maximum allowed depth %d", MAX_DEPTH));
        }
        advance();
        Node inner = parseExpression(depth + 1);
        expect(TokenType.RPAREN, "')'");
        return inner;
      }
      if (token.type == TokenType.WORD) {
        String lower = token.text.toLowerCase(Locale.ROOT);
        if ("not".equals(lower)) {
          throw new IllegalArgumentException(
              String.format(
                  "NOT operator at position %d is not supported in policy selector expressions",
                  token.position));
        }
        if ("has_tag".equals(lower)) {
          return parseHasTag();
        }
        if ("has_tag_value".equals(lower)) {
          return parseHasTagValue();
        }
        throw new IllegalArgumentException(
            String.format(
                "Unknown function or unexpected keyword '%s' at position %d in selector expression",
                token.text, token.position));
      }
      throw new IllegalArgumentException(
          String.format(
              "Expected '(' or predicate at position %d in selector expression, found '%s'",
              token.position, token.type == TokenType.EOF ? "<end of input>" : token.text));
    }

    private Node parseHasTag() {
      incrementPredicateCount();
      advance(); // consume has_tag
      expect(TokenType.LPAREN, "'('");
      String tagName = expectNonBlankString("tag name");
      expect(TokenType.RPAREN, "')'");
      referencedTags.add(tagName);
      return new HasTagNode(tagName);
    }

    private Node parseHasTagValue() {
      incrementPredicateCount();
      advance(); // consume has_tag_value
      expect(TokenType.LPAREN, "'('");
      String tagName = expectNonBlankString("tag name");
      expect(TokenType.COMMA, "','");
      String value = expectNonBlankString("tag value");
      expect(TokenType.RPAREN, "')'");
      referencedTags.add(tagName);
      referencedTagValues.computeIfAbsent(tagName, ignored -> new LinkedHashSet<>()).add(value);
      return new HasTagValueNode(tagName, value);
    }

    private void incrementPredicateCount() {
      predicateCount++;
      if (predicateCount > MAX_PREDICATES) {
        throw new IllegalArgumentException(
            String.format(
                "Selector expression exceeds maximum allowed predicate count %d", MAX_PREDICATES));
      }
    }

    private String expectNonBlankString(String label) {
      Token token = peek();
      if (token.type != TokenType.STRING) {
        throw new IllegalArgumentException(
            String.format(
                "Expected single-quoted %s at position %d in selector expression",
                label, token.position));
      }
      advance();
      if (StringUtils.isBlank(token.text)) {
        throw new IllegalArgumentException(
            String.format(
                "Selector expression %s at position %d cannot be blank", label, token.position));
      }
      return token.text;
    }

    private void expect(TokenType expected, String description) {
      Token token = peek();
      if (token.type != expected) {
        throw new IllegalArgumentException(
            String.format(
                "Expected %s at position %d in selector expression, found '%s'",
                description,
                token.position,
                token.type == TokenType.EOF ? "<end of input>" : token.text));
      }
      advance();
    }

    private boolean matchKeyword(String keyword) {
      Token token = peek();
      if (token.type == TokenType.WORD && keyword.equalsIgnoreCase(token.text)) {
        advance();
        return true;
      }
      return false;
    }

    private Token peek() {
      return tokens.get(index);
    }

    private void advance() {
      if (index < tokens.size() - 1) {
        index++;
      }
    }

    private boolean isAtEnd() {
      return peek().type == TokenType.EOF;
    }
  }

  private interface Node {
    boolean evaluate(Map<String, Set<String>> effectiveTagValues);
  }

  private static final class HasTagNode implements Node {
    private final String tagName;

    private HasTagNode(String tagName) {
      this.tagName = tagName;
    }

    @Override
    public boolean evaluate(Map<String, Set<String>> effectiveTagValues) {
      return effectiveTagValues.containsKey(tagName);
    }

    @Override
    public boolean equals(Object o) {
      return o instanceof HasTagNode && Objects.equals(tagName, ((HasTagNode) o).tagName);
    }

    @Override
    public int hashCode() {
      return Objects.hash(tagName);
    }
  }

  private static final class HasTagValueNode implements Node {
    private final String tagName;
    private final String value;

    private HasTagValueNode(String tagName, String value) {
      this.tagName = tagName;
      this.value = value;
    }

    @Override
    public boolean evaluate(Map<String, Set<String>> effectiveTagValues) {
      Set<String> values = effectiveTagValues.get(tagName);
      return values != null && values.contains(value);
    }

    @Override
    public boolean equals(Object o) {
      if (!(o instanceof HasTagValueNode)) {
        return false;
      }
      HasTagValueNode that = (HasTagValueNode) o;
      return Objects.equals(tagName, that.tagName) && Objects.equals(value, that.value);
    }

    @Override
    public int hashCode() {
      return Objects.hash(tagName, value);
    }
  }

  private static final class AndNode implements Node {
    private final Node left;
    private final Node right;

    private AndNode(Node left, Node right) {
      this.left = left;
      this.right = right;
    }

    @Override
    public boolean evaluate(Map<String, Set<String>> effectiveTagValues) {
      return left.evaluate(effectiveTagValues) && right.evaluate(effectiveTagValues);
    }

    @Override
    public boolean equals(Object o) {
      if (!(o instanceof AndNode)) {
        return false;
      }
      AndNode that = (AndNode) o;
      return Objects.equals(left, that.left) && Objects.equals(right, that.right);
    }

    @Override
    public int hashCode() {
      return Objects.hash(left, right);
    }
  }

  private static final class OrNode implements Node {
    private final Node left;
    private final Node right;

    private OrNode(Node left, Node right) {
      this.left = left;
      this.right = right;
    }

    @Override
    public boolean evaluate(Map<String, Set<String>> effectiveTagValues) {
      return left.evaluate(effectiveTagValues) || right.evaluate(effectiveTagValues);
    }

    @Override
    public boolean equals(Object o) {
      if (!(o instanceof OrNode)) {
        return false;
      }
      OrNode that = (OrNode) o;
      return Objects.equals(left, that.left) && Objects.equals(right, that.right);
    }

    @Override
    public int hashCode() {
      return Objects.hash(left, right);
    }
  }
}
