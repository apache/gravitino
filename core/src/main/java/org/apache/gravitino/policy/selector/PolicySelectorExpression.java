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
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.antlr.v4.runtime.BaseErrorListener;
import org.antlr.v4.runtime.CharStreams;
import org.antlr.v4.runtime.CommonTokenStream;
import org.antlr.v4.runtime.RecognitionException;
import org.antlr.v4.runtime.Recognizer;
import org.antlr.v4.runtime.Token;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.policy.ExpressionSelector;
import org.apache.gravitino.policy.selector.antlr.PolicySelectorBaseVisitor;
import org.apache.gravitino.policy.selector.antlr.PolicySelectorLexer;
import org.apache.gravitino.policy.selector.antlr.PolicySelectorParser;
import org.apache.gravitino.tag.TagValue;

/**
 * Parsed boolean expression for an {@link ExpressionSelector}, backed by the {@code PolicySelector}
 * ANTLR grammar.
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
  public static final int MAX_EXPRESSION_LENGTH = ExpressionSelector.MAX_EXPRESSION_LENGTH;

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

    PolicySelectorLexer lexer = new PolicySelectorLexer(CharStreams.fromString(expression));
    lexer.removeErrorListeners();
    lexer.addErrorListener(SyntaxErrorListener.INSTANCE);
    CommonTokenStream tokens = new CommonTokenStream(lexer);
    tokens.fill();
    validateTokens(tokens.getTokens());

    PolicySelectorParser parser = new PolicySelectorParser(tokens);
    parser.removeErrorListeners();
    parser.addErrorListener(SyntaxErrorListener.INSTANCE);
    PolicySelectorParser.SelectorExpressionContext tree = parser.selectorExpression();

    AstBuilder builder = new AstBuilder();
    Node root = builder.visit(tree);
    return new PolicySelectorExpression(
        expression, root, builder.referencedTags, builder.referencedTagValues);
  }

  /**
   * Parses an expression and validates every {@code has_tag_value} literal against {@link
   * TagValue#validateValue(String)}.
   *
   * @param expression The selector expression string.
   * @return The parsed immutable expression.
   * @throws IllegalArgumentException If syntax, limits, or tag values are invalid.
   */
  public static PolicySelectorExpression validateForWrite(String expression) {
    PolicySelectorExpression parsed = parse(expression);
    parsed
        .referencedTagValues()
        .values()
        .forEach(values -> values.forEach(TagValue::validateValue));
    return parsed;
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

  private static void validateTokens(List<Token> tokens) {
    int depth = 0;
    int predicateCount = 0;
    for (Token token : tokens) {
      int type = token.getType();
      if (type == PolicySelectorLexer.NOT) {
        throw syntaxError(token, "NOT operator is not supported in policy selector expressions");
      }
      if (type == PolicySelectorLexer.LPAREN) {
        if (++depth > MAX_DEPTH) {
          throw syntaxError(token, "nesting depth exceeds maximum allowed depth " + MAX_DEPTH);
        }
      } else if (type == PolicySelectorLexer.RPAREN) {
        depth = Math.max(0, depth - 1);
      } else if (type == PolicySelectorLexer.HAS_TAG || type == PolicySelectorLexer.HAS_TAG_VALUE) {
        if (++predicateCount > MAX_PREDICATES) {
          throw syntaxError(
              token, "predicate count exceeds maximum allowed count " + MAX_PREDICATES);
        }
      }
    }
  }

  private static String decodeNonBlankString(Token token, String label) {
    String raw = token.getText();
    String decoded = raw.substring(1, raw.length() - 1).replace("''", "'");
    if (StringUtils.isBlank(decoded)) {
      throw syntaxError(token, label + " cannot be blank");
    }
    return decoded;
  }

  private static IllegalArgumentException syntaxError(Token token, String message) {
    return new IllegalArgumentException(
        String.format(
            "Invalid selector expression at line %d, column %d: %s",
            token.getLine(), token.getCharPositionInLine() + 1, message));
  }

  private static final class SyntaxErrorListener extends BaseErrorListener {
    private static final SyntaxErrorListener INSTANCE = new SyntaxErrorListener();

    @Override
    public void syntaxError(
        Recognizer<?, ?> recognizer,
        Object offendingSymbol,
        int line,
        int charPositionInLine,
        String msg,
        RecognitionException e) {
      throw new IllegalArgumentException(
          String.format(
              "Invalid selector expression at line %d, column %d: %s",
              line, charPositionInLine + 1, msg));
    }
  }

  private static final class AstBuilder extends PolicySelectorBaseVisitor<Node> {
    private final Set<String> referencedTags = new LinkedHashSet<>();
    private final Map<String, Set<String>> referencedTagValues = new LinkedHashMap<>();

    @Override
    public Node visitSelectorExpression(PolicySelectorParser.SelectorExpressionContext ctx) {
      return visit(ctx.expression());
    }

    @Override
    public Node visitExpression(PolicySelectorParser.ExpressionContext ctx) {
      List<PolicySelectorParser.ConjunctionContext> terms = ctx.conjunction();
      Node node = visit(terms.get(0));
      for (int i = 1; i < terms.size(); i++) {
        node = new OrNode(node, visit(terms.get(i)));
      }
      return node;
    }

    @Override
    public Node visitConjunction(PolicySelectorParser.ConjunctionContext ctx) {
      List<PolicySelectorParser.PrimaryContext> factors = ctx.primary();
      Node node = visit(factors.get(0));
      for (int i = 1; i < factors.size(); i++) {
        node = new AndNode(node, visit(factors.get(i)));
      }
      return node;
    }

    @Override
    public Node visitGroupedExpression(PolicySelectorParser.GroupedExpressionContext ctx) {
      return visit(ctx.expression());
    }

    @Override
    public Node visitPredicateExpression(PolicySelectorParser.PredicateExpressionContext ctx) {
      return visit(ctx.predicate());
    }

    @Override
    public Node visitUnsupportedNotExpression(
        PolicySelectorParser.UnsupportedNotExpressionContext ctx) {
      throw syntaxError(
          ctx.NOT().getSymbol(), "NOT operator is not supported in policy selector expressions");
    }

    @Override
    public Node visitHasTagPredicate(PolicySelectorParser.HasTagPredicateContext ctx) {
      String tagName = decodeNonBlankString(ctx.STRING().getSymbol(), "tag name");
      referencedTags.add(tagName);
      return new HasTagNode(tagName);
    }

    @Override
    public Node visitHasTagValuePredicate(PolicySelectorParser.HasTagValuePredicateContext ctx) {
      String tagName = decodeNonBlankString(ctx.STRING(0).getSymbol(), "tag name");
      String value = decodeNonBlankString(ctx.STRING(1).getSymbol(), "tag value");
      referencedTags.add(tagName);
      referencedTagValues.computeIfAbsent(tagName, ignored -> new LinkedHashSet<>()).add(value);
      return new HasTagValueNode(tagName, value);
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
