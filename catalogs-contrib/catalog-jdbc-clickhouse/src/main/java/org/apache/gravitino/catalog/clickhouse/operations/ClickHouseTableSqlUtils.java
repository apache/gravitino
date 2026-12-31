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
package org.apache.gravitino.catalog.clickhouse.operations;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.catalog.clickhouse.ClickHouseExpressionUtils;
import org.apache.gravitino.rel.expressions.Expression;
import org.apache.gravitino.rel.expressions.NamedReference;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.expressions.transforms.Transforms;

final class ClickHouseTableSqlUtils {

  private static final Pattern TO_DATE_PATTERN =
      Pattern.compile("toDate\\((.+)\\)", Pattern.CASE_INSENSITIVE);
  private static final Pattern TO_YEAR_PATTERN =
      Pattern.compile("toYear\\((.+)\\)", Pattern.CASE_INSENSITIVE);
  private static final Pattern TO_MONTH_PATTERN =
      Pattern.compile("toYYYYMM\\((.+)\\)", Pattern.CASE_INSENSITIVE);
  private static final Pattern TO_DAY_PATTERN =
      Pattern.compile("toYYYYMMDD\\((.+)\\)", Pattern.CASE_INSENSITIVE);
  private static final Pattern TO_DATETIME_PATTERN =
      Pattern.compile("toDateTime\\((.+)\\)", Pattern.CASE_INSENSITIVE);
  private static final Pattern TO_START_OF_WEEK_PATTERN =
      Pattern.compile("toStartOfWeek[(](.+)[)]", Pattern.CASE_INSENSITIVE);
  private static final Pattern TO_START_OF_MONTH_PATTERN =
      Pattern.compile("toStartOfMonth[(](.+)[)]", Pattern.CASE_INSENSITIVE);
  private static final Pattern TO_START_OF_QUARTER_PATTERN =
      Pattern.compile("toStartOfQuarter[(](.+)[)]", Pattern.CASE_INSENSITIVE);
  private static final Pattern TO_START_OF_YEAR_PATTERN =
      Pattern.compile("toStartOfYear[(](.+)[)]", Pattern.CASE_INSENSITIVE);
  private static final Pattern FUNCTION_WRAPPER_PATTERN =
      Pattern.compile("^\\s*([A-Za-z0-9_]+)\\((.*)\\)\\s*$");
  private static final Pattern PROJECTION_SETTING_NAME_PATTERN =
      Pattern.compile("^[A-Za-z_][A-Za-z0-9_]*$");
  private static final Pattern NUMERIC_SETTING_LITERAL_PATTERN =
      Pattern.compile("^[+-]?(?:\\d+(?:\\.\\d*)?|\\.\\d+)(?:[eE][+-]?\\d+)?$");
  private static final Pattern IDENTIFIER_SETTING_LITERAL_PATTERN =
      Pattern.compile("^[A-Za-z_][A-Za-z0-9_]*$");
  private static final Set<String> PROJECTION_PROPERTY_FIELDS =
      Set.of("name", "type", "query", "settings");
  private static final ObjectMapper PROJECTION_JSON_MAPPER =
      new ObjectMapper()
          .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
          .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

  private ClickHouseTableSqlUtils() {}

  record ProjectionDefinition(
      String name, String type, String query, Map<String, String> settings) {}

  static String serializeProjectionDefinitions(List<ProjectionDefinition> definitions) {
    ArrayNode root = PROJECTION_JSON_MAPPER.createArrayNode();
    Set<String> projectionNames = new HashSet<>();
    definitions.stream()
        .sorted(Comparator.comparing(ProjectionDefinition::name))
        .forEach(
            definition -> {
              validateProjectionDefinition(definition);
              Preconditions.checkArgument(
                  projectionNames.add(definition.name()), "Duplicate ClickHouse projection name");
              ObjectNode projection = root.addObject();
              projection.put("name", definition.name());
              projection.put("type", definition.type());
              projection.put("query", definition.query().trim());
              ObjectNode settings = projection.putObject("settings");
              new TreeMap<>(definition.settings()).forEach(settings::put);
            });
    try {
      return PROJECTION_JSON_MAPPER.writeValueAsString(root);
    } catch (JsonProcessingException e) {
      throw new IllegalStateException("Unable to serialize ClickHouse projection metadata", e);
    }
  }

  static List<ProjectionDefinition> parseProjectionDefinitions(@Nullable String json) {
    if (StringUtils.isBlank(json)) {
      return Collections.emptyList();
    }

    JsonNode root;
    try {
      root = PROJECTION_JSON_MAPPER.readTree(json);
    } catch (JsonProcessingException e) {
      throw new IllegalArgumentException("Invalid ClickHouse projection property JSON", e);
    }
    Preconditions.checkArgument(
        root != null && root.isArray(), "Projection property must be a JSON array");

    List<ProjectionDefinition> definitions = new ArrayList<>();
    Set<String> projectionNames = new HashSet<>();
    for (JsonNode projection : root) {
      Preconditions.checkArgument(
          projection.isObject(), "Each projection definition must be a JSON object");
      Iterator<String> fields = projection.fieldNames();
      while (fields.hasNext()) {
        String field = fields.next();
        Preconditions.checkArgument(
            PROJECTION_PROPERTY_FIELDS.contains(field),
            "Unsupported ClickHouse projection property field: %s",
            field);
      }

      String name = requiredText(projection, "name");
      String type = requiredText(projection, "type");
      String query = requiredText(projection, "query");
      Map<String, String> settings = parseProjectionSettings(projection.get("settings"));
      ProjectionDefinition definition = new ProjectionDefinition(name, type, query, settings);
      validateProjectionDefinition(definition);
      Preconditions.checkArgument(
          projectionNames.add(name), "Duplicate ClickHouse projection name");
      definitions.add(definition);
    }
    definitions.sort(Comparator.comparing(ProjectionDefinition::name));
    return Collections.unmodifiableList(definitions);
  }

  static String formatProjectionClauses(List<ProjectionDefinition> definitions) {
    StringBuilder sqlBuilder = new StringBuilder();
    for (ProjectionDefinition definition : definitions) {
      validateProjectionDefinition(definition);
      sqlBuilder
          .append(",\n PROJECTION ")
          .append(quoteProjectionIdentifier(definition.name()))
          .append(" (\n  ")
          .append(definition.query().trim())
          .append("\n )");
      if (!definition.settings().isEmpty()) {
        String settings =
            new TreeMap<>(definition.settings())
                .entrySet().stream()
                    .map(entry -> entry.getKey() + " = " + entry.getValue())
                    .collect(java.util.stream.Collectors.joining(", "));
        sqlBuilder.append(" WITH SETTINGS (").append(settings).append(")");
      }
    }
    return sqlBuilder.toString();
  }

  private static String requiredText(JsonNode object, String field) {
    JsonNode value = object.get(field);
    Preconditions.checkArgument(
        value != null && value.isTextual() && StringUtils.isNotBlank(value.asText()),
        "ClickHouse projection property must include non-empty text field '%s'",
        field);
    return value.asText();
  }

  static Map<String, String> parseProjectionSettings(String json) {
    JsonNode settingsNode;
    try {
      settingsNode = PROJECTION_JSON_MAPPER.readTree(json);
    } catch (JsonProcessingException e) {
      throw new IllegalArgumentException("Invalid ClickHouse projection settings JSON", e);
    }
    return parseProjectionSettings(settingsNode);
  }

  private static Map<String, String> parseProjectionSettings(@Nullable JsonNode settingsNode) {
    if (settingsNode == null) {
      return Collections.emptyMap();
    }
    Preconditions.checkArgument(
        settingsNode.isObject(), "Projection settings must be a JSON object");

    Map<String, String> settings = new TreeMap<>();
    for (Map.Entry<String, JsonNode> field : settingsNode.properties()) {
      JsonNode value = field.getValue();
      Preconditions.checkArgument(
          PROJECTION_SETTING_NAME_PATTERN.matcher(field.getKey()).matches(),
          "Invalid ClickHouse projection setting name");
      Preconditions.checkArgument(
          value.isTextual() && isSafeSettingLiteral(value.asText()),
          "Unsupported ClickHouse projection setting value");
      settings.put(field.getKey(), value.asText().trim());
    }
    return Collections.unmodifiableMap(settings);
  }

  private static void validateProjectionDefinition(ProjectionDefinition definition) {
    Preconditions.checkArgument(
        StringUtils.isNotBlank(definition.name()), "ClickHouse projection name is required");
    Preconditions.checkArgument(
        definition.name().chars().noneMatch(Character::isISOControl),
        "ClickHouse projection name contains a control character");
    Preconditions.checkArgument(
        "Normal".equals(definition.type()) || "Aggregate".equals(definition.type()),
        "Unsupported ClickHouse projection type: %s",
        definition.type());
    Preconditions.checkArgument(
        StringUtils.isNotBlank(definition.query()) && isSafeProjectionQuery(definition.query()),
        "Invalid ClickHouse projection query");
    Preconditions.checkArgument(
        definition.settings() != null, "Projection settings cannot be null");
    definition
        .settings()
        .forEach(
            (name, value) -> {
              Preconditions.checkArgument(
                  PROJECTION_SETTING_NAME_PATTERN.matcher(name).matches(),
                  "Invalid ClickHouse projection setting name");
              Preconditions.checkArgument(
                  isSafeSettingLiteral(value), "Unsupported ClickHouse projection setting value");
            });
  }

  private static boolean isSafeSettingLiteral(String value) {
    String literal = StringUtils.trimToEmpty(value);
    return NUMERIC_SETTING_LITERAL_PATTERN.matcher(literal).matches()
        || "true".equalsIgnoreCase(literal)
        || "false".equalsIgnoreCase(literal)
        || IDENTIFIER_SETTING_LITERAL_PATTERN.matcher(literal).matches()
        || isValidQuotedSettingLiteral(literal);
  }

  private static boolean isValidQuotedSettingLiteral(String literal) {
    if (literal.length() < 2
        || literal.charAt(0) != '\''
        || literal.charAt(literal.length() - 1) != '\'') {
      return false;
    }
    for (int i = 1; i < literal.length() - 1; i++) {
      char current = literal.charAt(i);
      if (current == '\\') {
        if (i + 1 >= literal.length() - 1) {
          return false;
        }
        i++;
      } else if (current == '\'') {
        if (i + 1 >= literal.length() - 1 || literal.charAt(i + 1) != '\'') {
          return false;
        }
        i++;
      }
    }
    return true;
  }

  private static boolean isSafeProjectionQuery(String query) {
    int depth = 0;
    char quote = 0;
    boolean identifierQuote = false;
    StringBuilder quotedIdentifier = new StringBuilder();
    boolean hasSelect = false;
    StringBuilder token = new StringBuilder();
    for (int i = 0; i < query.length(); i++) {
      char current = query.charAt(i);
      if (quote != 0) {
        if (current == '\\' && i + 1 < query.length()) {
          char escaped = query.charAt(++i);
          if (identifierQuote) {
            quotedIdentifier.append(escaped);
          }
        } else if (current == quote) {
          if (i + 1 < query.length() && query.charAt(i + 1) == quote) {
            if (identifierQuote) {
              quotedIdentifier.append(current);
            }
            i++;
          } else {
            if (identifierQuote && "_part_offset".equalsIgnoreCase(quotedIdentifier.toString())) {
              return false;
            }
            quote = 0;
            identifierQuote = false;
            quotedIdentifier.setLength(0);
          }
        } else if (identifierQuote) {
          quotedIdentifier.append(current);
        }
        continue;
      }

      if (Character.isLetterOrDigit(current) || current == '_') {
        token.append(Character.toLowerCase(current));
        continue;
      }
      if (!token.isEmpty()) {
        String value = token.toString();
        if ("_part_offset".equals(value) || (depth == 0 && "where".equals(value))) {
          return false;
        }
        hasSelect |= "select".equals(value);
        token.setLength(0);
      }

      if (current == '\'' || current == '"' || current == '`') {
        quote = current;
        identifierQuote = current != '\'';
        quotedIdentifier.setLength(0);
      } else if (current == ';' || current == '#') {
        return false;
      } else if (current == '-' && i + 1 < query.length() && query.charAt(i + 1) == '-') {
        return false;
      } else if (current == '/'
          && i + 1 < query.length()
          && (query.charAt(i + 1) == '*' || query.charAt(i + 1) == '/')) {
        return false;
      } else if (current == '(') {
        depth++;
      } else if (current == ')' && --depth < 0) {
        return false;
      }
    }
    if (!token.isEmpty()) {
      String value = token.toString();
      if ("_part_offset".equals(value) || (depth == 0 && "where".equals(value))) {
        return false;
      }
      hasSelect |= "select".equals(value);
    }
    return quote == 0 && depth == 0 && hasSelect;
  }

  private static String quoteProjectionIdentifier(String identifier) {
    Preconditions.checkArgument(StringUtils.isNotBlank(identifier), "Projection name is required");
    return "`" + identifier.replace("\\", "\\\\").replace("`", "\\`") + "`";
  }

  static Transform[] parsePartitioning(@Nullable String partitionKey) {
    return parsePartitioning(partitionKey, Collections.emptyMap());
  }

  static Transform[] parsePartitioning(
      @Nullable String partitionKey, Map<String, String> nativeColumnTypes) {
    if (StringUtils.isBlank(partitionKey)) {
      return Transforms.EMPTY_TRANSFORM;
    }

    String trimmedKey = normalizePartitionKey(partitionKey);
    if (StringUtils.isBlank(trimmedKey)) {
      return Transforms.EMPTY_TRANSFORM;
    }

    List<Transform> transforms = new ArrayList<>();
    for (String part : ClickHouseExpressionUtils.splitTopLevel(trimmedKey)) {
      // Since 26.5 ClickHouse keeps parentheses around single elements: PARTITION BY ((a), (b))
      // is reported as "((a), (b))", which leaves "(a)" and "(b)" here.
      String expression = ClickHouseExpressionUtils.stripRedundantParentheses(part);
      if (StringUtils.isBlank(expression)) {
        continue;
      }
      Transform transform = parsePartitionExpression(expression, nativeColumnTypes);
      if (transform == null) {
        // A single unsupported native expression means the whole partition key cannot be
        // represented as structured transforms.
        return Transforms.EMPTY_TRANSFORM;
      }
      transforms.add(transform);
    }

    return transforms.toArray(new Transform[0]);
  }

  static String toPartitionExpression(Transform transform) {
    Preconditions.checkArgument(transform != null, "Partition transform cannot be null");
    String name = transform.name().toLowerCase(Locale.ROOT);
    return switch (name) {
      case Transforms.NAME_OF_IDENTITY -> quoteIdentifier(partitionFieldName(transform));
      case Transforms.NAME_OF_YEAR ->
          "toYear(%s)".formatted(quoteIdentifier(partitionFieldName(transform)));
      case Transforms.NAME_OF_MONTH ->
          "toYYYYMM(%s)".formatted(quoteIdentifier(partitionFieldName(transform)));
      // Day transforms use the integer form; legacy toDate keys remain readable but are
      // canonicalized to toYYYYMMDD when creating another table from the loaded transform.
      case Transforms.NAME_OF_DAY ->
          "toYYYYMMDD(%s)".formatted(quoteIdentifier(partitionFieldName(transform)));
      case "tostartofweek" ->
          "toStartOfWeek(%s)".formatted(quoteIdentifier(partitionFieldName(transform)));
      case "tostartofmonth" ->
          "toStartOfMonth(%s)".formatted(quoteIdentifier(partitionFieldName(transform)));
      case "tostartofquarter" ->
          "toStartOfQuarter(%s)".formatted(quoteIdentifier(partitionFieldName(transform)));
      case "tostartofyear" ->
          "toStartOfYear(%s)".formatted(quoteIdentifier(partitionFieldName(transform)));
      default ->
          throw new IllegalArgumentException(
              "Unsupported partition transform: " + transform.name());
    };
  }

  static List<String> extractShardingKeyColumns(String shardingKey) {
    String normalized = normalizeShardingKeyExpression(shardingKey);
    if (StringUtils.isBlank(normalized)) {
      return Collections.emptyList();
    }

    String[] parts = normalized.split(",");
    List<String> columns = new ArrayList<>();
    for (String part : parts) {
      String column = normalizeIdentifier(part);
      Preconditions.checkArgument(
          isSimpleIdentifier(column), "Sharding key contains unsupported expression: %s", part);
      columns.add(column);
    }
    return ImmutableList.copyOf(columns);
  }

  static String formatShardingKey(String shardingKey) {
    String trimmed = StringUtils.trim(shardingKey);
    if (StringUtils.isBlank(trimmed)) {
      return trimmed;
    }

    String normalized = normalizeIdentifier(trimmed);
    if (isSimpleIdentifier(normalized)) {
      return quoteIdentifier(normalized);
    }
    return trimmed;
  }

  static String[][] parseIndexFields(String expression) {
    if (StringUtils.isBlank(expression)) {
      return new String[0][];
    }

    String normalized = normalizeIndexExpression(expression);
    if (StringUtils.isBlank(normalized)) {
      return new String[0][];
    }

    List<String[]> fields = new ArrayList<>();
    for (String part : ClickHouseExpressionUtils.splitTopLevel(normalized)) {
      String col = normalizeIdentifier(ClickHouseExpressionUtils.stripEnclosingParentheses(part));
      Preconditions.checkArgument(
          isSimpleIdentifier(col), "Unsupported index expression: " + expression);
      fields.add(new String[] {col});
    }

    return fields.toArray(new String[0][]);
  }

  static String normalizeIndexExpression(String expression) {
    // Since 26.5 ClickHouse reports INDEX idx (`a`) as "(a)", keeping the parentheses.
    String current = ClickHouseExpressionUtils.stripEnclosingParentheses(expression);

    if (StringUtils.startsWithIgnoreCase(current, "tuple(") && StringUtils.endsWith(current, ")")) {
      current = current.substring("tuple(".length(), current.length() - 1).trim();
    }

    return current;
  }

  static String normalizeIdentifier(String identifier) {
    // Unquote only a single quoted identifier: "`a-b` + `x-y`" is an expression and stays intact.
    String unquoted = ClickHouseExpressionUtils.unquoteIdentifier(identifier);
    return unquoted != null ? unquoted : StringUtils.trim(identifier);
  }

  static boolean isSimpleIdentifier(String identifier) {
    return StringUtils.isNotBlank(identifier)
        && !StringUtils.containsAny(identifier, "(", ")", " ", "%", "+", "-", "*", "/");
  }

  /**
   * Extracts a single column through unary toDate conversions, with bounded nesting. Other wrappers
   * can change the partition value and are not removed. Explicit time zones and other
   * multi-argument conversions remain unsupported.
   */
  @Nullable
  static String extractInnermostField(@Nullable String expression) {
    String current = ClickHouseExpressionUtils.stripEnclosingParentheses(expression);
    for (int depth = 0; depth < 10 && StringUtils.isNotBlank(current); depth++) {
      String identifier = extractPartitionIdentifier(current);
      if (identifier != null) {
        return identifier;
      }
      Matcher matcher = FUNCTION_WRAPPER_PATTERN.matcher(current);
      if (!matcher.matches() || !StringUtils.equalsIgnoreCase(matcher.group(1), "toDate")) {
        return null;
      }
      current = ClickHouseExpressionUtils.stripEnclosingParentheses(matcher.group(2));
    }
    return null;
  }

  private static boolean isStrictIdentifier(String identifier) {
    return StringUtils.isNotBlank(identifier) && identifier.matches("^[a-zA-Z_][a-zA-Z0-9_]*$");
  }

  private static String normalizeShardingKeyExpression(String expression) {
    String current = expression.trim();

    boolean stripped = true;
    while (stripped) {
      stripped = false;
      Matcher matcher = FUNCTION_WRAPPER_PATTERN.matcher(current);
      if (matcher.matches()) {
        current = matcher.group(2).trim();
        stripped = true;
      }
    }

    return normalizeIndexExpression(current);
  }

  @Nullable
  private static Transform parsePartitionExpression(
      String expression, Map<String, String> nativeColumnTypes) {
    String trimmedExpression = StringUtils.trim(expression);

    Matcher toYearMatcher = TO_YEAR_PATTERN.matcher(trimmedExpression);
    if (toYearMatcher.matches()) {
      String identifier =
          extractTemporalPartitionIdentifier(toYearMatcher.group(1), nativeColumnTypes);
      return identifier == null ? null : Transforms.year(identifier);
    }

    Matcher toYYYYMMMatcher = TO_MONTH_PATTERN.matcher(trimmedExpression);
    if (toYYYYMMMatcher.matches()) {
      String identifier =
          extractTemporalPartitionIdentifier(toYYYYMMMatcher.group(1), nativeColumnTypes);
      return identifier == null ? null : Transforms.month(identifier);
    }

    Matcher toDateMatcher = TO_DATE_PATTERN.matcher(trimmedExpression);
    if (toDateMatcher.matches()) {
      String identifier = extractDatePartitionIdentifier(toDateMatcher.group(1), nativeColumnTypes);
      // toDate accepts strings/numbers and narrows wider temporal ranges. Replacing those casts
      // with toYYYYMMDD(column) would change values or fail, so retain their native expression.
      String nativeType = identifier == null ? null : nativeColumnTypes.get(identifier);
      if (nativeType != null && !"Date".equals(nativeType)) {
        return null;
      }
      return identifier == null ? null : Transforms.day(identifier);
    }

    Matcher toDayMatcher = TO_DAY_PATTERN.matcher(trimmedExpression);
    if (toDayMatcher.matches()) {
      String identifier = extractDatePartitionIdentifier(toDayMatcher.group(1), nativeColumnTypes);
      return identifier == null ? null : Transforms.day(identifier);
    }

    Matcher toStartOfWeekMatcher = TO_START_OF_WEEK_PATTERN.matcher(trimmedExpression);
    if (toStartOfWeekMatcher.matches()) {
      String identifier = extractPartitionIdentifier(toStartOfWeekMatcher.group(1));
      return identifier == null
          ? null
          : Transforms.apply("toStartOfWeek", new Expression[] {NamedReference.field(identifier)});
    }

    Matcher toStartOfMonthMatcher = TO_START_OF_MONTH_PATTERN.matcher(trimmedExpression);
    if (toStartOfMonthMatcher.matches()) {
      String identifier = extractPartitionIdentifier(toStartOfMonthMatcher.group(1));
      return identifier == null
          ? null
          : Transforms.apply("toStartOfMonth", new Expression[] {NamedReference.field(identifier)});
    }

    Matcher toStartOfQuarterMatcher = TO_START_OF_QUARTER_PATTERN.matcher(trimmedExpression);
    if (toStartOfQuarterMatcher.matches()) {
      String identifier = extractPartitionIdentifier(toStartOfQuarterMatcher.group(1));
      return identifier == null
          ? null
          : Transforms.apply(
              "toStartOfQuarter", new Expression[] {NamedReference.field(identifier)});
    }

    Matcher toStartOfYearMatcher = TO_START_OF_YEAR_PATTERN.matcher(trimmedExpression);
    if (toStartOfYearMatcher.matches()) {
      String identifier = extractPartitionIdentifier(toStartOfYearMatcher.group(1));
      return identifier == null
          ? null
          : Transforms.apply("toStartOfYear", new Expression[] {NamedReference.field(identifier)});
    }

    String identifier = extractPartitionIdentifier(trimmedExpression);
    return identifier == null ? null : Transforms.identity(identifier);
  }

  @Nullable
  private static String extractDatePartitionIdentifier(
      String expression, Map<String, String> nativeColumnTypes) {
    String identifier = extractPartitionIdentifier(expression);
    if (identifier != null) {
      return identifier;
    }
    identifier = extractInnermostField(expression);
    // toDate is an identity only for native Date. Other input types can overflow or require
    // casts. Even DateTime can cross the epoch boundary in a non-UTC timezone when converted
    // to Date. Without this identity guarantee, retain the native key instead of dropping casts.
    return identifier != null && "Date".equals(nativeColumnTypes.get(identifier))
        ? identifier
        : null;
  }

  /**
   * Resolves the partition column for a year/month granularity function, trying both toDate and
   * toDateTime unwrapping.
   */
  @Nullable
  private static String extractTemporalPartitionIdentifier(
      String expression, Map<String, String> nativeColumnTypes) {
    String identifier = extractDatePartitionIdentifier(expression, nativeColumnTypes);
    if (identifier != null) {
      return identifier;
    }
    return extractDateTimePartitionIdentifier(expression, nativeColumnTypes);
  }

  /**
   * Unwraps a single toDateTime conversion when the inner column is native DateTime. toDateTime is
   * an identity only for DateTime; other input types are not unwrapped.
   */
  @Nullable
  private static String extractDateTimePartitionIdentifier(
      String expression, Map<String, String> nativeColumnTypes) {
    String identifier = extractPartitionIdentifier(expression);
    if (identifier != null) {
      return identifier;
    }
    String trimmed = ClickHouseExpressionUtils.stripEnclosingParentheses(expression);
    Matcher matcher = TO_DATETIME_PATTERN.matcher(trimmed);
    if (!matcher.matches()) {
      return null;
    }
    String inner = extractPartitionIdentifier(matcher.group(1));
    return inner != null && "DateTime".equals(nativeColumnTypes.get(inner)) ? inner : null;
  }

  /**
   * Extracts a partition column name from an expression. A backtick-quoted identifier (which may
   * contain special characters such as {@code -}) is always treated as a column name. Otherwise the
   * expression must match the strict column-name pattern. Returns {@code null} for arbitrary
   * expressions such as {@code f(x)} that cannot be represented as a single column reference.
   */
  @Nullable
  private static String extractPartitionIdentifier(String expression) {
    // Since 26.5 ClickHouse keeps parentheses around function arguments: PARTITION BY
    // toYYYYMM((day)) is reported as "toYYYYMM((day))", which leaves "(day)" here.
    String trimmed = ClickHouseExpressionUtils.stripEnclosingParentheses(expression);
    if (StringUtils.startsWith(trimmed, "`")) {
      String inner = ClickHouseExpressionUtils.unquoteIdentifier(trimmed);
      return StringUtils.isNotBlank(inner) ? inner : null;
    }
    return isStrictIdentifier(trimmed) ? trimmed : null;
  }

  private static String normalizePartitionKey(String partitionKey) {
    // Strip first, as normalizeIndexExpression does: since 26.5 ClickHouse reports
    // PARTITION BY (tuple(a, b)) as "(tuple(a, b))". Only parentheses that enclose the whole key
    // are removed, so "(a) + (b)" stays intact.
    String trimmedKey = ClickHouseExpressionUtils.stripEnclosingParentheses(partitionKey);
    if (StringUtils.equalsIgnoreCase(trimmedKey, "tuple()")) {
      return "";
    }
    if (StringUtils.startsWithIgnoreCase(trimmedKey, "tuple(")
        && StringUtils.endsWith(trimmedKey, ")")) {
      return trimmedKey.substring("tuple(".length(), trimmedKey.length() - 1).trim();
    }
    return trimmedKey;
  }

  private static String quoteIdentifier(String identifier) {
    return String.format("`%s`", identifier);
  }

  private static String partitionFieldName(Transform transform) {
    Preconditions.checkArgument(
        transform.arguments().length == 1
            && transform.arguments()[0] instanceof NamedReference
            && ((NamedReference) transform.arguments()[0]).fieldName().length == 1,
        "ClickHouse partition transform only supports a single column reference");

    return ((NamedReference) transform.arguments()[0]).fieldName()[0];
  }
}
