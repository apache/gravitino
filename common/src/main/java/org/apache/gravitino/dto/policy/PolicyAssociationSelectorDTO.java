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
package org.apache.gravitino.dto.policy;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.google.common.base.Preconditions;
import java.util.Arrays;
import javax.annotation.Nullable;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.ToString;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.json.StrictJsonStringDeserializer;
import org.apache.gravitino.policy.AllValuesSelector;
import org.apache.gravitino.policy.ExpressionSelector;
import org.apache.gravitino.policy.PolicyAssociationSelector;
import org.apache.gravitino.policy.TagValueSelector;
import org.apache.gravitino.policy.TagValuesSelector;
import org.apache.gravitino.tag.TagValue;

/** Data transfer object for a policy-to-tag selector. */
@Getter
@ToString
@EqualsAndHashCode
public class PolicyAssociationSelectorDTO {

  @JsonProperty("type")
  private String type;

  @JsonInclude(JsonInclude.Include.NON_NULL)
  @JsonProperty("value")
  @Nullable
  private String value;

  @JsonInclude(JsonInclude.Include.NON_NULL)
  @JsonProperty("values")
  @JsonDeserialize(contentUsing = StrictJsonStringDeserializer.class)
  @Nullable
  private String[] values;

  @JsonInclude(JsonInclude.Include.NON_NULL)
  @JsonProperty("expression")
  @JsonDeserialize(using = StrictJsonStringDeserializer.class)
  @Nullable
  private String expression;

  private PolicyAssociationSelectorDTO() {}

  /**
   * Creates a selector DTO.
   *
   * @param type The selector type.
   * @param value The selector value, or null for {@link AllValuesSelector}.
   */
  public PolicyAssociationSelectorDTO(String type, @Nullable String value) {
    this(type, value, null, null);
  }

  /**
   * Creates a selector DTO with either a single value or a list of values.
   *
   * @param type The selector type.
   * @param value The value for TAG_VALUE, otherwise null.
   * @param values The values for TAG_VALUES, otherwise null.
   */
  public PolicyAssociationSelectorDTO(
      String type, @Nullable String value, @Nullable String[] values) {
    this(type, value, values, null);
  }

  /**
   * Creates a selector DTO with value, values, or expression.
   *
   * @param type The selector type.
   * @param value The value for TAG_VALUE, otherwise null.
   * @param values The values for TAG_VALUES, otherwise null.
   * @param expression The expression for EXPRESSION, otherwise null.
   */
  public PolicyAssociationSelectorDTO(
      String type, @Nullable String value, @Nullable String[] values, @Nullable String expression) {
    this.type = type;
    this.value = value;
    this.values = values == null ? null : values.clone();
    this.expression = expression;
  }

  /**
   * Creates a DTO from an API selector.
   *
   * @param selector The API selector.
   * @return The selector DTO.
   */
  public static PolicyAssociationSelectorDTO fromSelector(PolicyAssociationSelector selector) {
    Preconditions.checkArgument(selector != null, "Selector cannot be null");
    if (selector instanceof AllValuesSelector) {
      return new PolicyAssociationSelectorDTO(AllValuesSelector.TYPE, null);
    }
    if (selector instanceof TagValueSelector) {
      return new PolicyAssociationSelectorDTO(
          TagValueSelector.TYPE, ((TagValueSelector) selector).value());
    }
    if (selector instanceof TagValuesSelector) {
      return new PolicyAssociationSelectorDTO(
          TagValuesSelector.TYPE, null, ((TagValuesSelector) selector).values());
    }
    if (selector instanceof ExpressionSelector) {
      return new PolicyAssociationSelectorDTO(
          ExpressionSelector.TYPE, null, null, ((ExpressionSelector) selector).expression());
    }
    throw new IllegalArgumentException("Unsupported selector type: " + selector.type());
  }

  /** Validates the selector structure while preserving legacy values in responses. */
  public void validate() {
    Preconditions.checkArgument(StringUtils.isNotBlank(type), "Selector type cannot be blank");
    if (ExpressionSelector.TYPE.equals(type)) {
      Preconditions.checkArgument(value == null, "EXPRESSION selector must not define a value");
      Preconditions.checkArgument(values == null, "EXPRESSION selector must not define values");
      Preconditions.checkArgument(
          StringUtils.isNotBlank(expression), "Selector expression cannot be blank");
      return;
    }
    Preconditions.checkArgument(
        expression == null, "%s selector must not define an expression", type);
    if (TagValuesSelector.TYPE.equals(type)) {
      Preconditions.checkArgument(value == null, "TAG_VALUES selector must not define a value");
      Preconditions.checkArgument(
          values != null && values.length > 0, "Selector values cannot be empty");
      Preconditions.checkArgument(
          Arrays.stream(values).allMatch(StringUtils::isNotBlank),
          "Selector value cannot be blank");
      return;
    }
    Preconditions.checkArgument(values == null, "%s selector must not define values", type);
    if (AllValuesSelector.TYPE.equals(type)) {
      Preconditions.checkArgument(value == null, "ALL_VALUES selector must not define a value");
      return;
    }
    Preconditions.checkArgument(
        TagValueSelector.TYPE.equals(type), "Unsupported selector type: %s", type);
    Preconditions.checkArgument(StringUtils.isNotBlank(value), "Selector value cannot be blank");
  }

  /** Validates a newly supplied selector for an association request. */
  public void validateForWrite() {
    validate();
    if (TagValueSelector.TYPE.equals(type)) {
      TagValue.validateValue(value);
    } else if (TagValuesSelector.TYPE.equals(type)) {
      Arrays.stream(values).forEach(TagValue::validateValue);
    } else if (ExpressionSelector.TYPE.equals(type)) {
      Preconditions.checkArgument(
          expression.length() <= ExpressionSelector.MAX_EXPRESSION_LENGTH,
          "Selector expression length %s exceeds maximum allowed length %s",
          expression.length(),
          ExpressionSelector.MAX_EXPRESSION_LENGTH);
    }
  }

  /**
   * Converts this DTO to an API selector.
   *
   * @return The API selector.
   */
  public PolicyAssociationSelector toSelector() {
    validate();
    if (AllValuesSelector.TYPE.equals(type)) {
      return AllValuesSelector.get();
    }
    if (TagValuesSelector.TYPE.equals(type)) {
      return TagValuesSelector.of(values);
    }
    if (ExpressionSelector.TYPE.equals(type)) {
      return ExpressionSelector.of(expression);
    }
    return TagValueSelector.of(value);
  }
}
