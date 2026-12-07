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
package org.apache.gravitino.dto.requests;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.base.Preconditions;
import java.util.Map;
import javax.annotation.Nullable;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.ToString;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.rest.RESTRequest;
import org.apache.gravitino.tag.TagValue;
import org.apache.gravitino.tag.TagValueConstraint;

/** Represents a request to create a tag. */
@Getter
@EqualsAndHashCode
@ToString
public class TagCreateRequest implements RESTRequest {

  private static final int MAX_ALLOWED_VALUE_LENGTH = 256;

  @JsonProperty("name")
  private final String name;

  @JsonProperty("comment")
  @Nullable
  private final String comment;

  @JsonProperty("properties")
  @Nullable
  private Map<String, String> properties;

  @JsonProperty("allowedValues")
  @Nullable
  private final String[] allowedValues;

  /**
   * Creates a new TagCreateRequest.
   *
   * @param name The name of the tag.
   * @param comment The comment of the tag.
   * @param properties The properties of the tag.
   */
  public TagCreateRequest(String name, String comment, Map<String, String> properties) {
    this(name, comment, properties, null);
  }

  /**
   * Creates a new TagCreateRequest.
   *
   * @param name The name of the tag.
   * @param comment The comment of the tag.
   * @param properties The properties of the tag.
   * @param allowedValues The allowed assignment values of the tag.
   */
  public TagCreateRequest(
      String name, String comment, Map<String, String> properties, String[] allowedValues) {
    this.name = name;
    this.comment = comment;
    this.properties = properties;
    this.allowedValues = allowedValues;
  }

  /** This is the constructor that is used by Jackson deserializer */
  public TagCreateRequest() {
    this(null, null, null, null);
  }

  /**
   * Returns the tag value constraint represented by this request.
   *
   * @return The tag value constraint.
   */
  public TagValueConstraint valueConstraint() {
    if (allowedValues == null) {
      return TagValueConstraint.anyValue();
    }
    if (allowedValues.length == 0) {
      return TagValueConstraint.noValue();
    }
    return TagValueConstraint.ofAllowedValues(allowedValues);
  }

  /**
   * Validates the request.
   *
   * @throws IllegalArgumentException If the request is invalid, this exception is thrown.
   */
  @Override
  public void validate() throws IllegalArgumentException {
    Preconditions.checkArgument(
        StringUtils.isNotBlank(name), "\"name\" is required and cannot be empty");
    RequestValidation.properties(properties);

    if (allowedValues != null) {
      for (String value : allowedValues) {
        Preconditions.checkArgument(
            StringUtils.isNotBlank(value), "allowedValues cannot contain null or empty values");
        Preconditions.checkArgument(
            value.length() <= MAX_ALLOWED_VALUE_LENGTH,
            "Each allowed value must not exceed %s characters",
            MAX_ALLOWED_VALUE_LENGTH);
        TagValue.validateValue(value);
      }
    }
  }
}
