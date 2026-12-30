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

package org.apache.gravitino.tag;

import com.google.common.base.Preconditions;
import java.util.Objects;
import java.util.Optional;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.annotation.Evolving;

/** Represents one tag assignment value in tag association requests. */
@Evolving
public final class TagValue {

  private final String name;

  @Nullable private final String value;

  private TagValue(String name, @Nullable String value) {
    this.name = name;
    this.value = value;
  }

  /**
   * Creates a valued tag assignment value.
   *
   * <p>Preserves legacy values for reads and removals. Operations that add values must call {@link
   * #validateValue(String)} on newly supplied values.
   *
   * @param name The tag name.
   * @param value The assignment value.
   * @return The tag value.
   */
  public static TagValue of(String name, String value) {
    Preconditions.checkArgument(StringUtils.isNotBlank(name), "Tag name must not be blank");
    Preconditions.checkArgument(StringUtils.isNotBlank(value), "Tag value must not be blank");
    return new TagValue(name, value);
  }

  /**
   * Validates a case-sensitive assignment, allowed, or selector value without normalizing it.
   *
   * <p>Whitespace is Unicode White_Space plus the control separators U+001C through U+001F,
   * matching the Python validator.
   *
   * @param value The value to validate.
   * @throws IllegalArgumentException If the value is blank, exceeds 256 UTF-16 code units, or has
   *     leading or trailing whitespace.
   */
  public static void validateValue(String value) {
    Preconditions.checkArgument(StringUtils.isNotBlank(value), "Tag value must not be blank");
    Preconditions.checkArgument(value.length() <= 256, "Tag value must not exceed 256 characters");
    Preconditions.checkArgument(
        !isValueWhitespace(value.codePointAt(0))
            && !isValueWhitespace(value.codePointBefore(value.length())),
        "Tag value must not contain leading or trailing whitespace");
  }

  /**
   * Creates a tag assignment with no value.
   *
   * @param name The tag name.
   * @return The tag value.
   */
  public static TagValue noValue(String name) {
    Preconditions.checkArgument(StringUtils.isNotBlank(name), "Tag name must not be blank");
    return new TagValue(name, null);
  }

  /**
   * @return The tag name.
   */
  public String name() {
    return name;
  }

  /**
   * @return The optional assignment value.
   */
  public Optional<String> value() {
    return Optional.ofNullable(value);
  }

  /**
   * Compares this value with another object.
   *
   * @param o The object to compare.
   * @return True if the object is equal to this value.
   */
  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof TagValue)) {
      return false;
    }

    TagValue that = (TagValue) o;
    return Objects.equals(name, that.name) && Objects.equals(value, that.value);
  }

  /**
   * @return The hash code of this tag value.
   */
  @Override
  public int hashCode() {
    return Objects.hash(name, value);
  }

  /**
   * @return The string representation of this tag value.
   */
  @Override
  public String toString() {
    return "TagValue{" + "name=" + name + ", value=" + value + "}";
  }

  private static boolean isValueWhitespace(int codePoint) {
    // Keep this set in sync with TagValue._VALUE_WHITESPACE in the Python client.
    return (codePoint >= 0x0009 && codePoint <= 0x000D)
        || (codePoint >= 0x001C && codePoint <= 0x0020)
        || codePoint == 0x0085
        || codePoint == 0x00A0
        || codePoint == 0x1680
        || (codePoint >= 0x2000 && codePoint <= 0x200A)
        || codePoint == 0x2028
        || codePoint == 0x2029
        || codePoint == 0x202F
        || codePoint == 0x205F
        || codePoint == 0x3000;
  }
}
