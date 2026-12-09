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
import java.util.Map;
import java.util.Objects;
import javax.annotation.Nullable;

/** Validates the permanent tag-level opt-in to multi-value assignments. */
public final class TagAssignmentMode {
  private TagAssignmentMode() {}

  /**
   * Reads the assignment mode without changing or validating stored tag properties.
   *
   * @param properties The tag properties, or null.
   * @return Whether multi-value assignment is enabled.
   */
  public static boolean isMultiValue(@Nullable Map<String, String> properties) {
    return properties != null && Boolean.parseBoolean(properties.get(Tag.PROPERTY_MULTI_VALUE));
  }

  /**
   * Validates a new tag's reserved assignment-mode property.
   *
   * @param properties The new tag properties, or null.
   * @throws IllegalArgumentException If multiValue is present but is not true or false.
   */
  public static void validateProperties(@Nullable Map<String, String> properties) {
    if (properties != null && properties.containsKey(Tag.PROPERTY_MULTI_VALUE)) {
      String value = properties.get(Tag.PROPERTY_MULTI_VALUE);
      Preconditions.checkArgument(
          "true".equalsIgnoreCase(value) || "false".equalsIgnoreCase(value),
          "Tag property %s must be true or false",
          Tag.PROPERTY_MULTI_VALUE);
    }
  }

  /**
   * Validates a property update, preserving unrelated edits to legacy properties.
   *
   * @param current The current properties, or null.
   * @param updated The updated properties, or null.
   * @throws IllegalArgumentException If an enabled mode is disabled or removed, or a new value is
   *     invalid.
   */
  public static void validateChange(
      @Nullable Map<String, String> current, @Nullable Map<String, String> updated) {
    String previous = current == null ? null : current.get(Tag.PROPERTY_MULTI_VALUE);
    String next = updated == null ? null : updated.get(Tag.PROPERTY_MULTI_VALUE);
    boolean wasPresent = current != null && current.containsKey(Tag.PROPERTY_MULTI_VALUE);
    boolean isPresent = updated != null && updated.containsKey(Tag.PROPERTY_MULTI_VALUE);
    if (!Objects.equals(previous, next) || wasPresent != isPresent) {
      validateProperties(updated);
      Preconditions.checkArgument(
          !isMultiValue(current) || isMultiValue(updated),
          "Tag property %s cannot be disabled or removed once enabled",
          Tag.PROPERTY_MULTI_VALUE);
    }
  }
}
