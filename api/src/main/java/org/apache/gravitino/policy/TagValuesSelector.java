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
package org.apache.gravitino.policy;

import com.google.common.base.Preconditions;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Set;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.annotation.Evolving;

/** A selector that matches any of several exact tag assignment values. */
@Evolving
public final class TagValuesSelector implements PolicyAssociationSelector {
  /** The selector type for OR matching of named tag assignment values. */
  public static final String TYPE = "TAG_VALUES";

  private final Set<String> values;

  private TagValuesSelector(Set<String> values) {
    this.values = Collections.unmodifiableSet(values);
  }

  /**
   * Creates a selector with case-sensitive OR semantics.
   *
   * <p>Duplicates are removed in insertion order. Stored values are preserved; new association
   * requests validate values at the write boundary.
   *
   * @param values One or more nonblank assignment values.
   * @return The selector.
   * @throws IllegalArgumentException If values are null, empty, or contain a blank value.
   */
  public static TagValuesSelector of(String... values) {
    Preconditions.checkArgument(
        values != null && values.length > 0, "Selector values cannot be empty");
    Set<String> distinct = new LinkedHashSet<>();
    for (String value : values) {
      Preconditions.checkArgument(StringUtils.isNotBlank(value), "Selector value cannot be blank");
      distinct.add(value);
    }
    return new TagValuesSelector(distinct);
  }

  @Override
  public String type() {
    return TYPE;
  }

  /**
   * Returns a defensive copy of the values in insertion order.
   *
   * @return The values matched by this selector.
   */
  public String[] values() {
    return values.toArray(new String[0]);
  }

  /**
   * Tests whether this selector contains an exact, case-sensitive value.
   *
   * @param value The assignment value to test.
   * @return Whether the value is selected.
   */
  public boolean contains(String value) {
    return values.contains(value);
  }

  @Override
  public boolean equals(Object other) {
    return other instanceof TagValuesSelector && values.equals(((TagValuesSelector) other).values);
  }

  @Override
  public int hashCode() {
    return values.hashCode();
  }

  @Override
  public String toString() {
    return "TagValuesSelector{values=" + values + "}";
  }
}
