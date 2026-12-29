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
package org.apache.gravitino.discovery;

import com.google.common.base.Preconditions;
import java.util.Objects;
import java.util.Optional;
import javax.annotation.Nullable;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.annotation.Evolving;

/**
 * Limited approved summary of a table for discovery with {@code BROWSE} or read access. Exposes
 * only the qualified table identifier and explicitly approved description without leaking hidden
 * columns, tags, raw comments, properties, or credentials.
 */
@Evolving
public final class TableSummary {

  private final NameIdentifier identifier;
  @Nullable private final String approvedDescription;

  /**
   * Creates a new {@link TableSummary}.
   *
   * @param identifier The qualified table identifier ({@code catalog.schema.table}).
   * @param approvedDescription The explicitly approved description, or {@code null} if none.
   */
  public TableSummary(NameIdentifier identifier, @Nullable String approvedDescription) {
    Preconditions.checkArgument(identifier != null, "identifier must not be null");
    this.identifier = identifier;
    this.approvedDescription = approvedDescription;
  }

  /**
   * Returns the qualified table identifier.
   *
   * @return The qualified table identifier.
   */
  public NameIdentifier identifier() {
    return identifier;
  }

  /**
   * Returns the explicitly approved description, if present.
   *
   * @return An optional containing the approved description.
   */
  public Optional<String> approvedDescription() {
    return Optional.ofNullable(approvedDescription);
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof TableSummary)) {
      return false;
    }
    TableSummary that = (TableSummary) o;
    return Objects.equals(identifier, that.identifier)
        && Objects.equals(approvedDescription, that.approvedDescription);
  }

  @Override
  public int hashCode() {
    return Objects.hash(identifier, approvedDescription);
  }
}
