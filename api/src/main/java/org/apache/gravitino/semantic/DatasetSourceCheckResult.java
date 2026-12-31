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
package org.apache.gravitino.semantic;

import com.google.common.base.Preconditions;
import java.util.Objects;
import java.util.Optional;
import javax.annotation.Nullable;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.annotation.Evolving;

/** Read-only source reference check result for a single dataset in a published Semantic Model. */
@Evolving
public final class DatasetSourceCheckResult {

  private final String datasetName;
  private final NameIdentifier declaredSource;
  @Nullable private final MetadataObject.Type sourceType;
  private final SourceReferenceStatus status;
  @Nullable private final NameIdentifier currentResolvedName;
  private final String message;

  /**
   * Creates a new {@link DatasetSourceCheckResult}.
   *
   * @param datasetName The dataset name in the Semantic Model.
   * @param declaredSource The source identifier declared in the dataset definition.
   * @param sourceType The saved source type ({@code TABLE} or {@code VIEW}), if known.
   * @param status The source reference check status.
   * @param currentResolvedName The current resolved identifier if renamed and visible to caller.
   * @param message Human-readable explanation of the check outcome.
   */
  public DatasetSourceCheckResult(
      String datasetName,
      NameIdentifier declaredSource,
      @Nullable MetadataObject.Type sourceType,
      SourceReferenceStatus status,
      @Nullable NameIdentifier currentResolvedName,
      String message) {
    Preconditions.checkArgument(datasetName != null, "datasetName must not be null");
    Preconditions.checkArgument(declaredSource != null, "declaredSource must not be null");
    Preconditions.checkArgument(status != null, "status must not be null");
    Preconditions.checkArgument(message != null, "message must not be null");
    this.datasetName = datasetName;
    this.declaredSource = declaredSource;
    this.sourceType = sourceType;
    this.status = status;
    this.currentResolvedName = currentResolvedName;
    this.message = message;
  }

  /**
   * Returns the dataset name.
   *
   * @return The dataset name.
   */
  public String datasetName() {
    return datasetName;
  }

  /**
   * Returns the declared source identifier from the Semantic Model definition.
   *
   * @return The declared source identifier.
   */
  public NameIdentifier declaredSource() {
    return declaredSource;
  }

  /**
   * Returns the source metadata object type if known.
   *
   * @return The source type.
   */
  public Optional<MetadataObject.Type> sourceType() {
    return Optional.ofNullable(sourceType);
  }

  /**
   * Returns the reference check status.
   *
   * @return The status.
   */
  public SourceReferenceStatus status() {
    return status;
  }

  /**
   * Returns the current resolved name when the source was renamed and is visible to the caller.
   *
   * @return The current resolved name, if applicable and visible.
   */
  public Optional<NameIdentifier> currentResolvedName() {
    return Optional.ofNullable(currentResolvedName);
  }

  /**
   * Returns a human-readable explanation of the check result.
   *
   * @return The message.
   */
  public String message() {
    return message;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof DatasetSourceCheckResult)) {
      return false;
    }
    DatasetSourceCheckResult that = (DatasetSourceCheckResult) o;
    return Objects.equals(datasetName, that.datasetName)
        && Objects.equals(declaredSource, that.declaredSource)
        && sourceType == that.sourceType
        && status == that.status
        && Objects.equals(currentResolvedName, that.currentResolvedName)
        && Objects.equals(message, that.message);
  }

  @Override
  public int hashCode() {
    return Objects.hash(
        datasetName, declaredSource, sourceType, status, currentResolvedName, message);
  }
}
