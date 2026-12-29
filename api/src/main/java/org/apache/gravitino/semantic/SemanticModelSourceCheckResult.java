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
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.annotation.Evolving;

/** Aggregated read-only source reference check result for a published Semantic Model. */
@Evolving
public final class SemanticModelSourceCheckResult {

  private final NameIdentifier semanticModel;
  private final int revision;
  private final List<DatasetSourceCheckResult> datasetResults;

  /**
   * Creates a new {@link SemanticModelSourceCheckResult}.
   *
   * @param semanticModel The Semantic Model identifier.
   * @param revision The published revision number checked.
   * @param datasetResults Per-dataset source reference check results.
   */
  public SemanticModelSourceCheckResult(
      NameIdentifier semanticModel, int revision, List<DatasetSourceCheckResult> datasetResults) {
    Preconditions.checkArgument(semanticModel != null, "semanticModel must not be null");
    Preconditions.checkArgument(datasetResults != null, "datasetResults must not be null");
    this.semanticModel = semanticModel;
    this.revision = revision;
    this.datasetResults = Collections.unmodifiableList(new ArrayList<>(datasetResults));
  }

  /**
   * Returns the Semantic Model identifier.
   *
   * @return The Semantic Model identifier.
   */
  public NameIdentifier semanticModel() {
    return semanticModel;
  }

  /**
   * Returns the checked published revision number.
   *
   * @return The revision number.
   */
  public int revision() {
    return revision;
  }

  /**
   * Returns {@code true} if every direct dataset in the published model matched its saved source
   * identity.
   *
   * @return {@code true} if all datasets are {@link SourceReferenceStatus#MATCHED}.
   */
  public boolean healthy() {
    return datasetResults.stream().allMatch(r -> r.status() == SourceReferenceStatus.MATCHED);
  }

  /**
   * Returns the per-dataset check results.
   *
   * @return An unmodifiable list of dataset check results.
   */
  public List<DatasetSourceCheckResult> datasetResults() {
    return datasetResults;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof SemanticModelSourceCheckResult)) {
      return false;
    }
    SemanticModelSourceCheckResult that = (SemanticModelSourceCheckResult) o;
    return revision == that.revision
        && Objects.equals(semanticModel, that.semanticModel)
        && Objects.equals(datasetResults, that.datasetResults);
  }

  @Override
  public int hashCode() {
    return Objects.hash(semanticModel, revision, datasetResults);
  }
}
