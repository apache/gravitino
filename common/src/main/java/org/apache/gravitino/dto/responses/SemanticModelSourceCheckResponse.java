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
package org.apache.gravitino.dto.responses;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.base.Preconditions;
import lombok.EqualsAndHashCode;
import lombok.ToString;
import org.apache.gravitino.dto.semantic.SemanticModelSourceCheckDTO;

/** A response comparing a published Semantic Model's datasets with their current sources. */
@EqualsAndHashCode(callSuper = true)
@ToString
public class SemanticModelSourceCheckResponse extends BaseResponse {

  @JsonProperty("revision")
  private final int revision;

  @JsonProperty("datasets")
  private final SemanticModelSourceCheckDTO[] datasets;

  /** Default constructor for Jackson deserialization. */
  public SemanticModelSourceCheckResponse() {
    this(0, null);
  }

  /**
   * Creates a response.
   *
   * @param revision The published revision that was checked.
   * @param datasets The dataset results, in definition order.
   */
  public SemanticModelSourceCheckResponse(int revision, SemanticModelSourceCheckDTO[] datasets) {
    super(0);
    this.revision = revision;
    this.datasets = datasets;
  }

  /**
   * Returns the published revision that was checked.
   *
   * @return The revision number.
   */
  public int revision() {
    return revision;
  }

  /**
   * Returns the dataset results.
   *
   * @return The dataset results, in definition order.
   */
  public SemanticModelSourceCheckDTO[] datasets() {
    return datasets;
  }

  @Override
  public void validate() {
    super.validate();
    Preconditions.checkArgument(revision > 0, "revision must be positive");
    Preconditions.checkArgument(datasets != null, "datasets must not be null");
  }
}
