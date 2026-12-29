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
import java.util.Collections;
import java.util.List;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.ToString;
import org.apache.gravitino.dto.semantic.DatasetSourceCheckDTO;

/** Response for a read-only Semantic Model source reference check. */
@Getter
@ToString(callSuper = true)
@EqualsAndHashCode(callSuper = true)
public class SemanticModelSourceCheckResponse extends BaseResponse {

  @JsonProperty("semanticModel")
  private final String semanticModel;

  @JsonProperty("revision")
  private final int revision;

  @JsonProperty("healthy")
  private final boolean healthy;

  @JsonProperty("datasets")
  private final List<DatasetSourceCheckDTO> datasets;

  /** Default constructor for Jackson deserialization. */
  public SemanticModelSourceCheckResponse() {
    super(0);
    this.semanticModel = null;
    this.revision = 0;
    this.healthy = false;
    this.datasets = Collections.emptyList();
  }

  /**
   * Creates a new {@link SemanticModelSourceCheckResponse}.
   *
   * @param semanticModel The Semantic Model name.
   * @param revision The checked published revision number.
   * @param healthy Whether all direct datasets matched their bound sources.
   * @param datasets Per-dataset check results.
   */
  public SemanticModelSourceCheckResponse(
      String semanticModel, int revision, boolean healthy, List<DatasetSourceCheckDTO> datasets) {
    super(0);
    this.semanticModel = semanticModel;
    this.revision = revision;
    this.healthy = healthy;
    this.datasets = datasets;
  }
}
