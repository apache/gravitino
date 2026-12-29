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
package org.apache.gravitino.dto.classification;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.time.Instant;
import javax.annotation.Nullable;
import lombok.AllArgsConstructor;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import org.apache.gravitino.classification.FindingStatus;

/** DTO representing a reviewable sensitive column tag finding inferred from Spark lineage. */
@Getter
@EqualsAndHashCode
@NoArgsConstructor
@AllArgsConstructor
public class ColumnTagFindingDTO {

  @JsonProperty("findingId")
  private String findingId;

  @JsonProperty("sourceTable")
  private String sourceTable;

  @JsonProperty("sourceColumn")
  private String sourceColumn;

  @JsonProperty("destinationTable")
  private String destinationTable;

  @JsonProperty("destinationColumn")
  private String destinationColumn;

  @JsonProperty("suggestedTag")
  private String suggestedTag;

  @JsonProperty("runId")
  private String runId;

  @JsonProperty("eventTime")
  private Instant eventTime;

  @JsonProperty("status")
  private FindingStatus status;

  @Nullable
  @JsonInclude(JsonInclude.Include.NON_NULL)
  @JsonProperty("reviewedBy")
  private String reviewedBy;

  @Nullable
  @JsonInclude(JsonInclude.Include.NON_NULL)
  @JsonProperty("reviewedAt")
  private Instant reviewedAt;
}
