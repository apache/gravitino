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

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.base.Preconditions;
import javax.annotation.Nullable;
import lombok.AllArgsConstructor;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;

/** Response of a policy impact preview. */
@Getter
@ToString
@EqualsAndHashCode(callSuper = true)
public class PolicyPreviewResponse extends BaseResponse {

  @JsonProperty("impacts")
  private final Impact[] impacts;

  @JsonProperty("hasInaccessiblePolicies")
  private final boolean hasInaccessiblePolicies;

  /**
   * Creates a response.
   *
   * @param impacts the tables and columns with restrictions
   * @param hasInaccessiblePolicies whether policies the caller cannot view were left out
   */
  public PolicyPreviewResponse(Impact[] impacts, boolean hasInaccessiblePolicies) {
    this.impacts = impacts;
    this.hasInaccessiblePolicies = hasInaccessiblePolicies;
  }

  private PolicyPreviewResponse() {
    this(null, false);
  }

  @Override
  public void validate() throws IllegalArgumentException {
    super.validate();
    Preconditions.checkArgument(impacts != null, "impacts must not be null");
  }

  /** The restrictions on a table or column now and after the change. */
  @Getter
  @ToString
  @EqualsAndHashCode
  @AllArgsConstructor
  @NoArgsConstructor(force = true)
  public static class Impact {
    @JsonProperty("table")
    private final String table;

    @JsonProperty("column")
    @JsonInclude(JsonInclude.Include.NON_NULL)
    @Nullable
    private final String column;

    @JsonProperty("changed")
    private final boolean changed;

    @JsonProperty("current")
    private final Match[] current;

    @JsonProperty("proposed")
    private final Match[] proposed;

    @JsonProperty("problems")
    private final Problem[] problems;
  }

  /** A policy that applies to a target. */
  @Getter
  @ToString
  @EqualsAndHashCode
  @AllArgsConstructor
  @NoArgsConstructor(force = true)
  public static class Match {
    @JsonProperty("policy")
    private final String policy;

    @JsonProperty("inherited")
    private final boolean inherited;
  }

  /** Why restrictions on a target would fail. */
  @Getter
  @ToString
  @EqualsAndHashCode
  @AllArgsConstructor
  @NoArgsConstructor(force = true)
  public static class Problem {
    @JsonProperty("type")
    private final String type;

    @JsonProperty("policies")
    private final String[] policies;

    @JsonProperty("parameter")
    @JsonInclude(JsonInclude.Include.NON_NULL)
    @Nullable
    private final String parameter;
  }
}
