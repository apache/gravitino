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
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.ToString;
import org.apache.gravitino.dto.classification.ColumnTagFindingDTO;

/** Response containing a single column tag finding. */
@Getter
@ToString(callSuper = true)
@EqualsAndHashCode(callSuper = true)
public class ColumnTagFindingResponse extends BaseResponse {

  @JsonProperty("finding")
  private final ColumnTagFindingDTO finding;

  /** Default constructor for Jackson deserialization. */
  public ColumnTagFindingResponse() {
    super(0);
    this.finding = null;
  }

  /**
   * Creates a new {@link ColumnTagFindingResponse}.
   *
   * @param finding The column tag finding.
   */
  public ColumnTagFindingResponse(ColumnTagFindingDTO finding) {
    super(0);
    this.finding = finding;
  }
}
