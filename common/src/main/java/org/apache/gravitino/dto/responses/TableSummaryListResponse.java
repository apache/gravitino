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
import org.apache.gravitino.dto.discovery.TableSummaryDTO;

/** Response containing a list of discoverable approved table summaries. */
@Getter
@ToString(callSuper = true)
@EqualsAndHashCode(callSuper = true)
public class TableSummaryListResponse extends BaseResponse {

  @JsonProperty("tables")
  private final List<TableSummaryDTO> tables;

  /** Default constructor for Jackson deserialization. */
  public TableSummaryListResponse() {
    super(0);
    this.tables = Collections.emptyList();
  }

  /**
   * Creates a new {@link TableSummaryListResponse}.
   *
   * @param tables The list of approved table summaries.
   */
  public TableSummaryListResponse(List<TableSummaryDTO> tables) {
    super(0);
    this.tables = tables;
  }
}
