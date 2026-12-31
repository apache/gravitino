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
import java.util.Collections;
import java.util.List;
import javax.annotation.Nullable;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.ToString;

/** Response for routing a table access request to an administrator-configured approval system. */
@Getter
@ToString(callSuper = true)
@EqualsAndHashCode(callSuper = true)
public class TableAccessRequestResponse extends BaseResponse {

  @JsonProperty("tableIdentifier")
  private final String tableIdentifier;

  @JsonProperty("requestedAction")
  private final String requestedAction;

  @JsonProperty("destinationConfigured")
  private final boolean destinationConfigured;

  @Nullable
  @JsonInclude(JsonInclude.Include.NON_NULL)
  @JsonProperty("approvalUrl")
  private final String approvalUrl;

  @JsonProperty("missingPrivileges")
  private final List<String> missingPrivileges;

  @JsonProperty("message")
  private final String message;

  /** Default constructor for Jackson deserialization. */
  public TableAccessRequestResponse() {
    super(0);
    this.tableIdentifier = null;
    this.requestedAction = null;
    this.destinationConfigured = false;
    this.approvalUrl = null;
    this.missingPrivileges = Collections.emptyList();
    this.message = null;
  }

  /**
   * Creates a new {@link TableAccessRequestResponse}.
   *
   * @param tableIdentifier The qualified table identifier.
   * @param requestedAction The requested action.
   * @param destinationConfigured Whether an approval destination is configured.
   * @param approvalUrl The sanitized approval URL, if configured.
   * @param missingPrivileges Missing privileges along the access path.
   * @param message Human-readable status message.
   */
  public TableAccessRequestResponse(
      String tableIdentifier,
      String requestedAction,
      boolean destinationConfigured,
      @Nullable String approvalUrl,
      List<String> missingPrivileges,
      String message) {
    super(0);
    this.tableIdentifier = tableIdentifier;
    this.requestedAction = requestedAction;
    this.destinationConfigured = destinationConfigured;
    this.approvalUrl = approvalUrl;
    this.missingPrivileges = missingPrivileges;
    this.message = message;
  }
}
