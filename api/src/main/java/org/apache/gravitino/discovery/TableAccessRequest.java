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
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import javax.annotation.Nullable;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.annotation.Evolving;

/**
 * Routed access-request destination and missing-privilege explanation for a discoverable table.
 * Routing never grants access or overrides a {@code DENY}.
 */
@Evolving
public final class TableAccessRequest {

  private final NameIdentifier tableIdentifier;
  private final String requestedAction;
  @Nullable private final String approvalUrl;
  private final List<String> missingPrivileges;
  private final String message;

  /**
   * Creates a new {@link TableAccessRequest}.
   *
   * @param tableIdentifier The qualified table identifier.
   * @param requestedAction The requested action (for example, {@code SELECT_TABLE}).
   * @param approvalUrl The sanitized approval destination URL, or {@code null} if unconfigured.
   * @param missingPrivileges List of missing privilege names along the access path.
   * @param message Human-readable routing or configuration message.
   */
  public TableAccessRequest(
      NameIdentifier tableIdentifier,
      String requestedAction,
      @Nullable String approvalUrl,
      List<String> missingPrivileges,
      String message) {
    Preconditions.checkArgument(tableIdentifier != null, "tableIdentifier must not be null");
    Preconditions.checkArgument(requestedAction != null, "requestedAction must not be null");
    Preconditions.checkArgument(missingPrivileges != null, "missingPrivileges must not be null");
    Preconditions.checkArgument(message != null, "message must not be null");
    this.tableIdentifier = tableIdentifier;
    this.requestedAction = requestedAction;
    this.approvalUrl = approvalUrl;
    this.missingPrivileges = Collections.unmodifiableList(new ArrayList<>(missingPrivileges));
    this.message = message;
  }

  /**
   * Returns the qualified table identifier.
   *
   * @return The table identifier.
   */
  public NameIdentifier tableIdentifier() {
    return tableIdentifier;
  }

  /**
   * Returns the requested action.
   *
   * @return The requested action.
   */
  public String requestedAction() {
    return requestedAction;
  }

  /**
   * Returns whether an approval destination URL is configured.
   *
   * @return {@code true} if an approval URL is available.
   */
  public boolean destinationConfigured() {
    return approvalUrl != null;
  }

  /**
   * Returns the sanitized approval destination URL, if configured.
   *
   * @return An optional containing the approval URL.
   */
  public Optional<String> approvalUrl() {
    return Optional.ofNullable(approvalUrl);
  }

  /**
   * Returns the list of missing privileges explaining why the caller currently lacks access.
   *
   * @return Unmodifiable list of missing privilege names.
   */
  public List<String> missingPrivileges() {
    return missingPrivileges;
  }

  /**
   * Returns a human-readable message describing the routing outcome.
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
    if (!(o instanceof TableAccessRequest)) {
      return false;
    }
    TableAccessRequest that = (TableAccessRequest) o;
    return Objects.equals(tableIdentifier, that.tableIdentifier)
        && Objects.equals(requestedAction, that.requestedAction)
        && Objects.equals(approvalUrl, that.approvalUrl)
        && Objects.equals(missingPrivileges, that.missingPrivileges)
        && Objects.equals(message, that.message);
  }

  @Override
  public int hashCode() {
    return Objects.hash(tableIdentifier, requestedAction, approvalUrl, missingPrivileges, message);
  }
}
