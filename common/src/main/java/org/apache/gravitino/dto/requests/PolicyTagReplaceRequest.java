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
package org.apache.gravitino.dto.requests;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.base.Preconditions;
import javax.annotation.Nullable;
import lombok.EqualsAndHashCode;
import lombok.ToString;
import org.apache.gravitino.dto.policy.PolicyAssociationSelectorDTO;
import org.apache.gravitino.policy.PolicyAssociationSelector;
import org.apache.gravitino.rest.RESTRequest;

/** Request to replace the selector of one policy-to-tag association. */
@ToString
@EqualsAndHashCode
public class PolicyTagReplaceRequest implements RESTRequest {

  @JsonProperty("currentSelector")
  @Nullable
  private PolicyAssociationSelectorDTO currentSelector;

  @JsonProperty("selector")
  @Nullable
  private PolicyAssociationSelectorDTO selector;

  /** Creates an empty request for Jackson deserialization. */
  public PolicyTagReplaceRequest() {}

  /**
   * Creates a request.
   *
   * @param currentSelector The selector the caller expects to replace.
   * @param selector The replacement selector.
   */
  public PolicyTagReplaceRequest(
      PolicyAssociationSelectorDTO currentSelector, PolicyAssociationSelectorDTO selector) {
    this.currentSelector = currentSelector;
    this.selector = selector;
  }

  /**
   * @return The selector the caller expects to replace.
   */
  public PolicyAssociationSelector currentSelector() {
    Preconditions.checkArgument(currentSelector != null, "currentSelector must not be null");
    return currentSelector.toSelector();
  }

  /**
   * @return The replacement selector.
   */
  public PolicyAssociationSelector selector() {
    Preconditions.checkArgument(selector != null, "selector must not be null");
    return selector.toSelector();
  }

  @Override
  public void validate() throws IllegalArgumentException {
    Preconditions.checkArgument(currentSelector != null, "currentSelector must not be null");
    Preconditions.checkArgument(selector != null, "selector must not be null");
    // The current selector is only compared against the stored one, which may predate the stricter
    // write rules, so only the replacement is validated for writing.
    currentSelector.toSelector();
    selector.validateForWrite();
  }
}
