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
package org.apache.gravitino.listener.api.event;

import com.google.common.collect.ImmutableMap;
import java.util.Map;
import org.apache.gravitino.annotation.DeveloperApi;
import org.apache.gravitino.json.PolicyAssociationSelectorSerde;
import org.apache.gravitino.policy.PolicyAssociationSelector;
import org.apache.gravitino.utils.NameIdentifierUtil;

/** Represents an event triggered when replacing the selector of a policy-tag association fails. */
@DeveloperApi
public final class ReplacePolicySelectorForTagFailureEvent extends TagFailureEvent {
  private final String metalake;
  private final String tagName;
  private final String policyName;
  private final PolicyAssociationSelector currentSelector;
  private final PolicyAssociationSelector requestedSelector;

  /**
   * Constructs an event triggered when replacing the selector of a policy-tag association fails.
   *
   * @param user The user who initiated the operation.
   * @param metalake The metalake containing the tag and policy.
   * @param tagName The tag name.
   * @param policyName The policy name.
   * @param currentSelector The selector the caller expects to replace.
   * @param requestedSelector The requested replacement selector.
   * @param exception The exception encountered during the operation.
   */
  public ReplacePolicySelectorForTagFailureEvent(
      String user,
      String metalake,
      String tagName,
      String policyName,
      PolicyAssociationSelector currentSelector,
      PolicyAssociationSelector requestedSelector,
      Exception exception) {
    super(user, NameIdentifierUtil.ofTag(metalake, tagName), exception);
    this.metalake = metalake;
    this.tagName = tagName;
    this.policyName = policyName;
    this.currentSelector = currentSelector;
    this.requestedSelector = requestedSelector;
  }

  /**
   * @return The metalake containing the tag and policy.
   */
  public String metalake() {
    return metalake;
  }

  /**
   * @return The tag name.
   */
  public String tagName() {
    return tagName;
  }

  /**
   * @return The policy name.
   */
  public String policyName() {
    return policyName;
  }

  /**
   * @return The selector the caller expects to replace.
   */
  public PolicyAssociationSelector currentSelector() {
    return currentSelector;
  }

  /**
   * @return The requested replacement selector.
   */
  public PolicyAssociationSelector requestedSelector() {
    return requestedSelector;
  }

  /** {@inheritDoc} */
  @Override
  protected Map<String, String> ownCustomInfo() {
    return ImmutableMap.of(
        "policyName",
        policyName,
        "currentSelector",
        PolicyAssociationSelectorSerde.serialize(currentSelector),
        "selector",
        PolicyAssociationSelectorSerde.serialize(requestedSelector));
  }

  @Override
  public OperationType operationType() {
    return OperationType.REPLACE_POLICY_SELECTOR_FOR_TAG;
  }
}
