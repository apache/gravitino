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
package org.apache.gravitino.policy;

import com.google.common.base.Preconditions;
import javax.annotation.Nullable;
import org.apache.gravitino.MetadataObject;

/** A change to policy or tag bindings that is previewed but never saved. */
public final class ProposedChange {

  /** The kinds of change that can be previewed. */
  public enum Type {
    /** Associate a policy with a tag. */
    ADD_POLICY_TO_TAG,
    /** Remove a policy from a tag. */
    REMOVE_POLICY_FROM_TAG,
    /** Enable a policy. */
    ENABLE_POLICY,
    /** Disable a policy. */
    DISABLE_POLICY,
    /** Assign a tag to a metadata object. */
    ASSIGN_TAG,
    /** Remove a tag, or one of its values, from a metadata object. */
    REMOVE_TAG
  }

  private final Type type;
  private final String policy;
  private final String tag;
  private final String value;
  private final PolicyAssociationSelector selector;
  private final MetadataObject object;

  private ProposedChange(
      Type type,
      @Nullable String policy,
      @Nullable String tag,
      @Nullable String value,
      @Nullable PolicyAssociationSelector selector,
      @Nullable MetadataObject object) {
    this.type = type;
    this.policy = policy;
    this.tag = tag;
    this.value = value;
    this.selector = selector;
    this.object = object;
  }

  /**
   * Creates a proposed change, checking that it has the fields its type needs.
   *
   * @param type the kind of change
   * @param policy the policy name, for policy changes
   * @param tag the tag name, for tag and association changes
   * @param value the assignment value, optional for tag assignment changes
   * @param selector the association selector, or null to select all values
   * @param object the object, for tag assignment changes
   * @return the change
   */
  public static ProposedChange of(
      Type type,
      @Nullable String policy,
      @Nullable String tag,
      @Nullable String value,
      @Nullable PolicyAssociationSelector selector,
      @Nullable MetadataObject object) {
    Preconditions.checkArgument(type != null, "Change type is required");
    boolean association = type == Type.ADD_POLICY_TO_TAG || type == Type.REMOVE_POLICY_FROM_TAG;
    boolean assignment = type == Type.ASSIGN_TAG || type == Type.REMOVE_TAG;
    Preconditions.checkArgument(
        assignment || isPresent(policy), "A policy is required for %s", type);
    Preconditions.checkArgument(
        !(association || assignment) || isPresent(tag), "A tag is required for %s", type);
    Preconditions.checkArgument(
        !assignment || object != null, "An object is required for %s", type);
    return new ProposedChange(type, policy, tag, value, selector, object);
  }

  private static boolean isPresent(@Nullable String name) {
    return name != null && !name.trim().isEmpty();
  }

  /**
   * @return the kind of change
   */
  public Type type() {
    return type;
  }

  /**
   * @return the policy name, or null for tag assignment changes
   */
  @Nullable
  public String policy() {
    return policy;
  }

  /**
   * @return the tag name, or null for policy state changes
   */
  @Nullable
  public String tag() {
    return tag;
  }

  /**
   * @return the assignment value, or null
   */
  @Nullable
  public String value() {
    return value;
  }

  /**
   * @return the association selector
   */
  public PolicyAssociationSelector selector() {
    return selector == null ? AllValuesSelector.get() : selector;
  }

  /**
   * @return the object of a tag assignment change, or null
   */
  @Nullable
  public MetadataObject object() {
    return object;
  }
}
