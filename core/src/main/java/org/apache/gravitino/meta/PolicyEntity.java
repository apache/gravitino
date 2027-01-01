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
package org.apache.gravitino.meta;

import com.google.common.base.Preconditions;
import com.google.common.collect.Maps;
import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import javax.annotation.Nullable;
import lombok.ToString;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.Audit;
import org.apache.gravitino.Auditable;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityFieldLimits;
import org.apache.gravitino.Field;
import org.apache.gravitino.HasIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.policy.Policy;
import org.apache.gravitino.policy.PolicyContent;
import org.apache.gravitino.policy.PolicyContents;

@ToString
public class PolicyEntity implements Entity, Auditable, HasIdentifier {

  public static final Field ID =
      Field.required("id", Long.class, "The unique id of the policy entity.");
  public static final Field NAME =
      Field.required("name", "The name of the policy entity.", EntityFieldLimits.MAX_NAME_LENGTH);
  public static final Field POLICY_TYPE =
      Field.required("policyType", Policy.BuiltInType.class, "The type of the policy entity.");
  public static final Field COMMENT =
      Field.optional("comment", String.class, "The comment of the policy entity.");
  public static final Field ENABLED =
      Field.required("enabled", Boolean.class, "The policy entity is enabled.");
  public static final Field CONTENT =
      Field.required("content", PolicyContent.class, "The content of the policy entity.");
  public static final Field AUDIT_INFO =
      Field.required("audit_info", AuditInfo.class, "The audit details of the policy entity.");

  public static Builder builder() {
    return new Builder();
  }

  private Long id;
  private String name;
  private Namespace namespace;
  private Policy.BuiltInType policyType;
  private String comment;
  private boolean enabled;
  private PolicyContent content;
  @Nullable private Boolean inherited;
  private AuditInfo auditInfo;

  private PolicyEntity() {}

  @Override
  public Map<Field, Object> fields() {
    Map<Field, Object> fields = Maps.newHashMap();
    fields.put(ID, id);
    fields.put(NAME, name);
    fields.put(POLICY_TYPE, policyType);
    fields.put(COMMENT, comment);
    fields.put(ENABLED, enabled);
    fields.put(CONTENT, content);
    fields.put(AUDIT_INFO, auditInfo);

    return Collections.unmodifiableMap(fields);
  }

  @Override
  public Long id() {
    return id;
  }

  @Override
  public String name() {
    return name;
  }

  @Override
  public Namespace namespace() {
    return namespace;
  }

  @Override
  public EntityType type() {
    return EntityType.POLICY;
  }

  @Override
  public Audit auditInfo() {
    return auditInfo;
  }

  public Policy.BuiltInType policyType() {
    return policyType;
  }

  public String comment() {
    return comment;
  }

  public boolean enabled() {
    return enabled;
  }

  public PolicyContent content() {
    return content;
  }

  public Optional<Boolean> inherited() {
    return Optional.ofNullable(inherited);
  }

  /**
   * Returns a copy of this policy entity with the given inheritance context.
   *
   * <p>The inheritance context records whether the policy was selected only from ancestor metadata
   * objects, either by an inherited tag assignment or a legacy direct policy association. It is not
   * part of the policy definition fields.
   *
   * @param inherited Whether the policy was selected only from ancestor metadata objects.
   * @return The copied policy entity with the inheritance context.
   */
  public PolicyEntity copyWithInherited(boolean inherited) {
    PolicyEntity copy =
        PolicyEntity.builder()
            .withId(id)
            .withName(name)
            .withNamespace(namespace)
            .withPolicyType(policyType)
            .withComment(comment)
            .withEnabled(enabled)
            .withContent(content)
            .withAuditInfo(auditInfo)
            .build();
    copy.inherited = inherited;
    return copy;
  }

  /**
   * Returns a copy of this policy with another enabled state, without re-validating stored content.
   *
   * @param enabled the enabled state of the copy
   * @return the copied policy
   */
  public PolicyEntity copyWithEnabled(boolean enabled) {
    return PolicyEntity.builder()
        .withId(id)
        .withName(name)
        .withNamespace(namespace)
        .withPolicyType(policyType)
        .withComment(comment)
        .withEnabled(enabled)
        .withContent(content)
        .withAuditInfo(auditInfo)
        .buildSkippingContentValidation();
  }

  @Override
  public void validate() throws IllegalArgumentException {
    Entity.super.validate();
    validatePolicy(true /* validateContent */);
  }

  /**
   * Validates policy metadata and type/content class matching without calling {@link
   * PolicyContent#validate()}. Used when renaming, commenting, or enabling a policy whose stored
   * content may predate stricter content checks.
   */
  public void validateExceptContent() throws IllegalArgumentException {
    Entity.super.validate();
    validatePolicy(false /* validateContent */);
  }

  @Override
  public boolean equals(Object o) {
    if (!(o instanceof PolicyEntity)) return false;
    PolicyEntity that = (PolicyEntity) o;
    return enabled == that.enabled
        && Objects.equals(id, that.id)
        && Objects.equals(name, that.name)
        && Objects.equals(namespace, that.namespace)
        && Objects.equals(policyType, that.policyType)
        && Objects.equals(comment, that.comment)
        && Objects.equals(content, that.content)
        && Objects.equals(auditInfo, that.auditInfo);
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, name, namespace, policyType, comment, enabled, content, auditInfo);
  }

  private void validatePolicy(boolean validateContent) {
    Preconditions.checkArgument(StringUtils.isNotBlank(name()), "Policy name cannot be blank");

    Preconditions.checkArgument(content() != null, "Policy content cannot be null");

    Preconditions.checkArgument(
        policyType != Policy.BuiltInType.CUSTOM
            || content() instanceof PolicyContents.CustomContent,
        "Expected CustomContent for custom policy type, but got %s",
        content().getClass().getName());
    Preconditions.checkArgument(
        policyType == Policy.BuiltInType.CUSTOM || policyType.contentClass().isInstance(content()),
        "Expected %s for policy type %s, but got %s",
        policyType.contentClass().getSimpleName(),
        policyType.name(),
        content().getClass().getName());
    if (validateContent) {
      content().validate();
    }
  }

  public static class Builder {
    private Long id;
    private String name;
    private Namespace namespace;
    private Policy.BuiltInType policyType;
    private String comment;
    private boolean enabled = true;
    private PolicyContent content;
    private AuditInfo auditInfo;

    public Builder withId(Long id) {
      this.id = id;
      return this;
    }

    public Builder withName(String name) {
      this.name = name;
      return this;
    }

    public Builder withNamespace(Namespace namespace) {
      this.namespace = namespace;
      return this;
    }

    public Builder withPolicyType(Policy.BuiltInType policyType) {
      this.policyType = policyType;
      return this;
    }

    public Builder withComment(String comment) {
      this.comment = comment;
      return this;
    }

    public Builder withEnabled(boolean enabled) {
      this.enabled = enabled;
      return this;
    }

    public Builder withContent(PolicyContent content) {
      this.content = content;
      return this;
    }

    public Builder withAuditInfo(AuditInfo auditInfo) {
      this.auditInfo = auditInfo;
      return this;
    }

    public PolicyEntity build() {
      PolicyEntity policyEntity = newEntity();
      policyEntity.validate();
      return policyEntity;
    }

    /**
     * Builds a policy entity without invoking {@link PolicyContent#validate()}. Prefer {@link
     * #build()} for create and content-update paths.
     *
     * @return policy entity with metadata validated only
     */
    public PolicyEntity buildSkippingContentValidation() {
      PolicyEntity policyEntity = newEntity();
      policyEntity.validateExceptContent();
      return policyEntity;
    }

    private PolicyEntity newEntity() {
      PolicyEntity policyEntity = new PolicyEntity();
      policyEntity.id = id;
      policyEntity.name = name;
      policyEntity.namespace = namespace;
      policyEntity.policyType = policyType;
      policyEntity.comment = comment;
      policyEntity.enabled = enabled;
      policyEntity.content = content;
      policyEntity.auditInfo = auditInfo;
      return policyEntity;
    }
  }
}
