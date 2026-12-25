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
package org.apache.gravitino.client;

import com.google.common.collect.Lists;
import java.util.List;
import java.util.Map;
import org.apache.gravitino.Audit;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.authorization.SupportsRoles;
import org.apache.gravitino.domain.Domain;
import org.apache.gravitino.domain.SupportsDomains;
import org.apache.gravitino.dto.messaging.TopicDTO;
import org.apache.gravitino.exceptions.NoSuchTagException;
import org.apache.gravitino.glossary.SupportsTerms;
import org.apache.gravitino.messaging.Topic;
import org.apache.gravitino.policy.Policy;
import org.apache.gravitino.policy.PolicyList;
import org.apache.gravitino.policy.SupportsPolicies;
import org.apache.gravitino.secret.SupportsSecrets;
import org.apache.gravitino.tag.SupportsTags;
import org.apache.gravitino.tag.Tag;
import org.apache.gravitino.tag.TagList;
import org.apache.gravitino.tag.TagValue;

/** Represents a generic topic. */
class GenericTopic
    implements Topic,
        SupportsTags,
        SupportsDomains,
        SupportsRoles,
        SupportsPolicies,
        SupportsSecrets {

  private final TopicDTO topicDTO;

  private final MetadataObjectDomainOperations objectDomainOperations;

  private final MetadataObjectTagOperations objectTagOperations;
  private final MetadataObjectTermOperations objectTermOperations;
  private final MetadataObjectRoleOperations objectRoleOperations;
  private final MetadataObjectPolicyOperations objectPolicyOperations;
  private final MetadataObjectSecretOperations objectSecretOperations;

  GenericTopic(TopicDTO topicDTO, RESTClient restClient, Namespace topicNs) {
    this.topicDTO = topicDTO;
    List<String> topicFullName =
        Lists.newArrayList(topicNs.level(1), topicNs.level(2), topicDTO.name());
    MetadataObject topicObject = MetadataObjects.of(topicFullName, MetadataObject.Type.TOPIC);
    this.objectTagOperations =
        new MetadataObjectTagOperations(topicNs.level(0), topicObject, restClient);
    this.objectTermOperations =
        new MetadataObjectTermOperations(topicNs.level(0), topicObject, restClient);
    this.objectDomainOperations =
        new MetadataObjectDomainOperations(topicNs.level(0), topicObject, restClient);
    this.objectRoleOperations =
        new MetadataObjectRoleOperations(topicNs.level(0), topicObject, restClient);
    this.objectPolicyOperations =
        new MetadataObjectPolicyOperations(topicNs.level(0), topicObject, restClient);
    this.objectSecretOperations =
        new MetadataObjectSecretOperations(topicNs.level(0), topicObject, restClient);
  }

  @Override
  public Audit auditInfo() {
    return topicDTO.auditInfo();
  }

  @Override
  public String name() {
    return topicDTO.name();
  }

  @Override
  public String comment() {
    return topicDTO.comment();
  }

  @Override
  public Map<String, String> properties() {
    return topicDTO.properties();
  }

  /** {@inheritDoc} */
  @Override
  public SupportsDomains supportsDomains() {
    return this;
  }

  /** {@inheritDoc} */
  @Override
  public String[] listDomains() {
    return objectDomainOperations.listDomains();
  }

  /** {@inheritDoc} */
  @Override
  public Domain[] listDomainsInfo() {
    return objectDomainOperations.listDomainsInfo();
  }

  @Override
  public SupportsTags supportsTags() {
    return this;
  }

  /** {@inheritDoc} */
  @Override
  public SupportsTerms supportsTerms() {
    return objectTermOperations;
  }

  @Override
  public SupportsPolicies supportsPolicies() {
    return this;
  }

  @Override
  public SupportsRoles supportsRoles() {
    return this;
  }

  @Override
  public SupportsSecrets supportsSecrets() {
    return this;
  }

  @Override
  public Map<String, String> getSecrets() {
    return objectSecretOperations.getSecrets();
  }

  @Override
  public String[] listTags() {
    return objectTagOperations.listTags();
  }

  @Override
  public TagList<String> listTagsWithVisibility() {
    return objectTagOperations.listTagsWithVisibility();
  }

  @Override
  public Tag[] listTagsInfo() {
    return objectTagOperations.listTagsInfo();
  }

  @Override
  public TagList<Tag> listTagsInfoWithVisibility() {
    return objectTagOperations.listTagsInfoWithVisibility();
  }

  @Override
  public Tag getTag(String name) throws NoSuchTagException {
    return objectTagOperations.getTag(name);
  }

  @Override
  public String[] associateTags(String[] tagsToAdd, String[] tagsToRemove) {
    return objectTagOperations.associateTags(tagsToAdd, tagsToRemove);
  }

  @Override
  public String[] associateTags(TagValue[] tagsToAdd, TagValue[] tagsToRemove) {
    return objectTagOperations.associateTags(tagsToAdd, tagsToRemove);
  }

  @Override
  public String[] listPolicies() {
    return objectPolicyOperations.listPolicies();
  }

  @Override
  public PolicyList<String> listPoliciesWithVisibility() {
    return objectPolicyOperations.listPoliciesWithVisibility();
  }

  @Override
  public Policy[] listPolicyInfos() {
    return objectPolicyOperations.listPolicyInfos();
  }

  @Override
  public PolicyList<Policy> listPolicyInfosWithVisibility() {
    return objectPolicyOperations.listPolicyInfosWithVisibility();
  }

  @Override
  public String[] listBindingRoleNames() {
    return objectRoleOperations.listBindingRoleNames();
  }

  @Override
  public boolean equals(Object obj) {
    if (this == obj) {
      return true;
    }
    if (!(obj instanceof GenericTopic)) {
      return false;
    }

    GenericTopic that = (GenericTopic) obj;
    return topicDTO.equals(that.topicDTO);
  }

  @Override
  public int hashCode() {
    return topicDTO.hashCode();
  }

  @Override
  public String toString() {
    return "GenericTopic{" + "topicDTO=" + topicDTO.toString() + '}';
  }
}
