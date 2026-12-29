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
import org.apache.gravitino.dto.model.ModelDTO;
import org.apache.gravitino.exceptions.NoSuchTagException;
import org.apache.gravitino.exceptions.TagAlreadyAssociatedException;
import org.apache.gravitino.glossary.SupportsTerms;
import org.apache.gravitino.model.Model;
import org.apache.gravitino.policy.Policy;
import org.apache.gravitino.policy.PolicyList;
import org.apache.gravitino.policy.SupportsPolicies;
import org.apache.gravitino.secret.SupportsSecrets;
import org.apache.gravitino.tag.SupportsTags;
import org.apache.gravitino.tag.Tag;
import org.apache.gravitino.tag.TagList;
import org.apache.gravitino.tag.TagValue;

/** Represents a generic model. */
class GenericModel
    implements Model, SupportsTags, SupportsDomains, SupportsPolicies, SupportsSecrets {

  private final ModelDTO modelDTO;

  private final MetadataObjectDomainOperations objectDomainOperations;

  private final MetadataObjectTagOperations objectTagOperations;
  private final MetadataObjectTermOperations objectTermOperations;
  private final MetadataObjectPolicyOperations objectPolicyOperations;
  private final MetadataObjectSecretOperations objectSecretOperations;

  GenericModel(ModelDTO modelDTO, RESTClient restClient, Namespace modelNs) {
    this.modelDTO = modelDTO;
    List<String> modelFullName =
        Lists.newArrayList(modelNs.level(1), modelNs.level(2), modelDTO.name());
    MetadataObject modelObject = MetadataObjects.of(modelFullName, MetadataObject.Type.MODEL);
    this.objectTagOperations =
        new MetadataObjectTagOperations(modelNs.level(0), modelObject, restClient);
    this.objectTermOperations =
        new MetadataObjectTermOperations(modelNs.level(0), modelObject, restClient);
    this.objectDomainOperations =
        new MetadataObjectDomainOperations(modelNs.level(0), modelObject, restClient);
    this.objectPolicyOperations =
        new MetadataObjectPolicyOperations(modelNs.level(0), modelObject, restClient);
    this.objectSecretOperations =
        new MetadataObjectSecretOperations(modelNs.level(0), modelObject, restClient);
  }

  @Override
  public Audit auditInfo() {
    return modelDTO.auditInfo();
  }

  @Override
  public String name() {
    return modelDTO.name();
  }

  @Override
  public String comment() {
    return modelDTO.comment();
  }

  @Override
  public Map<String, String> properties() {
    return modelDTO.properties();
  }

  @Override
  public int latestVersion() {
    return modelDTO.latestVersion();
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
  public SupportsSecrets supportsSecrets() {
    return this;
  }

  @Override
  public Map<String, String> getSecrets() {
    return objectSecretOperations.getSecrets();
  }

  @Override
  public SupportsRoles supportsRoles() {
    throw new UnsupportedOperationException("Not supported yet.");
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof GenericModel)) {
      return false;
    }

    GenericModel that = (GenericModel) o;
    return modelDTO.equals(that.modelDTO);
  }

  @Override
  public int hashCode() {
    return modelDTO.hashCode();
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
  public String[] associateTags(String[] tagsToAdd, String[] tagsToRemove)
      throws TagAlreadyAssociatedException {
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
}
