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

import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import javax.annotation.Nullable;
import org.apache.gravitino.Audit;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.domain.Domain;
import org.apache.gravitino.domain.SupportsDomains;
import org.apache.gravitino.glossary.SupportsMetricTerms;
import org.apache.gravitino.glossary.SupportsTerms;
import org.apache.gravitino.ontology.SupportsOntologyMappings;
import org.apache.gravitino.policy.Policy;
import org.apache.gravitino.policy.PolicyList;
import org.apache.gravitino.policy.SupportsPolicies;
import org.apache.gravitino.semantic.SemanticModel;
import org.apache.gravitino.semantic.SemanticModelDefinition;
import org.apache.gravitino.tag.SupportsTags;
import org.apache.gravitino.tag.Tag;
import org.apache.gravitino.tag.TagList;
import org.apache.gravitino.tag.TagValue;

/** An immutable client-side Semantic Model returned by the Gravitino REST API. */
class GenericSemanticModel
    implements SemanticModel, SupportsTags, SupportsDomains, SupportsPolicies {

  private final String name;
  private final SemanticModelDefinition definition;
  private final Map<String, String> properties;
  private final Audit audit;
  private final int revision;
  private final Status status;
  @Nullable private final String publishedBy;
  @Nullable private final Instant publishedAt;
  private final MetadataObjectDomainOperations objectDomainOperations;
  private final SupportsOntologyMappings mappingOperations;

  private final MetadataObjectTagOperations objectTagOperations;
  private final MetadataObjectTermOperations objectTermOperations;
  private final MetadataObjectMetricTermOperations objectMetricTermOperations;
  private final MetadataObjectPolicyOperations objectPolicyOperations;

  @Nullable private final String comment;

  GenericSemanticModel(
      SemanticModel semanticModel, RESTClient restClient, Namespace semanticModelNamespace) {
    this.name = semanticModel.name();
    this.mappingOperations =
        new OntologyMappingClientOperations(restClient, semanticModelNamespace, name);
    this.comment = semanticModel.comment();
    this.definition = semanticModel.definition();
    Map<String, String> sourceProperties = semanticModel.properties();
    this.properties =
        sourceProperties == null
            ? Collections.emptyMap()
            : Collections.unmodifiableMap(new LinkedHashMap<>(sourceProperties));
    this.audit = semanticModel.auditInfo();
    this.revision = semanticModel.revision();
    this.status = semanticModel.status();
    this.publishedBy = semanticModel.publishedBy();
    this.publishedAt = semanticModel.publishedAt();
    MetadataObject metadataObject =
        MetadataObjects.of(
            Arrays.asList(semanticModelNamespace.level(1), semanticModelNamespace.level(2), name),
            MetadataObject.Type.SEMANTIC_MODEL);
    this.objectTagOperations =
        new MetadataObjectTagOperations(
            semanticModelNamespace.level(0), metadataObject, restClient);
    this.objectTermOperations =
        new MetadataObjectTermOperations(
            semanticModelNamespace.level(0), metadataObject, restClient);
    this.objectMetricTermOperations =
        new MetadataObjectMetricTermOperations(
            semanticModelNamespace.level(0), metadataObject, restClient);
    this.objectDomainOperations =
        new MetadataObjectDomainOperations(
            semanticModelNamespace.level(0), metadataObject, restClient);
    this.objectPolicyOperations =
        new MetadataObjectPolicyOperations(
            semanticModelNamespace.level(0), metadataObject, restClient);
  }

  /** {@inheritDoc} */
  @Override
  public SupportsOntologyMappings supportsOntologyMappings() {
    return mappingOperations;
  }

  /** {@inheritDoc} */
  @Override
  public String name() {
    return name;
  }

  /** {@inheritDoc} */
  @Nullable
  @Override
  public String comment() {
    return comment;
  }

  /** {@inheritDoc} */
  @Override
  public SemanticModelDefinition definition() {
    return definition;
  }

  /** {@inheritDoc} */
  @Override
  public Map<String, String> properties() {
    return properties;
  }

  /** {@inheritDoc} */
  @Override
  public Audit auditInfo() {
    return audit;
  }

  @Override
  public int revision() {
    return revision;
  }

  @Override
  public Status status() {
    return status;
  }

  @Override
  @Nullable
  public String publishedBy() {
    return publishedBy;
  }

  @Override
  @Nullable
  public Instant publishedAt() {
    return publishedAt;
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

  /** {@inheritDoc} */
  @Override
  public SupportsTags supportsTags() {
    return this;
  }

  /** {@inheritDoc} */
  @Override
  public SupportsTerms supportsTerms() {
    return objectTermOperations;
  }

  /** {@inheritDoc} */
  @Override
  public SupportsMetricTerms supportsMetricTerms() {
    return objectMetricTermOperations;
  }

  /** {@inheritDoc} */
  @Override
  public SupportsPolicies supportsPolicies() {
    return this;
  }

  /** {@inheritDoc} */
  @Override
  public String[] listTags() {
    return objectTagOperations.listTags();
  }

  /** {@inheritDoc} */
  @Override
  public TagList<String> listTagsWithVisibility() {
    return objectTagOperations.listTagsWithVisibility();
  }

  /** {@inheritDoc} */
  @Override
  public Tag[] listTagsInfo() {
    return objectTagOperations.listTagsInfo();
  }

  /** {@inheritDoc} */
  @Override
  public TagList<Tag> listTagsInfoWithVisibility() {
    return objectTagOperations.listTagsInfoWithVisibility();
  }

  /** {@inheritDoc} */
  @Override
  public Tag getTag(String name) {
    return objectTagOperations.getTag(name);
  }

  /** {@inheritDoc} */
  @Override
  public String[] associateTags(String[] tagsToAdd, String[] tagsToRemove) {
    return objectTagOperations.associateTags(tagsToAdd, tagsToRemove);
  }

  /** {@inheritDoc} */
  @Override
  public String[] associateTags(TagValue[] tagsToAdd, TagValue[] tagsToRemove) {
    return objectTagOperations.associateTags(tagsToAdd, tagsToRemove);
  }

  /** {@inheritDoc} */
  @Override
  public String[] listPolicies() {
    return objectPolicyOperations.listPolicies();
  }

  /** {@inheritDoc} */
  @Override
  public PolicyList<String> listPoliciesWithVisibility() {
    return objectPolicyOperations.listPoliciesWithVisibility();
  }

  /** {@inheritDoc} */
  @Override
  public Policy[] listPolicyInfos() {
    return objectPolicyOperations.listPolicyInfos();
  }

  /** {@inheritDoc} */
  @Override
  public PolicyList<Policy> listPolicyInfosWithVisibility() {
    return objectPolicyOperations.listPolicyInfosWithVisibility();
  }

  /** {@inheritDoc} */
  @Override
  public boolean equals(Object other) {
    if (this == other) {
      return true;
    }
    if (!(other instanceof GenericSemanticModel)) {
      return false;
    }
    GenericSemanticModel that = (GenericSemanticModel) other;
    return name.equals(that.name)
        && Objects.equals(comment, that.comment)
        && definition.equals(that.definition)
        && properties.equals(that.properties)
        && audit.equals(that.audit)
        && revision == that.revision
        && status == that.status
        && Objects.equals(publishedBy, that.publishedBy)
        && Objects.equals(publishedAt, that.publishedAt);
  }

  /** {@inheritDoc} */
  @Override
  public int hashCode() {
    return Objects.hash(
        name, comment, definition, properties, audit, revision, status, publishedBy, publishedAt);
  }

  /** {@inheritDoc} */
  @Override
  public String toString() {
    return "GenericSemanticModel{"
        + "name='"
        + name
        + '\''
        + ", comment='"
        + comment
        + '\''
        + ", definition="
        + definition
        + ", properties="
        + properties
        + ", audit="
        + audit
        + '}';
  }
}
