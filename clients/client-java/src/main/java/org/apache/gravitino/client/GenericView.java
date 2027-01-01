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
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.apache.gravitino.Audit;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.domain.Domain;
import org.apache.gravitino.domain.SupportsDomains;
import org.apache.gravitino.dto.rel.ViewDTO;
import org.apache.gravitino.exceptions.NoSuchTagException;
import org.apache.gravitino.exceptions.TagAlreadyAssociatedException;
import org.apache.gravitino.glossary.SupportsTerms;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Representation;
import org.apache.gravitino.rel.View;
import org.apache.gravitino.rel.expressions.Expression;
import org.apache.gravitino.rel.types.Type;
import org.apache.gravitino.secret.SupportsSecrets;
import org.apache.gravitino.semantic.SupportsSemanticModels;
import org.apache.gravitino.tag.SupportsTags;
import org.apache.gravitino.tag.Tag;
import org.apache.gravitino.tag.TagList;
import org.apache.gravitino.tag.TagValue;

/** Represents a generic view. */
class GenericView implements View, SupportsTags, SupportsDomains, SupportsSecrets {

  private final ViewDTO viewDTO;
  private final String metalake;
  private final MetadataObject viewObject;
  private final RESTClient restClient;

  private final MetadataObjectDomainOperations objectDomainOperations;

  private final MetadataObjectTagOperations objectTagOperations;
  private final MetadataObjectTermOperations objectTermOperations;
  private final MetadataObjectSemanticModelOperations objectSemanticModelOperations;
  private final MetadataObjectSecretOperations objectSecretOperations;

  GenericView(ViewDTO viewDTO, RESTClient restClient, Namespace viewNs) {
    this.viewDTO = viewDTO;
    this.metalake = viewNs.level(0);
    this.restClient = restClient;
    List<String> viewFullName =
        Lists.newArrayList(viewNs.level(1), viewNs.level(2), viewDTO.name());
    this.viewObject = MetadataObjects.of(viewFullName, MetadataObject.Type.VIEW);
    this.objectSemanticModelOperations =
        new MetadataObjectSemanticModelOperations(metalake, viewObject, restClient);
    this.objectTagOperations = new MetadataObjectTagOperations(metalake, viewObject, restClient);
    this.objectTermOperations = new MetadataObjectTermOperations(metalake, viewObject, restClient);
    this.objectDomainOperations =
        new MetadataObjectDomainOperations(metalake, viewObject, restClient);
    this.objectSecretOperations =
        new MetadataObjectSecretOperations(metalake, viewObject, restClient);
  }

  @Override
  public Audit auditInfo() {
    return viewDTO.auditInfo();
  }

  @Override
  public String name() {
    return viewDTO.name();
  }

  @Override
  public String comment() {
    return viewDTO.comment();
  }

  @Override
  public Column[] columns() {
    Column[] columns = viewDTO.columns();
    if (columns == null) {
      return new Column[0];
    }
    return Arrays.stream(columns)
        .map(c -> new ViewColumn(c, restClient, metalake, viewObject))
        .toArray(Column[]::new);
  }

  @Override
  public Representation[] representations() {
    return viewDTO.representations();
  }

  @Override
  public String defaultCatalog() {
    return viewDTO.defaultCatalog();
  }

  @Override
  public String defaultSchema() {
    return viewDTO.defaultSchema();
  }

  @Override
  public Map<String, String> properties() {
    return viewDTO.properties();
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
  public SupportsSemanticModels supportsSemanticModels() {
    return objectSemanticModelOperations;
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
  public String[] associateTags(String[] tagsToAdd, String[] tagsToRemove)
      throws TagAlreadyAssociatedException {
    return objectTagOperations.associateTags(tagsToAdd, tagsToRemove);
  }

  @Override
  public String[] associateTags(TagValue[] tagsToAdd, TagValue[] tagsToRemove) {
    return objectTagOperations.associateTags(tagsToAdd, tagsToRemove);
  }

  @Override
  public boolean equals(Object obj) {
    if (this == obj) {
      return true;
    }
    if (!(obj instanceof GenericView)) {
      return false;
    }

    GenericView that = (GenericView) obj;
    return viewDTO.equals(that.viewDTO);
  }

  @Override
  public int hashCode() {
    return viewDTO.hashCode();
  }

  @Override
  public String toString() {
    return "GenericView{" + "viewDTO=" + viewDTO.toString() + '}';
  }

  private static final class ViewColumn implements Column {
    private final Column internalColumn;
    private final RESTClient restClient;
    private final String metalake;
    private final MetadataObject viewObject;

    private ViewColumn(
        Column internalColumn, RESTClient restClient, String metalake, MetadataObject viewObject) {
      this.internalColumn = internalColumn;
      this.restClient = restClient;
      this.metalake = metalake;
      this.viewObject = viewObject;
    }

    @Override
    public String name() {
      return internalColumn.name();
    }

    @Override
    public Type dataType() {
      return internalColumn.dataType();
    }

    @Override
    public String comment() {
      return internalColumn.comment();
    }

    @Override
    public boolean nullable() {
      return internalColumn.nullable();
    }

    @Override
    public boolean autoIncrement() {
      return internalColumn.autoIncrement();
    }

    @Override
    public boolean generated() {
      return internalColumn.generated();
    }

    @Override
    public Expression defaultValue() {
      return internalColumn.defaultValue();
    }

    @Override
    public Expression initialDefaultValue() {
      return internalColumn.initialDefaultValue();
    }

    /** {@inheritDoc} */
    @Override
    public SupportsTerms supportsTerms() {
      return MetadataObjectTermOperations.forViewColumn(
          metalake, viewObject, internalColumn.name(), restClient);
    }

    @Override
    public boolean equals(Object obj) {
      if (this == obj) {
        return true;
      }
      if (!(obj instanceof ViewColumn)) {
        return false;
      }
      ViewColumn that = (ViewColumn) obj;
      return Objects.equals(internalColumn, that.internalColumn);
    }

    @Override
    public int hashCode() {
      return internalColumn.hashCode();
    }
  }
}
