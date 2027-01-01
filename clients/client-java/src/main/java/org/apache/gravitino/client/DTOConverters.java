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

import static org.apache.gravitino.dto.util.DTOConverters.toDTO;
import static org.apache.gravitino.dto.util.DTOConverters.toFunctionArg;

import com.google.common.base.Preconditions;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.CatalogChange;
import org.apache.gravitino.MetalakeChange;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.SchemaChange;
import org.apache.gravitino.authorization.Privilege;
import org.apache.gravitino.authorization.SecurableObject;
import org.apache.gravitino.domain.DomainChange;
import org.apache.gravitino.dto.AuditDTO;
import org.apache.gravitino.dto.CatalogDTO;
import org.apache.gravitino.dto.MetalakeDTO;
import org.apache.gravitino.dto.authorization.PrivilegeDTO;
import org.apache.gravitino.dto.authorization.SecurableObjectDTO;
import org.apache.gravitino.dto.function.FunctionColumnDTO;
import org.apache.gravitino.dto.function.FunctionDefinitionDTO;
import org.apache.gravitino.dto.function.FunctionImplDTO;
import org.apache.gravitino.dto.function.FunctionParamDTO;
import org.apache.gravitino.dto.glossary.TermLinkDTO;
import org.apache.gravitino.dto.job.JobTemplateDTO;
import org.apache.gravitino.dto.job.ShellJobTemplateDTO;
import org.apache.gravitino.dto.job.ShellTemplateUpdateDTO;
import org.apache.gravitino.dto.job.SparkJobTemplateDTO;
import org.apache.gravitino.dto.job.SparkTemplateUpdateDTO;
import org.apache.gravitino.dto.job.TemplateUpdateDTO;
import org.apache.gravitino.dto.requests.CatalogUpdateRequest;
import org.apache.gravitino.dto.requests.DomainUpdateRequest;
import org.apache.gravitino.dto.requests.FilesetUpdateRequest;
import org.apache.gravitino.dto.requests.FunctionUpdateRequest;
import org.apache.gravitino.dto.requests.JobTemplateUpdateRequest;
import org.apache.gravitino.dto.requests.MetalakeUpdateRequest;
import org.apache.gravitino.dto.requests.ModelUpdateRequest;
import org.apache.gravitino.dto.requests.ModelVersionUpdateRequest;
import org.apache.gravitino.dto.requests.PolicyUpdateRequest;
import org.apache.gravitino.dto.requests.SchemaUpdateRequest;
import org.apache.gravitino.dto.requests.SemanticModelUpdateRequest;
import org.apache.gravitino.dto.requests.TableUpdateRequest;
import org.apache.gravitino.dto.requests.TagUpdateRequest;
import org.apache.gravitino.dto.requests.TermUpdateRequest;
import org.apache.gravitino.dto.requests.TopicUpdateRequest;
import org.apache.gravitino.dto.semantic.SemanticModelDefinitionDTO;
import org.apache.gravitino.file.FilesetChange;
import org.apache.gravitino.function.FunctionChange;
import org.apache.gravitino.function.FunctionColumn;
import org.apache.gravitino.function.FunctionDefinition;
import org.apache.gravitino.function.FunctionParam;
import org.apache.gravitino.glossary.TermChange;
import org.apache.gravitino.glossary.TermLink;
import org.apache.gravitino.job.JobTemplate;
import org.apache.gravitino.job.JobTemplateChange;
import org.apache.gravitino.job.ShellJobTemplate;
import org.apache.gravitino.job.SparkJobTemplate;
import org.apache.gravitino.messaging.TopicChange;
import org.apache.gravitino.model.ModelChange;
import org.apache.gravitino.model.ModelVersionChange;
import org.apache.gravitino.policy.PolicyChange;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.TableChange;
import org.apache.gravitino.rel.expressions.Expression;
import org.apache.gravitino.semantic.SemanticModelChange;
import org.apache.gravitino.tag.TagChange;

class DTOConverters {
  private DTOConverters() {}

  static GravitinoMetalake toMetaLake(MetalakeDTO metalake, RESTClient client) {
    return GravitinoMetalake.builder()
        .withName(metalake.name())
        .withComment(metalake.comment())
        .withProperties(metalake.properties())
        .withAudit((AuditDTO) metalake.auditInfo())
        .withOwner(metalake.owner())
        .withRestClient(client)
        .build();
  }

  static MetalakeUpdateRequest toMetalakeUpdateRequest(MetalakeChange change) {
    if (change instanceof MetalakeChange.RenameMetalake) {
      return new MetalakeUpdateRequest.RenameMetalakeRequest(
          ((MetalakeChange.RenameMetalake) change).getNewName());

    } else if (change instanceof MetalakeChange.UpdateMetalakeComment) {
      return new MetalakeUpdateRequest.UpdateMetalakeCommentRequest(
          ((MetalakeChange.UpdateMetalakeComment) change).getNewComment());

    } else if (change instanceof MetalakeChange.SetProperty) {
      return new MetalakeUpdateRequest.SetMetalakePropertyRequest(
          ((MetalakeChange.SetProperty) change).getProperty(),
          ((MetalakeChange.SetProperty) change).getValue());

    } else if (change instanceof MetalakeChange.RemoveProperty) {
      return new MetalakeUpdateRequest.RemoveMetalakePropertyRequest(
          ((MetalakeChange.RemoveProperty) change).getProperty());

    } else {
      throw new IllegalArgumentException(
          "Unknown change type: " + change.getClass().getSimpleName());
    }
  }

  @SuppressWarnings("unchecked")
  static Catalog toCatalog(String metalake, CatalogDTO catalog, RESTClient client) {
    Namespace namespace = Namespace.of(metalake);
    switch (catalog.type()) {
      case RELATIONAL:
        return RelationalCatalog.builder()
            .withNamespace(namespace)
            .withName(catalog.name())
            .withType(catalog.type())
            .withProvider(catalog.provider())
            .withComment(catalog.comment())
            .withProperties(catalog.properties())
            .withAudit((AuditDTO) catalog.auditInfo())
            .withRestClient(client)
            .build();

      case FILESET:
        return FilesetCatalog.builder()
            .withNamespace(namespace)
            .withName(catalog.name())
            .withType(catalog.type())
            .withProvider(catalog.provider())
            .withComment(catalog.comment())
            .withProperties(catalog.properties())
            .withAudit((AuditDTO) catalog.auditInfo())
            .withRestClient(client)
            .build();

      case MESSAGING:
        return MessagingCatalog.builder()
            .withNamespace(namespace)
            .withName(catalog.name())
            .withType(catalog.type())
            .withProvider(catalog.provider())
            .withComment(catalog.comment())
            .withProperties(catalog.properties())
            .withAudit((AuditDTO) catalog.auditInfo())
            .withRestClient(client)
            .build();
      case MODEL:
        return GenericModelCatalog.builder()
            .withNamespace(namespace)
            .withName(catalog.name())
            .withType(catalog.type())
            .withProvider(catalog.provider())
            .withComment(catalog.comment())
            .withProperties(catalog.properties())
            .withAudit((AuditDTO) catalog.auditInfo())
            .withRestClient(client)
            .build();

      default:
        throw new UnsupportedOperationException("Unsupported catalog type: " + catalog.type());
    }
  }

  static CatalogUpdateRequest toCatalogUpdateRequest(CatalogChange change) {
    if (change instanceof CatalogChange.RenameCatalog) {
      return new CatalogUpdateRequest.RenameCatalogRequest(
          ((CatalogChange.RenameCatalog) change).getNewName());

    } else if (change instanceof CatalogChange.UpdateCatalogComment) {
      return new CatalogUpdateRequest.UpdateCatalogCommentRequest(
          ((CatalogChange.UpdateCatalogComment) change).getNewComment());

    } else if (change instanceof CatalogChange.SetProperty) {
      return new CatalogUpdateRequest.SetCatalogPropertyRequest(
          ((CatalogChange.SetProperty) change).getProperty(),
          ((CatalogChange.SetProperty) change).getValue());

    } else if (change instanceof CatalogChange.RemoveProperty) {
      return new CatalogUpdateRequest.RemoveCatalogPropertyRequest(
          ((CatalogChange.RemoveProperty) change).getProperty());

    } else if (change instanceof CatalogChange.SetSecretBinding) {
      CatalogChange.SetSecretBinding setSecretBinding = (CatalogChange.SetSecretBinding) change;
      return new CatalogUpdateRequest.SetCatalogSecretBindingRequest(
          setSecretBinding.getProperty(),
          setSecretBinding.getBinding().provider(),
          setSecretBinding.getBinding().plaintext());

    } else if (change instanceof CatalogChange.SetSecretReference) {
      CatalogChange.SetSecretReference setSecretReference =
          (CatalogChange.SetSecretReference) change;
      return new CatalogUpdateRequest.SetCatalogSecretReferenceRequest(
          setSecretReference.getProperty(),
          setSecretReference.getReference().provider(),
          setSecretReference.getReference().attributes());

    } else {
      throw new IllegalArgumentException(
          "Unknown change type: " + change.getClass().getSimpleName());
    }
  }

  static SchemaUpdateRequest toSchemaUpdateRequest(SchemaChange change) {
    if (change instanceof SchemaChange.SetProperty) {
      return new SchemaUpdateRequest.SetSchemaPropertyRequest(
          ((SchemaChange.SetProperty) change).getProperty(),
          ((SchemaChange.SetProperty) change).getValue());

    } else if (change instanceof SchemaChange.RemoveProperty) {
      return new SchemaUpdateRequest.RemoveSchemaPropertyRequest(
          ((SchemaChange.RemoveProperty) change).getProperty());

    } else if (change instanceof SchemaChange.SetSecretBinding) {
      SchemaChange.SetSecretBinding setSecretBinding = (SchemaChange.SetSecretBinding) change;
      return new SchemaUpdateRequest.SetSchemaSecretBindingRequest(
          setSecretBinding.getProperty(),
          setSecretBinding.getBinding().provider(),
          setSecretBinding.getBinding().plaintext());

    } else if (change instanceof SchemaChange.SetSecretReference) {
      SchemaChange.SetSecretReference setSecretReference = (SchemaChange.SetSecretReference) change;
      return new SchemaUpdateRequest.SetSchemaSecretReferenceRequest(
          setSecretReference.getProperty(),
          setSecretReference.getReference().provider(),
          setSecretReference.getReference().attributes());

    } else {
      throw new IllegalArgumentException(
          "Unknown change type: " + change.getClass().getSimpleName());
    }
  }

  static TableUpdateRequest toTableUpdateRequest(TableChange change) {
    if (change instanceof TableChange.RenameTable) {
      TableChange.RenameTable renameTable = (TableChange.RenameTable) change;
      return new TableUpdateRequest.RenameTableRequest(
          renameTable.getNewName(), renameTable.getNewSchemaName().orElse(null));

    } else if (change instanceof TableChange.UpdateComment) {
      return new TableUpdateRequest.UpdateTableCommentRequest(
          ((TableChange.UpdateComment) change).getNewComment());

    } else if (change instanceof TableChange.SetProperty) {
      return new TableUpdateRequest.SetTablePropertyRequest(
          ((TableChange.SetProperty) change).getProperty(),
          ((TableChange.SetProperty) change).getValue());

    } else if (change instanceof TableChange.RemoveProperty) {
      return new TableUpdateRequest.RemoveTablePropertyRequest(
          ((TableChange.RemoveProperty) change).getProperty());

    } else if (change instanceof TableChange.ColumnChange) {
      return toColumnUpdateRequest((TableChange.ColumnChange) change);

    } else if (change instanceof TableChange.AddIndex) {
      return new TableUpdateRequest.AddTableIndexRequest(
          ((TableChange.AddIndex) change).getType(),
          ((TableChange.AddIndex) change).getName(),
          ((TableChange.AddIndex) change).getFieldNames(),
          ((TableChange.AddIndex) change).getProperties());
    } else if (change instanceof TableChange.DeleteIndex) {
      return new TableUpdateRequest.DeleteTableIndexRequest(
          ((TableChange.DeleteIndex) change).getName(),
          ((TableChange.DeleteIndex) change).isIfExists());
    } else {
      throw new IllegalArgumentException(
          "Unknown change type: " + change.getClass().getSimpleName());
    }
  }

  static FilesetUpdateRequest toFilesetUpdateRequest(FilesetChange change) {
    if (change instanceof FilesetChange.RenameFileset) {
      return new FilesetUpdateRequest.RenameFilesetRequest(
          ((FilesetChange.RenameFileset) change).getNewName());
    } else if (change instanceof FilesetChange.UpdateFilesetComment) {
      return new FilesetUpdateRequest.UpdateFilesetCommentRequest(
          ((FilesetChange.UpdateFilesetComment) change).getNewComment());
    } else if (change instanceof FilesetChange.UpdateFilesetType) {
      return new FilesetUpdateRequest.UpdateFilesetTypeRequest(
          ((FilesetChange.UpdateFilesetType) change).getNewType());
    } else if (change instanceof FilesetChange.RemoveComment) {
      return new FilesetUpdateRequest.RemoveFilesetCommentRequest();
    } else if (change instanceof FilesetChange.SetProperty) {
      return new FilesetUpdateRequest.SetFilesetPropertiesRequest(
          ((FilesetChange.SetProperty) change).getProperty(),
          ((FilesetChange.SetProperty) change).getValue());
    } else if (change instanceof FilesetChange.RemoveProperty) {
      return new FilesetUpdateRequest.RemoveFilesetPropertiesRequest(
          ((FilesetChange.RemoveProperty) change).getProperty());
    } else if (change instanceof FilesetChange.SetSecretBinding) {
      FilesetChange.SetSecretBinding setSecretBinding = (FilesetChange.SetSecretBinding) change;
      return new FilesetUpdateRequest.SetFilesetSecretBindingRequest(
          setSecretBinding.getProperty(),
          setSecretBinding.getBinding().provider(),
          setSecretBinding.getBinding().plaintext());
    } else if (change instanceof FilesetChange.SetSecretReference) {
      FilesetChange.SetSecretReference setSecretReference =
          (FilesetChange.SetSecretReference) change;
      return new FilesetUpdateRequest.SetFilesetSecretReferenceRequest(
          setSecretReference.getProperty(),
          setSecretReference.getReference().provider(),
          setSecretReference.getReference().attributes());
    } else {
      throw new IllegalArgumentException(
          "Unknown change type: " + change.getClass().getSimpleName());
    }
  }

  static TopicUpdateRequest toTopicUpdateRequest(TopicChange change) {
    if (change instanceof TopicChange.UpdateTopicComment) {
      return new TopicUpdateRequest.UpdateTopicCommentRequest(
          ((TopicChange.UpdateTopicComment) change).getNewComment());
    } else if (change instanceof TopicChange.SetProperty) {
      return new TopicUpdateRequest.SetTopicPropertyRequest(
          ((TopicChange.SetProperty) change).getProperty(),
          ((TopicChange.SetProperty) change).getValue());
    } else if (change instanceof TopicChange.RemoveProperty) {
      return new TopicUpdateRequest.RemoveTopicPropertyRequest(
          ((TopicChange.RemoveProperty) change).getProperty());
    } else {
      throw new IllegalArgumentException(
          "Unknown change type: " + change.getClass().getSimpleName());
    }
  }

  private static TableUpdateRequest toColumnUpdateRequest(TableChange.ColumnChange change) {
    if (change instanceof TableChange.AddColumn) {
      TableChange.AddColumn addColumn = (TableChange.AddColumn) change;
      Expression defaultValue;
      if (addColumn.getDefaultValue() == null
          || addColumn.getDefaultValue().equals(Column.DEFAULT_VALUE_NOT_SET)) {
        defaultValue = Column.DEFAULT_VALUE_NOT_SET;
      } else {
        defaultValue = toFunctionArg(addColumn.getDefaultValue());
      }
      return new TableUpdateRequest.AddTableColumnRequest(
          addColumn.fieldName(),
          addColumn.getDataType(),
          addColumn.getComment(),
          addColumn.getPosition(),
          addColumn.isNullable(),
          addColumn.isAutoIncrement(),
          defaultValue);

    } else if (change instanceof TableChange.RenameColumn) {
      TableChange.RenameColumn renameColumn = (TableChange.RenameColumn) change;
      return new TableUpdateRequest.RenameTableColumnRequest(
          renameColumn.fieldName(), renameColumn.getNewName());

    } else if (change instanceof TableChange.UpdateColumnDefaultValue) {
      return new TableUpdateRequest.UpdateTableColumnDefaultValueRequest(
          change.fieldName(),
          toFunctionArg(((TableChange.UpdateColumnDefaultValue) change).getNewDefaultValue()));

    } else if (change instanceof TableChange.UpdateColumnType) {
      return new TableUpdateRequest.UpdateTableColumnTypeRequest(
          change.fieldName(), ((TableChange.UpdateColumnType) change).getNewDataType());

    } else if (change instanceof TableChange.UpdateColumnComment) {
      return new TableUpdateRequest.UpdateTableColumnCommentRequest(
          change.fieldName(), ((TableChange.UpdateColumnComment) change).getNewComment());

    } else if (change instanceof TableChange.UpdateColumnPosition) {
      return new TableUpdateRequest.UpdateTableColumnPositionRequest(
          change.fieldName(), ((TableChange.UpdateColumnPosition) change).getPosition());

    } else if (change instanceof TableChange.DeleteColumn) {
      return new TableUpdateRequest.DeleteTableColumnRequest(
          change.fieldName(), ((TableChange.DeleteColumn) change).getIfExists());

    } else if (change instanceof TableChange.UpdateColumnNullability) {
      return new TableUpdateRequest.UpdateTableColumnNullabilityRequest(
          change.fieldName(), ((TableChange.UpdateColumnNullability) change).nullable());
    } else if (change instanceof TableChange.UpdateColumnAutoIncrement) {
      return new TableUpdateRequest.UpdateColumnAutoIncrementRequest(
          change.fieldName(), ((TableChange.UpdateColumnAutoIncrement) change).isAutoIncrement());
    } else {
      throw new IllegalArgumentException(
          "Unknown column change type: " + change.getClass().getSimpleName());
    }
  }

  static SecurableObjectDTO toSecurableObject(SecurableObject securableObject) {
    return SecurableObjectDTO.builder()
        .withFullName(securableObject.fullName())
        .withType(securableObject.type())
        .withPrivileges(toPrivileges(securableObject.privileges()).toArray(new PrivilegeDTO[0]))
        .build();
  }

  static List<PrivilegeDTO> toPrivileges(Collection<Privilege> privileges) {
    return privileges.stream()
        .map(
            privilege ->
                PrivilegeDTO.builder()
                    .withCondition(privilege.condition())
                    .withName(privilege.name())
                    .build())
        .collect(Collectors.toList());
  }

  static TagUpdateRequest toTagUpdateRequest(TagChange change) {
    if (change instanceof TagChange.AddAllowedValues) {
      return new TagUpdateRequest.AddAllowedValuesRequest(
          ((TagChange.AddAllowedValues) change).getValues());
    }
    if (change instanceof TagChange.RenameTag) {
      return new TagUpdateRequest.RenameTagRequest(((TagChange.RenameTag) change).getNewName());

    } else if (change instanceof TagChange.UpdateTagComment) {
      return new TagUpdateRequest.UpdateTagCommentRequest(
          ((TagChange.UpdateTagComment) change).getNewComment());

    } else if (change instanceof TagChange.SetProperty) {
      return new TagUpdateRequest.SetTagPropertyRequest(
          ((TagChange.SetProperty) change).getProperty(),
          ((TagChange.SetProperty) change).getValue());

    } else if (change instanceof TagChange.RemoveProperty) {
      return new TagUpdateRequest.RemoveTagPropertyRequest(
          ((TagChange.RemoveProperty) change).getProperty());

    } else {
      throw new IllegalArgumentException(
          "Unknown change type: " + change.getClass().getSimpleName());
    }
  }

  static DomainUpdateRequest toDomainUpdateRequest(DomainChange change) {
    Preconditions.checkArgument(change != null, "domain change must not be null");
    if (change instanceof DomainChange.RenameDomain) {
      String newName = ((DomainChange.RenameDomain) change).getNewName();
      return new DomainUpdateRequest.RenameDomainRequest(newName);

    } else if (change instanceof DomainChange.UpdateDomainComment) {
      return new DomainUpdateRequest.UpdateDomainCommentRequest(
          ((DomainChange.UpdateDomainComment) change).getNewComment());

    } else if (change instanceof DomainChange.SetProperty) {
      return new DomainUpdateRequest.SetDomainPropertyRequest(
          ((DomainChange.SetProperty) change).getProperty(),
          ((DomainChange.SetProperty) change).getValue());

    } else if (change instanceof DomainChange.RemoveProperty) {
      return new DomainUpdateRequest.RemoveDomainPropertyRequest(
          ((DomainChange.RemoveProperty) change).getProperty());

    } else {
      throw new IllegalArgumentException(
          "Unknown change type: " + change.getClass().getSimpleName());
    }
  }

  static PolicyUpdateRequest toPolicyUpdateRequest(PolicyChange change) {
    if (change instanceof PolicyChange.RenamePolicy) {
      return new PolicyUpdateRequest.RenamePolicyRequest(
          ((PolicyChange.RenamePolicy) change).getNewName());

    } else if (change instanceof PolicyChange.UpdatePolicyComment) {
      return new PolicyUpdateRequest.UpdatePolicyCommentRequest(
          ((PolicyChange.UpdatePolicyComment) change).getNewComment());

    } else if (change instanceof PolicyChange.UpdateContent) {
      PolicyChange.UpdateContent updateContent = (PolicyChange.UpdateContent) change;
      String policyType = updateContent.getPolicyType();
      return new PolicyUpdateRequest.UpdatePolicyContentRequest(
          policyType, toDTO(updateContent.getContent()));

    } else {
      throw new IllegalArgumentException(
          "Unknown change type: " + change.getClass().getSimpleName());
    }
  }

  static ModelUpdateRequest toModelUpdateRequest(ModelChange change) {
    if (change instanceof ModelChange.RenameModel) {
      return new ModelUpdateRequest.RenameModelRequest(
          ((ModelChange.RenameModel) change).newName());

    } else if (change instanceof ModelChange.RemoveProperty) {
      return new ModelUpdateRequest.RemoveModelPropertyRequest(
          ((ModelChange.RemoveProperty) change).property());

    } else if (change instanceof ModelChange.SetProperty) {
      return new ModelUpdateRequest.SetModelPropertyRequest(
          ((ModelChange.SetProperty) change).property(),
          ((ModelChange.SetProperty) change).value());

    } else if (change instanceof ModelChange.UpdateComment) {
      return new ModelUpdateRequest.UpdateModelCommentRequest(
          ((ModelChange.UpdateComment) change).newComment());

    } else {
      throw new IllegalArgumentException(
          "Unknown model change type: " + change.getClass().getSimpleName());
    }
  }

  /**
   * Converts a {@link ModelVersionChange} to a {@link ModelVersionUpdateRequest}.
   *
   * @param change The change to convert.
   * @return The converted request.
   */
  static ModelVersionUpdateRequest toModelVersionUpdateRequest(ModelVersionChange change) {
    if (change instanceof ModelVersionChange.UpdateComment) {
      return new ModelVersionUpdateRequest.UpdateModelVersionComment(
          ((ModelVersionChange.UpdateComment) change).newComment());

    } else if (change instanceof ModelVersionChange.SetProperty) {
      return new ModelVersionUpdateRequest.SetModelVersionPropertyRequest(
          ((ModelVersionChange.SetProperty) change).property(),
          ((ModelVersionChange.SetProperty) change).value());

    } else if (change instanceof ModelVersionChange.RemoveProperty) {
      return new ModelVersionUpdateRequest.RemoveModelVersionPropertyRequest(
          ((ModelVersionChange.RemoveProperty) change).property());

    } else if (change instanceof ModelVersionChange.UpdateUri) {
      ModelVersionChange.UpdateUri updateUri = (ModelVersionChange.UpdateUri) change;
      return new ModelVersionUpdateRequest.UpdateModelVersionUriRequest(
          updateUri.uriName(), updateUri.newUri());

    } else if (change instanceof ModelVersionChange.AddUri) {
      ModelVersionChange.AddUri addUri = (ModelVersionChange.AddUri) change;
      return new ModelVersionUpdateRequest.AddModelVersionUriRequest(
          addUri.uriName(), addUri.uri());

    } else if (change instanceof ModelVersionChange.RemoveUri) {
      return new ModelVersionUpdateRequest.RemoveModelVersionUriRequest(
          ((ModelVersionChange.RemoveUri) change).uriName());

    } else if (change instanceof ModelVersionChange.UpdateAliases) {
      ModelVersionChange.UpdateAliases updateAliases = (ModelVersionChange.UpdateAliases) change;
      return new ModelVersionUpdateRequest.UpdateModelVersionAliasesRequest(
          (updateAliases.aliasesToAdd().toArray(new String[0])),
          updateAliases.aliasesToRemove().toArray(new String[0]));

    } else {
      throw new IllegalArgumentException(
          "Unknown model version change type: " + change.getClass().getSimpleName());
    }
  }

  static JobTemplateDTO toJobTemplateDTO(JobTemplate jobTemplate) {
    switch (jobTemplate.jobType()) {
      case SHELL:
        return ShellJobTemplateDTO.builder()
            .withJobType(jobTemplate.jobType())
            .withName(jobTemplate.name())
            .withComment(jobTemplate.comment())
            .withExecutable(jobTemplate.executable())
            .withArguments(jobTemplate.arguments())
            .withEnvironments(jobTemplate.environments())
            .withCustomFields(jobTemplate.customFields())
            .withScripts(((ShellJobTemplate) jobTemplate).scripts())
            .build();

      case SPARK:
        return SparkJobTemplateDTO.builder()
            .withJobType(jobTemplate.jobType())
            .withName(jobTemplate.name())
            .withComment(jobTemplate.comment())
            .withExecutable(jobTemplate.executable())
            .withArguments(jobTemplate.arguments())
            .withEnvironments(jobTemplate.environments())
            .withCustomFields(jobTemplate.customFields())
            .withClassName(((SparkJobTemplate) jobTemplate).className())
            .withJars(((SparkJobTemplate) jobTemplate).jars())
            .withFiles(((SparkJobTemplate) jobTemplate).files())
            .withArchives(((SparkJobTemplate) jobTemplate).archives())
            .withConfigs(((SparkJobTemplate) jobTemplate).configs())
            .build();

      default:
        throw new IllegalArgumentException("Unsupported job type: " + jobTemplate.jobType());
    }
  }

  static JobTemplateUpdateRequest toJobTemplateUpdateRequest(JobTemplateChange change) {
    if (change instanceof JobTemplateChange.RenameJobTemplate) {
      return new JobTemplateUpdateRequest.RenameJobTemplateRequest(
          ((JobTemplateChange.RenameJobTemplate) change).getNewName());

    } else if (change instanceof JobTemplateChange.UpdateJobTemplateComment) {
      return new JobTemplateUpdateRequest.UpdateJobTemplateCommentRequest(
          ((JobTemplateChange.UpdateJobTemplateComment) change).getNewComment());

    } else if (change instanceof JobTemplateChange.UpdateJobTemplate) {
      return new JobTemplateUpdateRequest.UpdateJobTemplateContentRequest(
          toTemplateUpdateDTO(((JobTemplateChange.UpdateJobTemplate) change).getTemplateUpdate()));

    } else {
      throw new IllegalArgumentException(
          "Unknown change type: " + change.getClass().getSimpleName());
    }
  }

  static TemplateUpdateDTO toTemplateUpdateDTO(JobTemplateChange.TemplateUpdate change) {
    if (change instanceof JobTemplateChange.ShellTemplateUpdate) {
      JobTemplateChange.ShellTemplateUpdate shellUpdate =
          (JobTemplateChange.ShellTemplateUpdate) change;
      return ShellTemplateUpdateDTO.builder()
          .withNewExecutable(shellUpdate.getNewExecutable())
          .withNewArguments(shellUpdate.getNewArguments())
          .withNewEnvironments(shellUpdate.getNewEnvironments())
          .withNewCustomFields(shellUpdate.getNewCustomFields())
          .withNewScripts(shellUpdate.getNewScripts())
          .build();

    } else if (change instanceof JobTemplateChange.SparkTemplateUpdate) {
      JobTemplateChange.SparkTemplateUpdate sparkUpdate =
          (JobTemplateChange.SparkTemplateUpdate) change;
      return SparkTemplateUpdateDTO.builder()
          .withNewExecutable(sparkUpdate.getNewExecutable())
          .withNewArguments(sparkUpdate.getNewArguments())
          .withNewEnvironments(sparkUpdate.getNewEnvironments())
          .withNewCustomFields(sparkUpdate.getNewCustomFields())
          .withNewClassName(sparkUpdate.getNewClassName())
          .withNewJars(sparkUpdate.getNewJars())
          .withNewFiles(sparkUpdate.getNewFiles())
          .withNewArchives(sparkUpdate.getNewArchives())
          .withNewConfigs(sparkUpdate.getNewConfigs())
          .build();

    } else {
      throw new IllegalArgumentException(
          "Unknown template update type: " + change.getClass().getSimpleName());
    }
  }

  static FunctionUpdateRequest toFunctionUpdateRequest(FunctionChange change) {
    if (change instanceof FunctionChange.UpdateComment) {
      return new FunctionUpdateRequest.UpdateCommentRequest(
          ((FunctionChange.UpdateComment) change).newComment());

    } else if (change instanceof FunctionChange.AddDefinition) {
      FunctionDefinition def = ((FunctionChange.AddDefinition) change).definition();
      return new FunctionUpdateRequest.AddDefinitionRequest(
          FunctionDefinitionDTO.fromFunctionDefinition(def));

    } else if (change instanceof FunctionChange.RemoveDefinition) {
      FunctionParam[] params = ((FunctionChange.RemoveDefinition) change).parameters();
      return new FunctionUpdateRequest.RemoveDefinitionRequest(toFunctionParamDTOs(params));

    } else if (change instanceof FunctionChange.AddImpl) {
      FunctionChange.AddImpl addImpl = (FunctionChange.AddImpl) change;
      return new FunctionUpdateRequest.AddImplRequest(
          toFunctionParamDTOs(addImpl.parameters()),
          FunctionImplDTO.fromFunctionImpl(addImpl.implementation()));

    } else if (change instanceof FunctionChange.UpdateImpl) {
      FunctionChange.UpdateImpl updateImpl = (FunctionChange.UpdateImpl) change;
      return new FunctionUpdateRequest.UpdateImplRequest(
          toFunctionParamDTOs(updateImpl.parameters()),
          updateImpl.runtime().name(),
          FunctionImplDTO.fromFunctionImpl(updateImpl.implementation()));

    } else if (change instanceof FunctionChange.RemoveImpl) {
      FunctionChange.RemoveImpl removeImpl = (FunctionChange.RemoveImpl) change;
      return new FunctionUpdateRequest.RemoveImplRequest(
          toFunctionParamDTOs(removeImpl.parameters()), removeImpl.runtime().name());

    } else {
      throw new IllegalArgumentException(
          "Unknown function change type: " + change.getClass().getSimpleName());
    }
  }

  static SemanticModelUpdateRequest toSemanticModelUpdateRequest(SemanticModelChange change) {
    if (change == null) {
      throw new IllegalArgumentException("Semantic Model change must not be null");
    }

    if (change instanceof SemanticModelChange.RenameSemanticModel) {
      SemanticModelChange.RenameSemanticModel rename =
          (SemanticModelChange.RenameSemanticModel) change;
      return new SemanticModelUpdateRequest.RenameSemanticModelRequest(
          rename.getNewName(), rename.getNewSchemaName().orElse(null));

    } else if (change instanceof SemanticModelChange.UpdateComment) {
      return new SemanticModelUpdateRequest.UpdateSemanticModelCommentRequest(
          ((SemanticModelChange.UpdateComment) change).getNewComment());

    } else if (change instanceof SemanticModelChange.SetProperty) {
      SemanticModelChange.SetProperty setProperty = (SemanticModelChange.SetProperty) change;
      return new SemanticModelUpdateRequest.SetSemanticModelPropertyRequest(
          setProperty.getProperty(), setProperty.getValue());

    } else if (change instanceof SemanticModelChange.RemoveProperty) {
      return new SemanticModelUpdateRequest.RemoveSemanticModelPropertyRequest(
          ((SemanticModelChange.RemoveProperty) change).getProperty());

    } else if (change instanceof SemanticModelChange.ReplaceDefinition) {
      SemanticModelChange.ReplaceDefinition replaceDefinition =
          (SemanticModelChange.ReplaceDefinition) change;
      return new SemanticModelUpdateRequest.ReplaceSemanticModelDefinitionRequest(
          SemanticModelDefinitionDTO.fromDefinition(replaceDefinition.getDefinition()));

    } else {
      throw new IllegalArgumentException(
          "Unknown Semantic Model change type: " + change.getClass().getSimpleName());
    }
  }

  static TermUpdateRequest toTermUpdateRequest(TermChange change) {
    if (change == null) {
      throw new IllegalArgumentException("Term change must not be null");
    }

    if (change instanceof TermChange.RenameTerm) {
      return new TermUpdateRequest.Rename(((TermChange.RenameTerm) change).getNewName());

    } else if (change instanceof TermChange.UpdateDefinition) {
      return new TermUpdateRequest.UpdateDefinition(
          ((TermChange.UpdateDefinition) change).getNewDefinition());

    } else if (change instanceof TermChange.SetStatus) {
      return new TermUpdateRequest.SetStatus(((TermChange.SetStatus) change).getNewStatus().name());

    } else if (change instanceof TermChange.AddSynonym) {
      return new TermUpdateRequest.AddSynonym(((TermChange.AddSynonym) change).getSynonym());

    } else if (change instanceof TermChange.RemoveSynonym) {
      return new TermUpdateRequest.RemoveSynonym(((TermChange.RemoveSynonym) change).getSynonym());

    } else if (change instanceof TermChange.AddDomain) {
      return new TermUpdateRequest.AddDomain(((TermChange.AddDomain) change).getDomain());

    } else if (change instanceof TermChange.RemoveDomain) {
      return new TermUpdateRequest.RemoveDomain(((TermChange.RemoveDomain) change).getDomain());

    } else if (change instanceof TermChange.AddContains) {
      return new TermUpdateRequest.AddContains(((TermChange.AddContains) change).getContained());

    } else if (change instanceof TermChange.RemoveContains) {
      return new TermUpdateRequest.RemoveContains(
          ((TermChange.RemoveContains) change).getContained());

    } else if (change instanceof TermChange.SetReplacement) {
      return new TermUpdateRequest.SetReplacement(
          ((TermChange.SetReplacement) change).getReplacement());

    } else if (change instanceof TermChange.ClearReplacement) {
      return new TermUpdateRequest.ClearReplacement(
          ((TermChange.ClearReplacement) change).getReplacement());

    } else if (change instanceof TermChange.AddBroader) {
      return new TermUpdateRequest.AddBroader(((TermChange.AddBroader) change).getBroader());

    } else if (change instanceof TermChange.RemoveBroader) {
      return new TermUpdateRequest.RemoveBroader(((TermChange.RemoveBroader) change).getBroader());

    } else if (change instanceof TermChange.AddRelated) {
      return new TermUpdateRequest.AddRelated(((TermChange.AddRelated) change).getRelated());

    } else if (change instanceof TermChange.RemoveRelated) {
      return new TermUpdateRequest.RemoveRelated(((TermChange.RemoveRelated) change).getRelated());

    } else if (change instanceof TermChange.UpdateLinks) {
      TermLink[] links = ((TermChange.UpdateLinks) change).getLinks();
      TermLinkDTO[] linkDTOs =
          Arrays.stream(links)
              .map(link -> new TermLinkDTO(link.label(), link.url()))
              .toArray(TermLinkDTO[]::new);
      return new TermUpdateRequest.UpdateLinks(linkDTOs);

    } else if (change instanceof TermChange.SetSourceRef) {
      return new TermUpdateRequest.SetSourceRef(((TermChange.SetSourceRef) change).getSourceRef());

    } else if (change instanceof TermChange.SetProperty) {
      TermChange.SetProperty setProperty = (TermChange.SetProperty) change;
      return new TermUpdateRequest.SetProperty(setProperty.getProperty(), setProperty.getValue());

    } else if (change instanceof TermChange.RemoveProperty) {
      return new TermUpdateRequest.RemoveProperty(
          ((TermChange.RemoveProperty) change).getProperty());

    } else {
      throw new IllegalArgumentException(
          "Unknown term change type: " + change.getClass().getSimpleName());
    }
  }

  static FunctionDefinitionDTO toFunctionDefinitionDTO(FunctionDefinition definition) {
    return FunctionDefinitionDTO.fromFunctionDefinition(definition);
  }

  static FunctionColumnDTO toFunctionColumnDTO(FunctionColumn column) {
    return FunctionColumnDTO.fromFunctionColumn(column);
  }

  private static FunctionParamDTO[] toFunctionParamDTOs(FunctionParam[] params) {
    if (params == null) {
      return new FunctionParamDTO[0];
    }
    FunctionParamDTO[] dtos = new FunctionParamDTO[params.length];
    for (int i = 0; i < params.length; i++) {
      dtos[i] = FunctionParamDTO.fromFunctionParam(params[i]);
    }
    return dtos;
  }
}
