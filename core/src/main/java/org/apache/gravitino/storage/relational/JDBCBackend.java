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

package org.apache.gravitino.storage.relational;

import static org.apache.gravitino.Configs.GARBAGE_COLLECTOR_SINGLE_DELETION_LIMIT;
import static org.apache.gravitino.Entity.EntityType.TABLE;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.gravitino.Config;
import org.apache.gravitino.Configs;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityAlreadyExistsException;
import org.apache.gravitino.HasIdentifier;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.RelationEdgeTarget;
import org.apache.gravitino.RelationQuery;
import org.apache.gravitino.RelationUpdate;
import org.apache.gravitino.RelationUpdateResult;
import org.apache.gravitino.RelationalEntity;
import org.apache.gravitino.SupportsRelationOperations;
import org.apache.gravitino.UnsupportedEntityTypeException;
import org.apache.gravitino.cache.BaseEntityCache;
import org.apache.gravitino.domain.DefinitionMemberPage;
import org.apache.gravitino.domain.Domain;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.kb.KnowledgeBaseArticleEntity;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.BaseMetalake;
import org.apache.gravitino.meta.CatalogEntity;
import org.apache.gravitino.meta.DomainEntity;
import org.apache.gravitino.meta.FilesetEntity;
import org.apache.gravitino.meta.FilesetLocation;
import org.apache.gravitino.meta.FunctionEntity;
import org.apache.gravitino.meta.GenericEntity;
import org.apache.gravitino.meta.GlossaryTermEntity;
import org.apache.gravitino.meta.GroupEntity;
import org.apache.gravitino.meta.JobEntity;
import org.apache.gravitino.meta.JobTemplateEntity;
import org.apache.gravitino.meta.ModelEntity;
import org.apache.gravitino.meta.ModelVersionEntity;
import org.apache.gravitino.meta.PolicyEntity;
import org.apache.gravitino.meta.RoleEntity;
import org.apache.gravitino.meta.SchemaEntity;
import org.apache.gravitino.meta.SemanticModelEntity;
import org.apache.gravitino.meta.StatisticEntity;
import org.apache.gravitino.meta.TableEntity;
import org.apache.gravitino.meta.TagEntity;
import org.apache.gravitino.meta.TopicEntity;
import org.apache.gravitino.meta.UserEntity;
import org.apache.gravitino.meta.ViewEntity;
import org.apache.gravitino.semantic.SemanticModelMetric;
import org.apache.gravitino.semantic.SemanticModelRevision;
import org.apache.gravitino.semantic.SemanticModelRevisionSelector;
import org.apache.gravitino.storage.relational.converters.SQLExceptionConverterFactory;
import org.apache.gravitino.storage.relational.database.H2Database;
import org.apache.gravitino.storage.relational.po.cache.OperateType;
import org.apache.gravitino.storage.relational.service.CatalogMetaService;
import org.apache.gravitino.storage.relational.service.DomainMetaService;
import org.apache.gravitino.storage.relational.service.DomainRelService;
import org.apache.gravitino.storage.relational.service.FilesetMetaService;
import org.apache.gravitino.storage.relational.service.FunctionMetaService;
import org.apache.gravitino.storage.relational.service.GlossaryTermMetaService;
import org.apache.gravitino.storage.relational.service.GroupMetaService;
import org.apache.gravitino.storage.relational.service.JobMetaService;
import org.apache.gravitino.storage.relational.service.JobTemplateMetaService;
import org.apache.gravitino.storage.relational.service.KnowledgeBaseArticleMetaService;
import org.apache.gravitino.storage.relational.service.MetalakeMetaService;
import org.apache.gravitino.storage.relational.service.ModelMetaService;
import org.apache.gravitino.storage.relational.service.ModelVersionMetaService;
import org.apache.gravitino.storage.relational.service.OntologyMetaService;
import org.apache.gravitino.storage.relational.service.OrphanedMetadataObjectRelationService;
import org.apache.gravitino.storage.relational.service.OwnerMetaService;
import org.apache.gravitino.storage.relational.service.PolicyMetaService;
import org.apache.gravitino.storage.relational.service.PolicyTagRelService;
import org.apache.gravitino.storage.relational.service.RoleMetaService;
import org.apache.gravitino.storage.relational.service.SchemaMetaService;
import org.apache.gravitino.storage.relational.service.SemanticModelMetaService;
import org.apache.gravitino.storage.relational.service.SemanticModelMetricService;
import org.apache.gravitino.storage.relational.service.SemanticModelSourceService;
import org.apache.gravitino.storage.relational.service.StatisticMetaService;
import org.apache.gravitino.storage.relational.service.TableColumnMetaService;
import org.apache.gravitino.storage.relational.service.TableMetaService;
import org.apache.gravitino.storage.relational.service.TagMetaService;
import org.apache.gravitino.storage.relational.service.TopicMetaService;
import org.apache.gravitino.storage.relational.service.UserMetaService;
import org.apache.gravitino.storage.relational.service.ViewMetaService;
import org.apache.gravitino.storage.relational.session.SqlSessionFactoryHelper;
import org.apache.gravitino.storage.relational.utils.SessionUtils;
import org.apache.gravitino.tag.TagValue;
import org.apache.gravitino.utils.Executable;
import org.apache.gravitino.utils.StorageLocationPath;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * {@link JDBCBackend} is a jdbc implementation of {@link RelationalBackend} interface. You can use
 * a database that supports the JDBC protocol as storage. If the specified database has special SQL
 * syntax, please implement the SQL statements and methods in MyBatis Mapper separately and switch
 * according to the {@link Configs#ENTITY_RELATIONAL_JDBC_BACKEND_URL_KEY} parameter.
 */
public class JDBCBackend implements RelationalBackend, SupportsOrphanedRelationCleanup {

  private static final Logger LOG = LoggerFactory.getLogger(JDBCBackend.class);

  private static final Map<JDBCBackendType, String> EMBEDDED_JDBC_DATABASE_MAP =
      ImmutableMap.of(JDBCBackendType.H2, H2Database.class.getCanonicalName());

  // Database instance of this JDBCBackend.
  private JDBCDatabase jdbcDatabase;

  /** Initialize the jdbc backend instance. */
  @Override
  public void initialize(Config config) {
    jdbcDatabase = startJDBCDatabaseIfNecessary(config);
    SqlSessionFactoryHelper.getInstance().init(config);
    SQLExceptionConverterFactory.initConverter(config);
  }

  @Override
  public List<SchemaEntity> listDescendantSchemas(NameIdentifier identifier) throws IOException {
    return SchemaMetaService.getInstance().listDescendantSchemas(identifier);
  }

  @Override
  public SemanticModelEntity loadSemanticModelRevision(
      NameIdentifier ident, SemanticModelRevisionSelector selector) throws IOException {
    return SemanticModelMetaService.getInstance().getSemanticModelByIdentifier(ident, selector);
  }

  @Override
  public SemanticModelRevision[] listSemanticModelRevisions(NameIdentifier ident)
      throws IOException {
    return SemanticModelMetaService.getInstance().listSemanticModelRevisions(ident);
  }

  @Override
  public SemanticModelEntity publishSemanticModelRevision(
      NameIdentifier ident, int revision, String principal) throws IOException {
    return SemanticModelMetaService.getInstance().publishRevision(ident, revision, principal);
  }

  @Override
  public List<NameIdentifier> listSemanticModelIdentifiers(Namespace namespace) throws IOException {
    return SemanticModelMetaService.getInstance().listSemanticModelIdentifiers(namespace);
  }

  @Override
  public SemanticModelEntity updateSemanticModel(
      NameIdentifier ident,
      @Nullable Integer expectedRevision,
      boolean rename,
      Function<SemanticModelEntity, SemanticModelEntity> updater)
      throws IOException {
    return SemanticModelMetaService.getInstance()
        .updateSemanticModel(ident, expectedRevision, rename, updater);
  }

  @Override
  public List<NameIdentifier> listSemanticModelMetrics(Namespace namespace) throws IOException {
    return SemanticModelMetricService.getInstance().listMetrics(namespace);
  }

  @Override
  public List<SemanticModelMetric> listSemanticModelMetricInfos(Namespace namespace)
      throws IOException {
    return SemanticModelMetricService.getInstance().listMetricInfos(namespace);
  }

  @Override
  public <E extends Entity & HasIdentifier> List<E> list(
      Namespace namespace, Entity.EntityType entityType, boolean allFields) throws IOException {
    switch (entityType) {
      case METALAKE:
        return (List<E>) MetalakeMetaService.getInstance().listMetalakes();
      case CATALOG:
        return (List<E>) CatalogMetaService.getInstance().listCatalogsByNamespace(namespace);
      case SCHEMA:
        return (List<E>) SchemaMetaService.getInstance().listSchemasByNamespace(namespace);
      case TABLE:
        return (List<E>) TableMetaService.getInstance().listTablesByNamespace(namespace);
      case VIEW:
        return (List<E>) ViewMetaService.getInstance().listViewsByNamespace(namespace);
      case SEMANTIC_MODEL:
        return (List<E>)
            SemanticModelMetaService.getInstance().listSemanticModelsByNamespace(namespace);
      case FILESET:
        return (List<E>) FilesetMetaService.getInstance().listFilesetsByNamespace(namespace);
      case TOPIC:
        return (List<E>) TopicMetaService.getInstance().listTopicsByNamespace(namespace);
      case GLOSSARY_TERM:
        return (List<E>) GlossaryTermMetaService.getInstance().list(namespace);
      case KNOWLEDGE_BASE_ARTICLE:
        return (List<E>) KnowledgeBaseArticleMetaService.getInstance().list(namespace);
      case TAG:
        return (List<E>) TagMetaService.getInstance().listTagsByNamespace(namespace);
      case USER:
        return (List<E>) UserMetaService.getInstance().listUsersByNamespace(namespace, allFields);
      case ROLE:
        return (List<E>) RoleMetaService.getInstance().listRolesByNamespace(namespace);
      case GROUP:
        return (List<E>) GroupMetaService.getInstance().listGroupsByNamespace(namespace, allFields);
      case MODEL:
        return (List<E>) ModelMetaService.getInstance().listModelsByNamespace(namespace);
      case MODEL_VERSION:
        return (List<E>)
            ModelVersionMetaService.getInstance().listModelVersionsByNamespace(namespace);
      case FUNCTION:
        return (List<E>) FunctionMetaService.getInstance().listFunctionsByNamespace(namespace);
      case POLICY:
        return (List<E>) PolicyMetaService.getInstance().listPoliciesByNamespace(namespace);
      case JOB_TEMPLATE:
        return (List<E>)
            JobTemplateMetaService.getInstance().listJobTemplatesByNamespace(namespace);
      case DOMAIN:
        return (List<E>) DomainMetaService.getInstance().listDomainsByNamespace(namespace);
      case JOB:
        return (List<E>) JobMetaService.getInstance().listJobsByNamespace(namespace);
      case TABLE_STATISTIC:
        return (List<E>)
            StatisticMetaService.getInstance()
                .listStatisticsByEntity(
                    NameIdentifier.parse(namespace.toString()), Entity.EntityType.TABLE);
      default:
        throw new UnsupportedEntityTypeException(
            "Unsupported entity type: %s for list operation", entityType);
    }
  }

  @Override
  public boolean exists(NameIdentifier ident, Entity.EntityType entityType) throws IOException {
    if (entityType == Entity.EntityType.SEMANTIC_MODEL) {
      return SemanticModelMetaService.getInstance().semanticModelExists(ident);
    }
    try {
      if (entityType == Entity.EntityType.KNOWLEDGE_BASE_ARTICLE) {
        KnowledgeBaseArticleMetaService.getInstance().getIds(ident);
        return true;
      }
      Entity entity = get(ident, entityType);
      return entity != null;
    } catch (NoSuchEntityException ne) {
      return false;
    }
  }

  @Override
  public <E extends Entity & HasIdentifier> void insert(E e, boolean overwritten)
      throws EntityAlreadyExistsException, IOException {
    if (!overwritten || !BaseEntityCache.isCacheable(e.type())) {
      insertEntity(e, overwritten);
      return;
    }

    boolean transactionOwner = !SessionUtils.isInTransaction();
    if (transactionOwner) {
      SessionUtils.beginTransaction();
    }
    boolean committed = false;
    try {
      insertEntity(e, true);
      EntityChangeLogWriter.append(e.nameIdentifier(), e.type(), OperateType.ALTER);
      if (transactionOwner) {
        SessionUtils.commitTransaction();
      }
      committed = true;
    } finally {
      if (transactionOwner && !committed) {
        SessionUtils.rollbackTransaction();
      }
    }
  }

  @Override
  public <E extends Entity & HasIdentifier> E update(
      NameIdentifier ident, Entity.EntityType entityType, Function<E, E> updater)
      throws IOException, NoSuchEntityException, EntityAlreadyExistsException {
    if (!BaseEntityCache.isCacheable(entityType)) {
      return updateEntity(ident, entityType, updater);
    }

    boolean transactionOwner = !SessionUtils.isInTransaction();
    if (transactionOwner) {
      SessionUtils.beginTransaction();
    }
    boolean committed = false;
    try {
      E updatedEntity = updateEntity(ident, entityType, updater);
      // PolicyMetaService appends its own ALTER only when the policy actually changes.
      if (entityType != Entity.EntityType.POLICY) {
        EntityChangeLogWriter.append(ident, entityType, OperateType.ALTER);
      }
      if (transactionOwner) {
        SessionUtils.commitTransaction();
      }
      committed = true;
      return updatedEntity;
    } finally {
      if (transactionOwner && !committed) {
        SessionUtils.rollbackTransaction();
      }
    }
  }

  @Override
  public long getTableId(NameIdentifier identifier) {
    return TableMetaService.getInstance().getTableIdByIdentifier(identifier);
  }

  @Override
  public long getSemanticModelId(NameIdentifier identifier) {
    return SemanticModelMetaService.getInstance().getSemanticModelIdByIdentifier(identifier);
  }

  @Override
  public long getOntologyId(NameIdentifier identifier) {
    return OntologyMetaService.getInstance().getId(identifier);
  }

  @Override
  public <E extends Entity & HasIdentifier> E get(
      NameIdentifier ident, Entity.EntityType entityType)
      throws NoSuchEntityException, IOException {
    switch (entityType) {
      case METALAKE:
        return (E) MetalakeMetaService.getInstance().getMetalakeByIdentifier(ident);
      case CATALOG:
        return (E) CatalogMetaService.getInstance().getCatalogByIdentifier(ident);
      case SCHEMA:
        return (E) SchemaMetaService.getInstance().getSchemaByIdentifier(ident);
      case TABLE:
        return (E) TableMetaService.getInstance().getTableByIdentifier(ident);
      case FILESET:
        return (E) FilesetMetaService.getInstance().getFilesetByIdentifier(ident);
      case TOPIC:
        return (E) TopicMetaService.getInstance().getTopicByIdentifier(ident);
      case USER:
        return (E) UserMetaService.getInstance().getUserByIdentifier(ident);
      case GROUP:
        return (E) GroupMetaService.getInstance().getGroupByIdentifier(ident);
      case ROLE:
        return (E) RoleMetaService.getInstance().getRoleByIdentifier(ident);
      case GLOSSARY_TERM:
        return (E) GlossaryTermMetaService.getInstance().get(ident);
      case KNOWLEDGE_BASE_ARTICLE:
        return (E) KnowledgeBaseArticleMetaService.getInstance().get(ident);
      case TAG:
        return (E) TagMetaService.getInstance().getTagByIdentifier(ident);
      case MODEL:
        return (E) ModelMetaService.getInstance().getModelByIdentifier(ident);
      case MODEL_VERSION:
        return (E) ModelVersionMetaService.getInstance().getModelVersionByIdentifier(ident);
      case FUNCTION:
        return (E) FunctionMetaService.getInstance().getFunctionByIdentifier(ident);
      case POLICY:
        return (E) PolicyMetaService.getInstance().getPolicyByIdentifier(ident);
      case JOB_TEMPLATE:
        return (E) JobTemplateMetaService.getInstance().getJobTemplateByIdentifier(ident);
      case DOMAIN:
        return (E) DomainMetaService.getInstance().getDomainByIdentifier(ident);
      case JOB:
        return (E) JobMetaService.getInstance().getJobByIdentifier(ident);
      case VIEW:
        return (E) ViewMetaService.getInstance().getViewByIdentifier(ident);
      case SEMANTIC_MODEL:
        return (E) SemanticModelMetaService.getInstance().getSemanticModelByIdentifier(ident);
      case ONTOLOGY:
        return (E) OntologyMetaService.getInstance().getEntity(ident);
      default:
        throw new UnsupportedEntityTypeException(
            "Unsupported entity type: %s for get operation", entityType);
    }
  }

  @Override
  public <E extends Entity & HasIdentifier> List<E> batchGet(
      List<NameIdentifier> identifiers, Entity.EntityType entityType) {
    if (identifiers == null || identifiers.isEmpty()) {
      return Lists.newArrayList();
    }

    // Verify all identifiers have the same namespace
    Namespace firstNamespace = identifiers.get(0).namespace();
    Preconditions.checkArgument(
        identifiers.stream().allMatch(id -> id.namespace().equals(firstNamespace)),
        "All identifiers must have the same namespace for batch get operation");

    switch (entityType) {
      case METALAKE:
        return (List<E>)
            MetalakeMetaService.getInstance().batchGetMetalakeByIdentifier(identifiers);
      case CATALOG:
        return (List<E>) CatalogMetaService.getInstance().batchGetCatalogByIdentifier(identifiers);
      case SCHEMA:
        return (List<E>) SchemaMetaService.getInstance().batchGetSchemaByIdentifier(identifiers);
      case TABLE:
        return (List<E>) TableMetaService.getInstance().batchGetTableByIdentifier(identifiers);
      case FILESET:
        return (List<E>) FilesetMetaService.getInstance().batchGetFilesetByIdentifier(identifiers);
      case TOPIC:
        return (List<E>) TopicMetaService.getInstance().batchGetTopicByIdentifier(identifiers);
      case MODEL:
        return (List<E>) ModelMetaService.getInstance().batchGetModelByIdentifier(identifiers);
      case GLOSSARY_TERM:
        return (List<E>) GlossaryTermMetaService.getInstance().batchGet(identifiers);
      case KNOWLEDGE_BASE_ARTICLE:
        return (List<E>) KnowledgeBaseArticleMetaService.getInstance().batchGet(identifiers);
      case TAG:
        return (List<E>) TagMetaService.getInstance().batchGetTagByIdentifier(identifiers);
      case POLICY:
        return (List<E>) PolicyMetaService.getInstance().batchGetPolicyByIdentifier(identifiers);
      case JOB:
        return (List<E>) JobMetaService.getInstance().batchGetJobByIdentifier(identifiers);
      case JOB_TEMPLATE:
        return (List<E>)
            JobTemplateMetaService.getInstance().batchGetJobTemplateByIdentifier(identifiers);
      case DOMAIN:
        return (List<E>) DomainMetaService.getInstance().batchGetDomainByIdentifier(identifiers);
      case USER:
        // TODO: Add true batch SQL operations for users, roles, and views
        List<E> users = Lists.newArrayList();
        for (NameIdentifier identifier : identifiers) {
          try {
            users.add((E) UserMetaService.getInstance().getUserByIdentifier(identifier));
          } catch (NoSuchEntityException e) {
            LOG.debug("Skipping missing user during batch get: {}", identifier.name());
          }
        }
        return users;
      case GROUP:
        return (List<E>) GroupMetaService.getInstance().batchGetGroupByIdentifier(identifiers);
      case ROLE:
        List<E> roles = Lists.newArrayList();
        for (NameIdentifier identifier : identifiers) {
          try {
            roles.add((E) RoleMetaService.getInstance().getRoleByIdentifier(identifier));
          } catch (NoSuchEntityException e) {
            LOG.debug("Skipping missing role during batch get: {}", identifier.name());
          }
        }
        return roles;
      case VIEW:
        List<E> views = Lists.newArrayList();
        for (NameIdentifier identifier : identifiers) {
          try {
            views.add((E) ViewMetaService.getInstance().getViewByIdentifier(identifier));
          } catch (NoSuchEntityException e) {
            LOG.debug("Skipping missing view during batch get: {}", identifier.name());
          }
        }
        return views;
      case SEMANTIC_MODEL:
        List<E> semanticModels = Lists.newArrayList();
        for (NameIdentifier identifier : identifiers) {
          try {
            semanticModels.add(
                (E)
                    SemanticModelMetaService.getInstance()
                        .getSemanticModelByIdentifier(identifier));
          } catch (NoSuchEntityException e) {
            LOG.debug("Skipping missing semantic model during batch get: {}", identifier.name());
          }
        }
        return semanticModels;
      default:
        throw new UnsupportedEntityTypeException(
            "Unsupported entity type: %s for batch get operation", entityType);
    }
  }

  @Override
  public boolean delete(NameIdentifier ident, Entity.EntityType entityType, boolean cascade)
      throws IOException {
    if (!shouldRecordEntityDrop(entityType)) {
      return deleteEntity(ident, entityType, cascade);
    }
    return deleteWithChangeLog(ident, entityType, () -> deleteEntity(ident, entityType, cascade));
  }

  /** {@inheritDoc} */
  @Override
  public boolean deleteTableIfMatches(NameIdentifier ident, Predicate<TableEntity> matches)
      throws IOException {
    return deleteWithChangeLog(
        ident,
        Entity.EntityType.TABLE,
        () -> TableMetaService.getInstance().deleteTable(ident, matches));
  }

  @Override
  public <E extends Entity & HasIdentifier> Optional<E> deleteAndGet(
      NameIdentifier ident,
      Entity.EntityType entityType,
      Class<E> clazz,
      Consumer<E> postDeleteAction)
      throws IOException {
    switch (entityType) {
      case KNOWLEDGE_BASE_ARTICLE:
        return KnowledgeBaseArticleMetaService.getInstance()
            .deleteAndGet(ident, (before, after) -> postDeleteAction.accept(clazz.cast(before)))
            .map(clazz::cast);
      case FILESET:
        return deleteWithCallback(
            ident,
            entityType,
            () -> clazz.cast(FilesetMetaService.getInstance().deleteFilesetAndGet(ident)),
            postDeleteAction);
      case ROLE:
        return deleteWithCallback(
            ident,
            entityType,
            () -> clazz.cast(RoleMetaService.getInstance().deleteRoleAndGet(ident)),
            postDeleteAction);
      default:
        return RelationalBackend.super.deleteAndGet(ident, entityType, clazz, postDeleteAction);
    }
  }

  @Override
  public List<FilesetLocation> listFilesetLocations(
      String metalake,
      @Nullable String catalog,
      @Nullable String schema,
      long afterRowId,
      int limit) {
    return FilesetMetaService.getInstance()
        .listFilesetLocations(metalake, catalog, schema, afterRowId, limit);
  }

  @Override
  public List<FilesetLocation> listFilesetLocationsByPath(
      String metalake, List<StorageLocationPath> paths) {
    return FilesetMetaService.getInstance().listFilesetLocationsByPath(metalake, paths);
  }

  @Override
  public long getMaxFilesetLocationRowId() {
    return FilesetMetaService.getInstance().getMaxFilesetLocationRowId();
  }

  @Override
  public <R> R executeWithMetalakeLock(String metalake, Executable<R, IOException> work)
      throws IOException {
    return MetalakeMetaService.getInstance().executeWithMetalakeLock(metalake, work);
  }

  @Override
  public Optional<SchemaEntity> deleteSchemaAndGet(
      NameIdentifier ident, boolean cascadeFunctions, Consumer<SchemaEntity> postDeleteAction)
      throws IOException {
    return deleteWithCallback(
        ident,
        Entity.EntityType.SCHEMA,
        () -> SchemaMetaService.getInstance().deleteSchemaAndGet(ident, false, cascadeFunctions),
        postDeleteAction);
  }

  @Override
  public int hardDeleteLegacyData(Entity.EntityType entityType, long legacyTimeline)
      throws IOException {
    switch (entityType) {
      case METALAKE:
        return MetalakeMetaService.getInstance()
            .deleteMetalakeMetasByLegacyTimeline(
                legacyTimeline, GARBAGE_COLLECTOR_SINGLE_DELETION_LIMIT);
      case CATALOG:
        return CatalogMetaService.getInstance()
            .deleteCatalogMetasByLegacyTimeline(
                legacyTimeline, GARBAGE_COLLECTOR_SINGLE_DELETION_LIMIT);
      case SCHEMA:
        return SchemaMetaService.getInstance()
            .deleteSchemaMetasByLegacyTimeline(
                legacyTimeline, GARBAGE_COLLECTOR_SINGLE_DELETION_LIMIT);
      case TABLE:
        return TableMetaService.getInstance()
            .deleteTableMetasByLegacyTimeline(
                legacyTimeline, GARBAGE_COLLECTOR_SINGLE_DELETION_LIMIT);
      case FILESET:
        return FilesetMetaService.getInstance()
            .deleteFilesetAndVersionMetasByLegacyTimeline(
                legacyTimeline, GARBAGE_COLLECTOR_SINGLE_DELETION_LIMIT);
      case TOPIC:
        return TopicMetaService.getInstance()
            .deleteTopicMetasByLegacyTimeline(
                legacyTimeline, GARBAGE_COLLECTOR_SINGLE_DELETION_LIMIT);
      case USER:
        return UserMetaService.getInstance()
            .deleteUserMetasByLegacyTimeline(
                legacyTimeline, GARBAGE_COLLECTOR_SINGLE_DELETION_LIMIT);
      case GROUP:
        return GroupMetaService.getInstance()
            .deleteGroupMetasByLegacyTimeline(
                legacyTimeline, GARBAGE_COLLECTOR_SINGLE_DELETION_LIMIT);
      case ROLE:
        return RoleMetaService.getInstance()
            .deleteRoleMetasByLegacyTimeline(
                legacyTimeline, GARBAGE_COLLECTOR_SINGLE_DELETION_LIMIT);
      case GLOSSARY_TERM:
        return GlossaryTermMetaService.getInstance()
            .collect(legacyTimeline, GARBAGE_COLLECTOR_SINGLE_DELETION_LIMIT);
      case TAG:
        return TagMetaService.getInstance()
            .deleteTagMetasByLegacyTimeline(
                legacyTimeline, GARBAGE_COLLECTOR_SINGLE_DELETION_LIMIT);
      case POLICY:
        return PolicyMetaService.getInstance()
            .deletePolicyAndVersionMetasByLegacyTimeline(
                legacyTimeline, GARBAGE_COLLECTOR_SINGLE_DELETION_LIMIT);
      case COLUMN:
        return TableColumnMetaService.getInstance()
            .deleteColumnsByLegacyTimeline(legacyTimeline, GARBAGE_COLLECTOR_SINGLE_DELETION_LIMIT);
      case MODEL:
        return ModelMetaService.getInstance()
            .deleteModelMetasByLegacyTimeline(
                legacyTimeline, GARBAGE_COLLECTOR_SINGLE_DELETION_LIMIT);
      case MODEL_VERSION:
        return ModelVersionMetaService.getInstance()
            .deleteModelVersionMetasByLegacyTimeline(
                legacyTimeline, GARBAGE_COLLECTOR_SINGLE_DELETION_LIMIT);
      case FUNCTION:
        return FunctionMetaService.getInstance()
            .deleteFunctionMetasByLegacyTimeline(
                legacyTimeline, GARBAGE_COLLECTOR_SINGLE_DELETION_LIMIT);
      case TABLE_STATISTIC:
        return StatisticMetaService.getInstance()
            .deleteStatisticsByLegacyTimeline(
                legacyTimeline, GARBAGE_COLLECTOR_SINGLE_DELETION_LIMIT);
      case JOB_TEMPLATE:
        return JobTemplateMetaService.getInstance()
            .deleteJobTemplatesByLegacyTimeline(
                legacyTimeline, GARBAGE_COLLECTOR_SINGLE_DELETION_LIMIT);
      case JOB:
        return JobMetaService.getInstance()
            .deleteJobsByLegacyTimeline(legacyTimeline, GARBAGE_COLLECTOR_SINGLE_DELETION_LIMIT);
      case VIEW:
        return ViewMetaService.getInstance()
            .deleteViewMetasByLegacyTimeline(
                legacyTimeline, GARBAGE_COLLECTOR_SINGLE_DELETION_LIMIT);
      case SEMANTIC_MODEL:
        return SemanticModelMetaService.getInstance()
            .deleteSemanticModelMetasByLegacyTimeline(
                legacyTimeline, GARBAGE_COLLECTOR_SINGLE_DELETION_LIMIT);
      case ONTOLOGY:
      case ONTOLOGY_MAPPING:
        return OntologyMetaService.getInstance()
            .purge(
                entityType == Entity.EntityType.ONTOLOGY_MAPPING,
                legacyTimeline,
                GARBAGE_COLLECTOR_SINGLE_DELETION_LIMIT);
      case DOMAIN:
        return DomainMetaService.getInstance()
            .deleteDomainMetasByLegacyTimeline(
                legacyTimeline, GARBAGE_COLLECTOR_SINGLE_DELETION_LIMIT);
      case KNOWLEDGE_BASE_ARTICLE:
        return KnowledgeBaseArticleMetaService.getInstance()
            .collect(legacyTimeline, GARBAGE_COLLECTOR_SINGLE_DELETION_LIMIT);
      case AUDIT:
        return 0;
      // TODO: Implement hard delete logic for these entity types.

      default:
        throw new IllegalArgumentException(
            "Unsupported entity type when collectAndRemoveLegacyData: " + entityType);
    }
  }

  @Override
  public int softDeleteOrphanedRelations(MetadataObject.Type metadataObjectType, int limit) {
    return OrphanedMetadataObjectRelationService.getInstance()
        .softDeleteOrphanedRelations(metadataObjectType, limit);
  }

  @Override
  public void sweepOrphanedRelations(MetadataObject.Type type, int limit) {
    OrphanedMetadataObjectRelationService.getInstance().sweepOrphanedRelations(type, limit);
  }

  @Override
  public int deleteOldVersionData(Entity.EntityType entityType, long versionRetentionCount)
      throws IOException {
    switch (entityType) {
      case METALAKE:
      case CATALOG:
      case SCHEMA:
      case TABLE:
      case COLUMN:
      case TOPIC:
      case USER:
      case GROUP:
      case AUDIT:
      case ROLE:
      case TAG:
      case MODEL:
      case MODEL_VERSION:
      case TABLE_STATISTIC:
      case JOB_TEMPLATE:
      case JOB:
      case VIEW:
      case KNOWLEDGE_BASE_ARTICLE:
      case DOMAIN:
      case GLOSSARY_TERM:
        // These entity types have not implemented multi-versions, so we can skip.
        return 0;

      case SEMANTIC_MODEL:
        return SemanticModelMetaService.getInstance()
            .deleteSemanticModelVersionsByRetentionCount(
                versionRetentionCount, GARBAGE_COLLECTOR_SINGLE_DELETION_LIMIT);

      case ONTOLOGY:
      case ONTOLOGY_MAPPING:
        return OntologyMetaService.getInstance()
            .retireVersions(
                entityType == Entity.EntityType.ONTOLOGY_MAPPING,
                versionRetentionCount,
                GARBAGE_COLLECTOR_SINGLE_DELETION_LIMIT);

      case FILESET:
        return FilesetMetaService.getInstance()
            .deleteFilesetVersionsByRetentionCount(
                versionRetentionCount, GARBAGE_COLLECTOR_SINGLE_DELETION_LIMIT);

      case POLICY:
        return PolicyMetaService.getInstance()
            .deletePolicyVersionsByRetentionCount(
                versionRetentionCount, GARBAGE_COLLECTOR_SINGLE_DELETION_LIMIT);

      case FUNCTION:
        return FunctionMetaService.getInstance()
            .deleteFunctionVersionsByRetentionCount(
                versionRetentionCount, GARBAGE_COLLECTOR_SINGLE_DELETION_LIMIT);

      default:
        throw new IllegalArgumentException(
            "Unsupported entity type when collectAndRemoveOldVersionData: " + entityType);
    }
  }

  @Override
  public void close() throws IOException {
    SqlSessionFactoryHelper.getInstance().close();
    SQLExceptionConverterFactory.close();

    if (jdbcDatabase != null) {
      jdbcDatabase.close();
    }
  }

  @Override
  public int batchDelete(
      List<Pair<NameIdentifier, Entity.EntityType>> entitiesToDelete, boolean cascade)
      throws IOException {
    if (entitiesToDelete == null || entitiesToDelete.isEmpty()) {
      return 0;
    }
    Preconditions.checkArgument(
        1 == entitiesToDelete.stream().collect(Collectors.groupingBy(Pair::getRight)).size(),
        "All entities must be of the same type for batch delete operation.");
    Entity.EntityType entityType = entitiesToDelete.get(0).getRight();
    switch (entityType) {
      case TABLE_STATISTIC:
        Preconditions.checkArgument(
            cascade, "Batch delete for statistics must be cascade deleted.");
        List<NameIdentifier> deleteIdents =
            entitiesToDelete.stream().map(Pair::getLeft).collect(Collectors.toList());
        int namespaceSize =
            entitiesToDelete.stream()
                .collect(Collectors.groupingBy(ident -> ident.getLeft().namespace()))
                .size();
        Preconditions.checkArgument(
            1 == namespaceSize,
            "All entities must be in the same namespace for batch delete operation.");

        Namespace namespace = deleteIdents.get(0).namespace();
        return StatisticMetaService.getInstance()
            .batchDeleteStatisticPOs(
                NameIdentifier.parse(namespace.toString()),
                TABLE,
                deleteIdents.stream().map(NameIdentifier::name).collect(Collectors.toList()));
      default:
        throw new IllegalArgumentException(
            String.format("Batch delete is not supported for entity type %s", entityType.name()));
    }
  }

  @Override
  public <E extends Entity & HasIdentifier> void batchPut(List<E> entities, boolean overwritten)
      throws IOException, EntityAlreadyExistsException {
    if (entities.isEmpty()) {
      return;
    }

    Preconditions.checkArgument(
        1 == entities.stream().collect(Collectors.groupingBy(Entity::type)).size(),
        "All entities must be of the same type for batchPut operation.");
    Entity.EntityType entityType = entities.get(0).type();

    switch (entityType) {
      case TABLE_STATISTIC:
        Preconditions.checkArgument(overwritten, "Batch put for statistics must be overwritten.");
        List<StatisticEntity> statisticEntities =
            entities.stream().map(e -> (StatisticEntity) e).collect(Collectors.toList());
        Preconditions.checkArgument(
            1 == entities.stream().collect(Collectors.groupingBy(HasIdentifier::namespace)).size(),
            "All entities must be in the same namespace for batchPut operation.");

        StatisticMetaService.getInstance()
            .writeStatisticsWithVersion(
                statisticEntities,
                NameIdentifier.parse(statisticEntities.get(0).namespace().toString()),
                Entity.EntityType.TABLE);
        break;
      default:
        throw new IllegalArgumentException(
            String.format("Batch put is not supported for entity type %s", entityType.name()));
    }
  }

  @Override
  public <E extends Entity & HasIdentifier> List<E> listEntitiesByRelation(
      Type relType, NameIdentifier nameIdentifier, Entity.EntityType identType, boolean allFields)
      throws IOException {
    switch (relType) {
      case OWNER_REL:
        List<E> list = Lists.newArrayList();
        OwnerMetaService.getInstance()
            .getOwner(nameIdentifier, identType)
            .ifPresent(e -> list.add((E) e));
        return list;
      case METADATA_OBJECT_ROLE_REL:
        return (List<E>)
            RoleMetaService.getInstance()
                .listRolesByMetadataObject(nameIdentifier, identType, allFields);
      case ROLE_GROUP_REL:
        if (identType == Entity.EntityType.ROLE) {
          return (List<E>) GroupMetaService.getInstance().listGroupsByRoleIdent(nameIdentifier);
        } else {
          throw new IllegalArgumentException(
              String.format("ROLE_GROUP_REL doesn't support type %s", identType.name()));
        }
      case ROLE_USER_REL:
        if (identType == Entity.EntityType.ROLE) {
          return (List<E>) UserMetaService.getInstance().listUsersByRoleIdent(nameIdentifier);
        } else if (identType == Entity.EntityType.USER) {
          return (List<E>) RoleMetaService.getInstance().listRolesByUserIdent(nameIdentifier);
        } else {
          throw new IllegalArgumentException(
              String.format("ROLE_USER_REL doesn't support type %s", identType.name()));
        }

      case TAG_METADATA_OBJECT_REL:
        if (identType == Entity.EntityType.TAG) {
          return (List<E>)
              TagMetaService.getInstance().listAssociatedMetadataObjectsForTag(nameIdentifier);
        } else {
          return (List<E>)
              TagMetaService.getInstance().listTagsForMetadataObject(nameIdentifier, identType);
        }
      case SEMANTIC_MODEL_SOURCE_REL:
        return (List<E>)
            SemanticModelSourceService.getInstance().listForSource(nameIdentifier, identType);
      case POLICY_TAG_REL:
        return (List<E>)
            PolicyTagRelService.getInstance()
                .listRelations(List.of(nameIdentifier), identType)
                .stream()
                .map(RelationalEntity::targetEntity)
                .collect(Collectors.toList());
      default:
        throw new IllegalArgumentException(
            String.format("Doesn't support the relation type %s", relType));
    }
  }

  @Override
  public List<RelationalEntity<?>> batchListEntitiesByRelation(
      Type relType, List<NameIdentifier> nameIdentifiers, Entity.EntityType identType)
      throws IOException {
    switch (relType) {
      case OWNER_REL:
        return OwnerMetaService.getInstance().batchGetOwner(nameIdentifiers, identType);
      case POLICY_TAG_REL:
        return PolicyTagRelService.getInstance().listRelations(nameIdentifiers, identType);
      case TAG_METADATA_OBJECT_REL:
        return TagMetaService.getInstance().listTagsForMetadataObjects(nameIdentifiers, identType);
      default:
        throw new IllegalArgumentException(
            String.format("Doesn't support the relation type %s", relType));
    }
  }

  @Override
  public void insertDomainWithBackingTag(
      DomainEntity domain, TagValue backingTag, Consumer<LockedDomainState> check)
      throws IOException {
    DomainMetaService.getInstance().insertDomainWithBackingTag(domain, backingTag, check);
  }

  @Override
  public void insertDomainWithNewBackingTag(
      DomainEntity domain, TagEntity backingTag, Consumer<LockedDomainState> check)
      throws IOException {
    DomainMetaService.getInstance().insertDomainWithNewBackingTag(domain, backingTag, check);
  }

  @Override
  public boolean deleteDomain(NameIdentifier ident, Consumer<DomainEntity> check)
      throws IOException {
    return DomainMetaService.getInstance().deleteDomain(ident, check);
  }

  @Override
  public DomainEntity updateDomainBackingTagAndGet(
      NameIdentifier ident,
      @Nullable TagValue backingTag,
      AuditInfo auditInfo,
      Consumer<LockedDomainState> check)
      throws IOException {
    return DomainMetaService.getInstance()
        .updateDomainBackingTagAndGet(ident, backingTag, auditInfo, check);
  }

  @Override
  public DomainEntity setDomainParentAndGet(
      NameIdentifier ident,
      NameIdentifier parentIdent,
      AuditInfo auditInfo,
      Consumer<LockedDomainState> check)
      throws IOException {
    return DomainRelService.getInstance()
        .setDomainParentAndGet(ident, parentIdent, auditInfo, check);
  }

  @Override
  public DomainEntity removeDomainParentAndGet(
      NameIdentifier ident, Consumer<LockedDomainState> check) throws IOException {
    return DomainRelService.getInstance().removeDomainParentAndGet(ident, check);
  }

  @Override
  public DomainEntity updateDomainStatusAndGet(
      NameIdentifier ident,
      Domain.Status status,
      AuditInfo auditInfo,
      Consumer<LockedDomainState> check)
      throws IOException {
    return DomainRelService.getInstance().updateDomainStatusAndGet(ident, status, auditInfo, check);
  }

  @Override
  public Map<Long, List<GenericEntity>> listDomainAssignments(
      String metalake,
      List<DomainEntity> domains,
      Set<MetadataObject.Type> types,
      Map<Long, List<GenericEntity>> selectedAssignments)
      throws IOException {
    return TagMetaService.getInstance()
        .listDomainAssignments(metalake, domains, types, selectedAssignments);
  }

  @Override
  public Map<Long, List<TagEntity>> listDirectTagsByObjectIds(
      String metalake, MetadataObject.Type type, List<Long> objectIds) throws IOException {
    return TagMetaService.getInstance().listDirectTagsByObjectIds(metalake, type, objectIds);
  }

  @Override
  public List<DomainEntity> listDomainsByBackingTagIds(String metalake, List<Long> backingTagIds)
      throws IOException {
    return DomainMetaService.getInstance().listDomainsByBackingTagIds(metalake, backingTagIds);
  }

  @Override
  public DefinitionMemberPage listDefinitionMembers(
      NameIdentifier domain, int limit, int offset, Consumer<DomainEntity> authorize) {
    return DomainMetaService.getInstance().listDefinitionMembers(domain, limit, offset, authorize);
  }

  @Override
  public List<DomainEntity> listSubDomains(NameIdentifier parentIdent) {
    return DomainRelService.getInstance().listSubDomains(parentIdent);
  }

  @Override
  public void insertRelation(
      SupportsRelationOperations.Type relType,
      NameIdentifier srcIdentifier,
      Entity.EntityType srcType,
      NameIdentifier dstIdentifier,
      Entity.EntityType dstType,
      boolean override) {
    switch (relType) {
      case OWNER_REL:
        OwnerMetaService.getInstance().setOwner(srcIdentifier, srcType, dstIdentifier, dstType);
        break;
      default:
        throw new IllegalArgumentException(
            String.format("Doesn't support the relation type %s", relType));
    }
  }

  @Override
  public void batchInsertRelations(
      Type relType,
      List<NameIdentifier> srcIdentifiers,
      Entity.EntityType srcType,
      NameIdentifier dstIdentifier,
      Entity.EntityType dstType,
      boolean override)
      throws IOException {
    if (srcIdentifiers == null || srcIdentifiers.isEmpty()) {
      return;
    }
    switch (relType) {
      case OWNER_REL:
        OwnerMetaService.getInstance()
            .batchSetOwners(srcIdentifiers, srcType, dstIdentifier, dstType);
        break;
      default:
        throw new IllegalArgumentException(
            String.format("Doesn't support batch insert for the relation type %s", relType));
    }
  }

  @Override
  public <E extends Entity & HasIdentifier> List<E> updateEntityRelations(
      Type relType,
      NameIdentifier srcEntityIdent,
      Entity.EntityType srcEntityType,
      NameIdentifier[] destEntitiesToAdd,
      NameIdentifier[] destEntitiesToRemove)
      throws IOException, NoSuchEntityException, EntityAlreadyExistsException {
    switch (relType) {
      case TAG_METADATA_OBJECT_REL:
        return (List<E>)
            TagMetaService.getInstance()
                .associateTagsWithMetadataObject(
                    srcEntityIdent, srcEntityType, destEntitiesToAdd, destEntitiesToRemove);
      default:
        throw new IllegalArgumentException(
            String.format("Doesn't support the relation type %s", relType));
    }
  }

  @Override
  public <E extends Entity & HasIdentifier> List<E> listEntitiesByRelation(RelationQuery query)
      throws IOException {
    if (query.anchorId().isPresent()) {
      Preconditions.checkArgument(
          query.relationType() == SupportsRelationOperations.Type.TAG_METADATA_OBJECT_REL
              && query.anchorEntityType() == Entity.EntityType.TAG,
          "ID anchor is only supported when listing metadata objects for a tag");
      return (List<E>)
          TagMetaService.getInstance()
              .listAssociatedMetadataObjectsForTagId(
                  query
                      .anchorMetalake()
                      .orElseThrow(() -> new IllegalArgumentException("Missing anchor metalake")),
                  query.anchorId().get(),
                  query.relationValue().orElse(null));
    }
    if (!query.relationValue().isPresent()) {
      return listEntitiesByRelation(
          query.relationType(),
          query.anchorIdentifier(),
          query.anchorEntityType(),
          query.allFields());
    }

    switch (query.relationType()) {
      case TAG_METADATA_OBJECT_REL:
        Preconditions.checkArgument(
            query.anchorEntityType() == Entity.EntityType.TAG,
            "Relation value filter is only supported when listing metadata objects for a tag");
        return (List<E>)
            TagMetaService.getInstance()
                .listAssociatedMetadataObjectsForTag(
                    query.anchorIdentifier(), query.relationValue().get());
      default:
        throw new IllegalArgumentException(
            String.format(
                "Relation value filter is not supported for relation type %s",
                query.relationType()));
    }
  }

  @Override
  public <E extends Entity & HasIdentifier> List<E> updateEntityRelations(RelationUpdate update)
      throws IOException, NoSuchEntityException, EntityAlreadyExistsException {
    switch (update.relationType()) {
      case TAG_METADATA_OBJECT_REL:
        return (List<E>)
            TagMetaService.getInstance()
                .associateTagValuesWithMetadataObject(
                    update.sourceIdentifier(),
                    update.sourceEntityType(),
                    toTagValues(update.targetsToAdd()),
                    toTagValues(update.targetsToRemove()),
                    update.auditInfo().orElse(null));
      case POLICY_TAG_REL:
        Preconditions.checkArgument(
            update.sourceEntityType() == Entity.EntityType.TAG,
            "Policy-to-tag relation updates must use a tag as the source entity");
        return (List<E>)
            PolicyTagRelService.getInstance()
                .updateRelations(
                    update.sourceIdentifier(),
                    update.targetsToAdd(),
                    update.targetsToRemove(),
                    update.auditInfo().orElse(null));
      default:
        Preconditions.checkArgument(
            !update.hasRelationValues(),
            "Relation values are not supported for relation type %s",
            update.relationType());
        return updateEntityRelations(
            update.relationType(),
            update.sourceIdentifier(),
            update.sourceEntityType(),
            toNameIdentifiers(update.targetsToAdd()),
            toNameIdentifiers(update.targetsToRemove()));
    }
  }

  @Override
  public <E extends Entity & HasIdentifier> RelationUpdateResult<E> updateEntityRelationsWithResult(
      RelationUpdate update)
      throws IOException, NoSuchEntityException, EntityAlreadyExistsException {
    if (update.relationType() == SupportsRelationOperations.Type.TAG_METADATA_OBJECT_REL) {
      return (RelationUpdateResult<E>)
          TagMetaService.getInstance()
              .associateTagValuesWithMetadataObjectWithResult(
                  update.sourceIdentifier(),
                  update.sourceEntityType(),
                  toTagValues(update.targetsToAdd()),
                  toTagValues(update.targetsToRemove()),
                  update.auditInfo().orElse(null));
    }
    return RelationUpdateResult.withoutChanges(this.<E>updateEntityRelations(update));
  }

  private boolean deleteWithChangeLog(
      NameIdentifier ident, Entity.EntityType entityType, Executable<Boolean, IOException> delete)
      throws IOException {
    boolean transactionOwner = !SessionUtils.isInTransaction();
    if (transactionOwner) {
      SessionUtils.beginTransaction();
    }
    boolean committed = false;
    try {
      boolean deleted = delete.execute();
      if (deleted) {
        EntityChangeLogWriter.append(ident, entityType, OperateType.DROP);
      }
      if (transactionOwner) {
        SessionUtils.commitTransaction();
      }
      committed = true;
      return deleted;
    } finally {
      if (transactionOwner && !committed) {
        SessionUtils.rollbackTransaction();
      }
    }
  }

  private <E extends Entity & HasIdentifier> Optional<E> deleteWithCallback(
      NameIdentifier ident,
      Entity.EntityType entityType,
      Supplier<E> deleteAction,
      Consumer<E> postDeleteAction) {
    boolean transactionOwner = !SessionUtils.isInTransaction();
    if (transactionOwner) {
      SessionUtils.beginTransaction();
    }
    boolean committed = false;
    try {
      E deletedEntity;
      try {
        deletedEntity = deleteAction.get();
      } catch (NoSuchEntityException e) {
        // Only the delete itself may report the entity as missing. A NoSuchEntityException from
        // any later step means the delete did happen and something else failed, which must not be
        // reported to the caller as "there was nothing to delete".
        return Optional.empty();
      }
      EntityChangeLogWriter.append(ident, entityType, OperateType.DROP);
      // Run external cleanup while the metadata delete can still be rolled back. The callback uses
      // the same snapshot whose OCC token won above, so it cannot act on stale locations.
      postDeleteAction.accept(deletedEntity);
      if (transactionOwner) {
        SessionUtils.commitTransaction();
      }
      committed = true;
      return Optional.of(deletedEntity);
    } finally {
      if (transactionOwner && !committed) {
        SessionUtils.rollbackTransaction();
      }
    }
  }

  private static NameIdentifier[] toNameIdentifiers(RelationEdgeTarget[] relationTargets) {
    if (relationTargets == null) {
      return null;
    }

    return Arrays.stream(relationTargets)
        .map(RelationEdgeTarget::nameIdentifier)
        .toArray(NameIdentifier[]::new);
  }

  private static TagValue[] toTagValues(RelationEdgeTarget[] relationTargets) {
    if (relationTargets == null) {
      return null;
    }

    return Arrays.stream(relationTargets).map(JDBCBackend::toTagValue).toArray(TagValue[]::new);
  }

  private static TagValue toTagValue(RelationEdgeTarget relationTarget) {
    Preconditions.checkArgument(
        relationTarget.entityType() == Entity.EntityType.TAG,
        "Relation target type must be TAG for tag metadata object relations, but is %s",
        relationTarget.entityType());
    return relationTarget
        .relationValue()
        .map(value -> TagValue.of(relationTarget.nameIdentifier().name(), value))
        .orElseGet(() -> TagValue.noValue(relationTarget.nameIdentifier().name()));
  }

  @Override
  public <E extends Entity & HasIdentifier> E getEntityByRelation(
      Type relType,
      NameIdentifier srcIdentifier,
      Entity.EntityType srcType,
      NameIdentifier destEntityIdent)
      throws IOException, NoSuchEntityException {
    switch (relType) {
      case TAG_METADATA_OBJECT_REL:
        return (E)
            TagMetaService.getInstance()
                .getTagForMetadataObject(srcIdentifier, srcType, destEntityIdent);
      case POLICY_TAG_REL:
        return (E)
            PolicyTagRelService.getInstance()
                .listRelations(List.of(srcIdentifier), srcType)
                .stream()
                .filter(
                    relation -> relation.targetEntity().nameIdentifier().equals(destEntityIdent))
                .map(RelationalEntity::targetEntity)
                .findFirst()
                .orElseThrow(
                    () ->
                        new NoSuchEntityException(
                            NoSuchEntityException.NO_SUCH_ENTITY_MESSAGE,
                            srcType == Entity.EntityType.TAG ? "policy" : "tag",
                            destEntityIdent.name()));
      default:
        throw new IllegalArgumentException(
            String.format("Doesn't support the relation type %s", relType));
    }
  }

  public enum JDBCBackendType {
    H2(true),
    MYSQL(false),
    POSTGRESQL(false);

    private final boolean embedded;

    JDBCBackendType(boolean embedded) {
      this.embedded = embedded;
    }

    public static JDBCBackendType fromURI(String jdbcURI) {
      if (jdbcURI.startsWith("jdbc:h2")) {
        return JDBCBackendType.H2;
      } else if (jdbcURI.startsWith("jdbc:mysql")) {
        return JDBCBackendType.MYSQL;
      } else if (jdbcURI.startsWith("jdbc:postgresql")) {
        return JDBCBackendType.POSTGRESQL;
      } else {
        throw new IllegalArgumentException("Unknown JDBC URI: " + jdbcURI);
      }
    }

    public static JDBCBackendType fromString(String jdbcType) {
      switch (jdbcType) {
        case "h2":
          return JDBCBackendType.H2;
        case "mysql":
          return JDBCBackendType.MYSQL;
        case "postgresql":
          return JDBCBackendType.POSTGRESQL;
        default:
          throw new IllegalArgumentException("Unknown JDBC type: " + jdbcType);
      }
    }
  }

  private <E extends Entity & HasIdentifier> void insertEntity(E e, boolean overwritten)
      throws EntityAlreadyExistsException, IOException {
    if (e instanceof BaseMetalake) {
      MetalakeMetaService.getInstance().insertMetalake((BaseMetalake) e, overwritten);
    } else if (e instanceof CatalogEntity) {
      CatalogMetaService.getInstance().insertCatalog((CatalogEntity) e, overwritten);
    } else if (e instanceof SchemaEntity) {
      SchemaMetaService.getInstance().insertSchema((SchemaEntity) e, overwritten);
    } else if (e instanceof TableEntity) {
      TableMetaService.getInstance().insertTable((TableEntity) e, overwritten);
    } else if (e instanceof FilesetEntity) {
      FilesetMetaService.getInstance().insertFileset((FilesetEntity) e, overwritten);
    } else if (e instanceof TopicEntity) {
      TopicMetaService.getInstance().insertTopic((TopicEntity) e, overwritten);
    } else if (e instanceof UserEntity) {
      UserMetaService.getInstance().insertUser((UserEntity) e, overwritten);
    } else if (e instanceof RoleEntity) {
      RoleMetaService.getInstance().insertRole((RoleEntity) e, overwritten);
    } else if (e instanceof GroupEntity) {
      GroupMetaService.getInstance().insertGroup((GroupEntity) e, overwritten);
    } else if (e instanceof GlossaryTermEntity) {
      GlossaryTermMetaService.getInstance().insert((GlossaryTermEntity) e, overwritten);
    } else if (e instanceof KnowledgeBaseArticleEntity) {
      KnowledgeBaseArticleMetaService.getInstance()
          .insert((KnowledgeBaseArticleEntity) e, overwritten);
    } else if (e instanceof TagEntity) {
      TagMetaService.getInstance().insertTag((TagEntity) e, overwritten);
    } else if (e instanceof ModelEntity) {
      ModelMetaService.getInstance().insertModel((ModelEntity) e, overwritten);
    } else if (e instanceof ModelVersionEntity) {
      if (overwritten) {
        LOG.warn(
            "'overwritten' is not supported for model version meta, ignoring this flag and "
                + "inserting the new model version.");
      }
      ModelVersionMetaService.getInstance().insertModelVersion((ModelVersionEntity) e);
    } else if (e instanceof FunctionEntity) {
      FunctionMetaService.getInstance().insertFunction((FunctionEntity) e, overwritten);
    } else if (e instanceof PolicyEntity) {
      PolicyMetaService.getInstance().insertPolicy((PolicyEntity) e, overwritten);
    } else if (e instanceof JobTemplateEntity) {
      JobTemplateMetaService.getInstance().insertJobTemplate((JobTemplateEntity) e, overwritten);
    } else if (e instanceof DomainEntity) {
      DomainMetaService.getInstance().insertDomain((DomainEntity) e, overwritten);
    } else if (e instanceof JobEntity) {
      JobMetaService.getInstance().insertJob((JobEntity) e, overwritten);
    } else if (e instanceof ViewEntity) {
      ViewMetaService.getInstance().insertView((ViewEntity) e, overwritten);
    } else if (e instanceof SemanticModelEntity) {
      SemanticModelMetaService.getInstance()
          .insertSemanticModel((SemanticModelEntity) e, overwritten);
    } else if (e instanceof GenericEntity) {
      GenericEntity genericEntity = (GenericEntity) e;
      throw new UnsupportedEntityTypeException(
          "Unsupported entity type: %s for insert operation", genericEntity.type());
    } else {
      throw new UnsupportedEntityTypeException(
          "Unsupported entity type: %s for insert operation", e.getClass());
    }
  }

  private <E extends Entity & HasIdentifier> E updateEntity(
      NameIdentifier ident, Entity.EntityType entityType, Function<E, E> updater)
      throws IOException, NoSuchEntityException, EntityAlreadyExistsException {
    switch (entityType) {
      case METALAKE:
        return (E) MetalakeMetaService.getInstance().updateMetalake(ident, updater);
      case CATALOG:
        return (E) CatalogMetaService.getInstance().updateCatalog(ident, updater);
      case SCHEMA:
        return (E) SchemaMetaService.getInstance().updateSchema(ident, updater);
      case TABLE:
        return (E) TableMetaService.getInstance().updateTable(ident, updater);
      case FILESET:
        return (E) FilesetMetaService.getInstance().updateFileset(ident, updater);
      case TOPIC:
        return (E) TopicMetaService.getInstance().updateTopic(ident, updater);
      case USER:
        return (E) UserMetaService.getInstance().updateUser(ident, updater);
      case GROUP:
        return (E) GroupMetaService.getInstance().updateGroup(ident, updater);
      case ROLE:
        return (E) RoleMetaService.getInstance().updateRole(ident, updater);
      case GLOSSARY_TERM:
        return (E) GlossaryTermMetaService.getInstance().update(ident, updater);
      case KNOWLEDGE_BASE_ARTICLE:
        return (E) KnowledgeBaseArticleMetaService.getInstance().update(ident, updater);
      case TAG:
        return (E) TagMetaService.getInstance().updateTag(ident, updater);
      case MODEL:
        return (E) ModelMetaService.getInstance().updateModel(ident, updater);
      case MODEL_VERSION:
        return (E) ModelVersionMetaService.getInstance().updateModelVersion(ident, updater);
      case FUNCTION:
        return (E) FunctionMetaService.getInstance().updateFunction(ident, updater);
      case POLICY:
        return (E) PolicyMetaService.getInstance().updatePolicy(ident, updater);
      case JOB_TEMPLATE:
        return (E) JobTemplateMetaService.getInstance().updateJobTemplate(ident, updater);
      case DOMAIN:
        return (E) DomainMetaService.getInstance().updateDomain(ident, updater);
      case JOB:
        return (E) JobMetaService.getInstance().updateJob(ident, updater);
      case VIEW:
        return (E) ViewMetaService.getInstance().updateView(ident, updater);
      case SEMANTIC_MODEL:
        return (E) SemanticModelMetaService.getInstance().updateSemanticModel(ident, updater);
      default:
        throw new UnsupportedEntityTypeException(
            "Unsupported entity type: %s for update operation", entityType);
    }
  }

  private boolean deleteEntity(NameIdentifier ident, Entity.EntityType entityType, boolean cascade)
      throws IOException {
    switch (entityType) {
      case METALAKE:
        return MetalakeMetaService.getInstance().deleteMetalake(ident, cascade);
      case CATALOG:
        return CatalogMetaService.getInstance().deleteCatalog(ident, cascade);
      case SCHEMA:
        return SchemaMetaService.getInstance().deleteSchema(ident, cascade);
      case TABLE:
        return TableMetaService.getInstance().deleteTable(ident);
      case FILESET:
        return FilesetMetaService.getInstance().deleteFileset(ident);
      case TOPIC:
        return TopicMetaService.getInstance().deleteTopic(ident);
      case USER:
        return UserMetaService.getInstance().deleteUser(ident);
      case GROUP:
        return GroupMetaService.getInstance().deleteGroup(ident);
      case ROLE:
        return RoleMetaService.getInstance().deleteRole(ident);
      case GLOSSARY_TERM:
        return GlossaryTermMetaService.getInstance().delete(ident);
      case KNOWLEDGE_BASE_ARTICLE:
        return KnowledgeBaseArticleMetaService.getInstance().delete(ident);
      case TAG:
        return TagMetaService.getInstance().deleteTag(ident);
      case MODEL:
        return ModelMetaService.getInstance().deleteModel(ident);
      case MODEL_VERSION:
        return ModelVersionMetaService.getInstance().deleteModelVersion(ident);
      case FUNCTION:
        return FunctionMetaService.getInstance().deleteFunction(ident);
      case POLICY:
        return PolicyMetaService.getInstance().deletePolicy(ident);
      case JOB_TEMPLATE:
        return JobTemplateMetaService.getInstance().deleteJobTemplate(ident);
      case DOMAIN:
        return DomainMetaService.getInstance().deleteDomain(ident);
      case JOB:
        return JobMetaService.getInstance().deleteJob(ident);
      case VIEW:
        return ViewMetaService.getInstance().deleteView(ident);
      case SEMANTIC_MODEL:
        return SemanticModelMetaService.getInstance().deleteSemanticModel(ident);
      default:
        throw new UnsupportedEntityTypeException(
            "Unsupported entity type: %s for delete operation", entityType);
    }
  }

  private static boolean shouldRecordEntityDrop(Entity.EntityType entityType) {
    // Functions bypass the Entity Store cache, but their drops must still invalidate JCasbin's
    // name-to-ID cache on peer nodes.
    return BaseEntityCache.isCacheable(entityType) || entityType == Entity.EntityType.FUNCTION;
  }

  /** Start JDBC database if necessary. For example, start the H2 database if the backend is H2. */
  private static JDBCDatabase startJDBCDatabaseIfNecessary(Config config) {
    String jdbcUrl = config.get(Configs.ENTITY_RELATIONAL_JDBC_BACKEND_URL);
    JDBCBackendType jdbcBackendType = JDBCBackendType.fromURI(jdbcUrl);

    // Not an embedded database.
    if (!jdbcBackendType.embedded) {
      return null;
    }

    try {
      JDBCDatabase jdbcDatabase =
          (JDBCDatabase)
              Class.forName(EMBEDDED_JDBC_DATABASE_MAP.get(jdbcBackendType))
                  .getDeclaredConstructor()
                  .newInstance();
      jdbcDatabase.initialize(config);
      return jdbcDatabase;
    } catch (Exception e) {
      throw new RuntimeException("Failed to create and initialize JDBCBackend.", e);
    }
  }
}
