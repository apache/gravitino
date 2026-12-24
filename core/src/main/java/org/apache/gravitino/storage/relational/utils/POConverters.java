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

package org.apache.gravitino.storage.relational.utils;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.Audit;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityFieldLimits;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.authorization.Privilege;
import org.apache.gravitino.authorization.Privileges;
import org.apache.gravitino.authorization.SecurableObject;
import org.apache.gravitino.authorization.SecurableObjects;
import org.apache.gravitino.dto.rel.DistributionDTO;
import org.apache.gravitino.dto.rel.SortOrderDTO;
import org.apache.gravitino.dto.rel.expressions.FunctionArg;
import org.apache.gravitino.dto.rel.indexes.IndexDTO;
import org.apache.gravitino.dto.rel.partitioning.Partitioning;
import org.apache.gravitino.dto.util.DTOConverters;
import org.apache.gravitino.file.Fileset;
import org.apache.gravitino.json.JsonUtils;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.BaseMetalake;
import org.apache.gravitino.meta.CatalogEntity;
import org.apache.gravitino.meta.ColumnEntity;
import org.apache.gravitino.meta.FilesetEntity;
import org.apache.gravitino.meta.GroupEntity;
import org.apache.gravitino.meta.ModelEntity;
import org.apache.gravitino.meta.ModelVersionEntity;
import org.apache.gravitino.meta.PolicyEntity;
import org.apache.gravitino.meta.RoleEntity;
import org.apache.gravitino.meta.SchemaEntity;
import org.apache.gravitino.meta.SchemaVersion;
import org.apache.gravitino.meta.TableEntity;
import org.apache.gravitino.meta.TagEntity;
import org.apache.gravitino.meta.TopicEntity;
import org.apache.gravitino.meta.UserEntity;
import org.apache.gravitino.policy.AccessControlContent;
import org.apache.gravitino.policy.Policy;
import org.apache.gravitino.policy.PolicyContent;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.expressions.Expression;
import org.apache.gravitino.rel.types.Type;
import org.apache.gravitino.storage.relational.po.CatalogPO;
import org.apache.gravitino.storage.relational.po.ColumnPO;
import org.apache.gravitino.storage.relational.po.ExtendedGroupPO;
import org.apache.gravitino.storage.relational.po.ExtendedUserPO;
import org.apache.gravitino.storage.relational.po.FilesetPO;
import org.apache.gravitino.storage.relational.po.FilesetVersionPO;
import org.apache.gravitino.storage.relational.po.GroupPO;
import org.apache.gravitino.storage.relational.po.GroupRoleRelPO;
import org.apache.gravitino.storage.relational.po.MetalakePO;
import org.apache.gravitino.storage.relational.po.ModelPO;
import org.apache.gravitino.storage.relational.po.ModelVersionAliasRelPO;
import org.apache.gravitino.storage.relational.po.ModelVersionPO;
import org.apache.gravitino.storage.relational.po.OwnerRelPO;
import org.apache.gravitino.storage.relational.po.PolicyPO;
import org.apache.gravitino.storage.relational.po.PolicyRoleRelPO;
import org.apache.gravitino.storage.relational.po.PolicyVersionPO;
import org.apache.gravitino.storage.relational.po.RolePO;
import org.apache.gravitino.storage.relational.po.SchemaPO;
import org.apache.gravitino.storage.relational.po.SecurableObjectPO;
import org.apache.gravitino.storage.relational.po.TablePO;
import org.apache.gravitino.storage.relational.po.TagMetadataObjectRelPO;
import org.apache.gravitino.storage.relational.po.TagPO;
import org.apache.gravitino.storage.relational.po.TopicPO;
import org.apache.gravitino.storage.relational.po.UserPO;
import org.apache.gravitino.storage.relational.po.UserRoleRelPO;
import org.apache.gravitino.tag.TagValueConstraint;
import org.apache.gravitino.utils.PrincipalUtils;

/** POConverters is a utility class to convert PO to Base and vice versa. */
public class POConverters {
  public static final long INIT_VERSION = 1L;
  public static final long DEFAULT_DELETED_AT = 0L;

  private POConverters() {}

  /**
   * Initialize MetalakePO
   *
   * @param baseMetalake BaseMetalake object
   * @return MetalakePO object with version initialized
   */
  public static MetalakePO initializeMetalakePOWithVersion(BaseMetalake baseMetalake) {
    try {
      return MetalakePO.builder()
          .withMetalakeId(baseMetalake.id())
          .withMetalakeName(baseMetalake.name())
          .withMetalakeComment(baseMetalake.comment())
          .withProperties(JsonUtils.anyFieldMapper().writeValueAsString(baseMetalake.properties()))
          .withAuditInfo(JsonUtils.anyFieldMapper().writeValueAsString(baseMetalake.auditInfo()))
          .withSchemaVersion(
              JsonUtils.anyFieldMapper().writeValueAsString(baseMetalake.getVersion()))
          .withCurrentVersion(INIT_VERSION)
          .withLastVersion(INIT_VERSION)
          .withDeletedAt(DEFAULT_DELETED_AT)
          .build();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to serialize json object:", e);
    }
  }

  /**
   * Update MetalakePO version
   *
   * @param oldMetalakePO the old MetalakePO object
   * @param newMetalake the new BaseMetalake object
   * @return MetalakePO object with updated version
   */
  public static MetalakePO updateMetalakePOWithVersion(
      MetalakePO oldMetalakePO, BaseMetalake newMetalake) {
    // Every update moves the version forward, even when nothing else changes. The version is what
    // the UPDATE compares against, so a version that stands still would let two servers overwrite
    // each other. Both columns get the same value because a metalake keeps no old versions to
    // address, unlike a fileset.
    Long nextVersion = oldMetalakePO.getCurrentVersion() + 1;
    try {
      return MetalakePO.builder()
          .withMetalakeId(newMetalake.id())
          .withMetalakeName(newMetalake.name())
          .withMetalakeComment(newMetalake.comment())
          .withProperties(JsonUtils.anyFieldMapper().writeValueAsString(newMetalake.properties()))
          .withAuditInfo(JsonUtils.anyFieldMapper().writeValueAsString(newMetalake.auditInfo()))
          .withSchemaVersion(
              JsonUtils.anyFieldMapper().writeValueAsString(newMetalake.getVersion()))
          .withCurrentVersion(nextVersion)
          .withLastVersion(nextVersion)
          .withDeletedAt(DEFAULT_DELETED_AT)
          .build();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to serialize json object:", e);
    }
  }

  /**
   * Convert {@link MetalakePO} to {@link BaseMetalake}
   *
   * @param metalakePO MetalakePO object
   * @return BaseMetalake object from MetalakePO object
   */
  public static BaseMetalake fromMetalakePO(MetalakePO metalakePO) {
    try {
      return BaseMetalake.builder()
          .withId(metalakePO.getMetalakeId())
          .withName(metalakePO.getMetalakeName())
          .withComment(metalakePO.getMetalakeComment())
          .withProperties(
              JsonUtils.anyFieldMapper().readValue(metalakePO.getProperties(), Map.class))
          .withAuditInfo(
              JsonUtils.anyFieldMapper().readValue(metalakePO.getAuditInfo(), AuditInfo.class))
          .withVersion(
              JsonUtils.anyFieldMapper()
                  .readValue(metalakePO.getSchemaVersion(), SchemaVersion.class))
          .build();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to deserialize json object:", e);
    }
  }

  /**
   * Convert list of {@link MetalakePO} to list of {@link BaseMetalake}
   *
   * @param metalakePOs list of MetalakePO objects
   * @return list of BaseMetalake objects from list of MetalakePO objects
   */
  public static List<BaseMetalake> fromMetalakePOs(List<MetalakePO> metalakePOs) {
    return metalakePOs.stream().map(POConverters::fromMetalakePO).collect(Collectors.toList());
  }

  /**
   * Initialize CatalogPO
   *
   * @param catalogEntity the {@link CatalogEntity} containing source metadata for the catalog
   * @param metalakeId the identifier of the metalake environment to which this catalog belongs
   * @return {@link CatalogPO} object with version initialized
   * @throws RuntimeException if JSON serialization of the entity fails
   */
  public static CatalogPO initializeCatalogPOWithVersion(
      CatalogEntity catalogEntity, Long metalakeId) {
    try {
      return CatalogPO.builder()
          .withCatalogId(catalogEntity.id())
          .withCatalogName(catalogEntity.name())
          .withMetalakeId(metalakeId)
          .withType(catalogEntity.getType().name())
          .withProvider(catalogEntity.getProvider())
          .withCatalogComment(catalogEntity.getComment())
          .withProperties(
              JsonUtils.anyFieldMapper().writeValueAsString(catalogEntity.getProperties()))
          .withAuditInfo(JsonUtils.anyFieldMapper().writeValueAsString(catalogEntity.auditInfo()))
          .withCurrentVersion(INIT_VERSION)
          .withLastVersion(INIT_VERSION)
          .withDeletedAt(DEFAULT_DELETED_AT)
          .build();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to serialize json object:", e);
    }
  }

  /**
   * Update CatalogPO version
   *
   * @param oldCatalogPO the existing {@link CatalogPO} containing the version to preserve
   * @param newCatalog the {@link CatalogEntity} with updated catalog metadata
   * @param metalakeId the identifier of the metalake environment for this catalog
   * @return {@code CatalogPO} object with updated version
   * @throws RuntimeException if JSON serialization of the entity fails
   */
  public static CatalogPO updateCatalogPOWithVersion(
      CatalogPO oldCatalogPO, CatalogEntity newCatalog, Long metalakeId) {
    // Every update moves the version forward, even when nothing else changes. The version is what
    // the UPDATE compares against, so a version that stands still would let two servers overwrite
    // each other. Both columns get the same value because a catalog keeps no old versions to
    // address, unlike a fileset.
    Long nextVersion = oldCatalogPO.getCurrentVersion() + 1;
    try {
      return CatalogPO.builder()
          .withCatalogId(newCatalog.id())
          .withCatalogName(newCatalog.name())
          .withMetalakeId(metalakeId)
          .withType(newCatalog.getType().name())
          .withProvider(newCatalog.getProvider())
          .withCatalogComment(newCatalog.getComment())
          .withProperties(JsonUtils.anyFieldMapper().writeValueAsString(newCatalog.getProperties()))
          .withAuditInfo(JsonUtils.anyFieldMapper().writeValueAsString(newCatalog.auditInfo()))
          .withCurrentVersion(nextVersion)
          .withLastVersion(nextVersion)
          .withDeletedAt(DEFAULT_DELETED_AT)
          .build();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to serialize json object:", e);
    }
  }

  /**
   * Convert {@link CatalogPO} to {@link CatalogEntity}
   *
   * @param catalogPO CatalogPO object to be converted
   * @param namespace Namespace object to be associated with the catalog
   * @return CatalogEntity object from CatalogPO object
   */
  public static CatalogEntity fromCatalogPO(CatalogPO catalogPO, Namespace namespace) {
    try {
      return CatalogEntity.builder()
          .withId(catalogPO.getCatalogId())
          .withName(catalogPO.getCatalogName())
          .withNamespace(namespace)
          .withType(Catalog.Type.valueOf(catalogPO.getType()))
          .withProvider(catalogPO.getProvider())
          .withComment(catalogPO.getCatalogComment())
          .withProperties(
              JsonUtils.anyFieldMapper().readValue(catalogPO.getProperties(), Map.class))
          .withAuditInfo(
              JsonUtils.anyFieldMapper().readValue(catalogPO.getAuditInfo(), AuditInfo.class))
          .build();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to deserialize json object:", e);
    }
  }

  /**
   * Convert list of {@link CatalogPO} to list of {@link CatalogEntity}
   *
   * @param catalogPOs list of CatalogPO objects
   * @param namespace Namespace object to be associated with the catalog
   * @return list of CatalogEntity objects from list of CatalogPO objects
   */
  public static List<CatalogEntity> fromCatalogPOs(
      List<CatalogPO> catalogPOs, Namespace namespace) {
    return catalogPOs.stream()
        .map(catalogPO -> POConverters.fromCatalogPO(catalogPO, namespace))
        .collect(Collectors.toList());
  }

  /**
   * Initialize SchemaPO
   *
   * @param schemaEntity the {@link SchemaEntity} containing source data for the PO object
   * @param builder the {@link SchemaPO.Builder} used to assemble the {@link SchemaPO}
   * @return {@code CatalogPO} object with version initialized
   * @throws RuntimeException if JSON serialization of the entity fails
   */
  public static SchemaPO initializeSchemaPOWithVersion(
      SchemaEntity schemaEntity, SchemaPO.Builder builder) {
    try {
      return builder
          .withSchemaId(schemaEntity.id())
          .withSchemaName(schemaEntity.name())
          .withSchemaComment(schemaEntity.comment())
          .withProperties(JsonUtils.anyFieldMapper().writeValueAsString(schemaEntity.properties()))
          .withAuditInfo(JsonUtils.anyFieldMapper().writeValueAsString(schemaEntity.auditInfo()))
          .withCurrentVersion(INIT_VERSION)
          .withLastVersion(INIT_VERSION)
          .withDeletedAt(DEFAULT_DELETED_AT)
          .build();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to serialize json object:", e);
    }
  }

  /**
   * Update SchemaPO version
   *
   * @param oldSchemaPO the old SchemaPO object
   * @param newSchema the new SchemaEntity object
   * @return SchemaPO object with updated version
   */
  public static SchemaPO updateSchemaPOWithVersion(SchemaPO oldSchemaPO, SchemaEntity newSchema) {
    // Every update moves the version forward, even when nothing else changes. The version is what
    // the UPDATE compares against, so a version that stands still would let two servers overwrite
    // each other. Both columns get the same value because a schema keeps no old versions to
    // address, unlike a fileset.
    Long nextVersion = oldSchemaPO.getCurrentVersion() + 1;
    try {
      return SchemaPO.builder()
          .withSchemaId(oldSchemaPO.getSchemaId())
          .withSchemaName(newSchema.name())
          .withMetalakeId(oldSchemaPO.getMetalakeId())
          .withCatalogId(oldSchemaPO.getCatalogId())
          .withSchemaComment(newSchema.comment())
          .withProperties(JsonUtils.anyFieldMapper().writeValueAsString(newSchema.properties()))
          .withAuditInfo(JsonUtils.anyFieldMapper().writeValueAsString(newSchema.auditInfo()))
          .withCurrentVersion(nextVersion)
          .withLastVersion(nextVersion)
          .withDeletedAt(DEFAULT_DELETED_AT)
          .build();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to serialize json object:", e);
    }
  }

  /**
   * Convert {@link SchemaPO} to {@link SchemaEntity}
   *
   * @param schemaPO SchemaPO object to be converted
   * @param namespace Namespace object to be associated with the schema
   * @return SchemaEntity object from SchemaPO object
   */
  public static SchemaEntity fromSchemaPO(SchemaPO schemaPO, Namespace namespace) {
    try {
      return SchemaEntity.builder()
          .withId(schemaPO.getSchemaId())
          .withName(schemaPO.getSchemaName())
          .withNamespace(namespace)
          .withComment(schemaPO.getSchemaComment())
          .withProperties(JsonUtils.anyFieldMapper().readValue(schemaPO.getProperties(), Map.class))
          .withAuditInfo(
              JsonUtils.anyFieldMapper().readValue(schemaPO.getAuditInfo(), AuditInfo.class))
          .build();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to deserialize json object:", e);
    }
  }

  /**
   * Convert list of {@link SchemaPO} to list of {@link SchemaEntity}
   *
   * @param schemaPOs list of SchemaPO objects
   * @param namespace Namespace object to be associated with the schema
   * @return list of SchemaEntity objects from list of SchemaPO objects
   */
  public static List<SchemaEntity> fromSchemaPOs(List<SchemaPO> schemaPOs, Namespace namespace) {
    return schemaPOs.stream()
        .map(schemaPO -> POConverters.fromSchemaPO(schemaPO, namespace))
        .collect(Collectors.toList());
  }

  /**
   * Initialize TablePO
   *
   * @param tableEntity the {@link TableEntity} containing source data for the PO object
   * @param builder the {@link TablePO.Builder} used to assemble the {@link TablePO}
   * @return {@code TablePO} object with version initialized
   * @throws RuntimeException if JSON serialization of the entity fails
   */
  public static TablePO initializeTablePOWithVersion(
      TableEntity tableEntity, TablePO.Builder builder) {
    try {
      builder
          .withTableId(tableEntity.id())
          .withTableName(tableEntity.name())
          .withAuditInfo(JsonUtils.anyFieldMapper().writeValueAsString(tableEntity.auditInfo()))
          .withCurrentVersion(INIT_VERSION)
          .withLastVersion(INIT_VERSION)
          .withDeletedAt(DEFAULT_DELETED_AT)
          .withFormat(
              tableEntity.properties() == null
                  ? null
                  : tableEntity.properties().getOrDefault(Table.PROPERTY_TABLE_FORMAT, null))
          .withComment(tableEntity.comment())
          .withProperties(
              tableEntity.properties() == null
                  ? null
                  : JsonUtils.anyFieldMapper().writeValueAsString(tableEntity.properties()))
          .withIndexes(
              tableEntity.indexes() == null
                  ? null
                  : JsonUtils.anyFieldMapper()
                      .writeValueAsString(DTOConverters.toDTOs(tableEntity.indexes())))
          .withDistribution(
              tableEntity.distribution() == null
                  ? null
                  : JsonUtils.anyFieldMapper()
                      .writeValueAsString(DTOConverters.toDTO(tableEntity.distribution())))
          .withSortOrders(
              tableEntity.sortOrders() == null
                  ? null
                  : JsonUtils.anyFieldMapper()
                      .writeValueAsString(DTOConverters.toDTOs(tableEntity.sortOrders())))
          .withPartitions(
              tableEntity.partitioning() == null
                  ? null
                  : JsonUtils.anyFieldMapper()
                      .writeValueAsString(DTOConverters.toDTOs(tableEntity.partitioning())));
      return builder.build();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to serialize json object:", e);
    }
  }

  /**
   * Update TablePO version
   *
   * @param oldTablePO the old TablePO object
   * @param newTable the new TableEntity object
   * @param newSchemaId the new schema id
   * @return TablePO object with updated version
   */
  public static TablePO updateTablePOWithVersionAndSchemaId(
      TablePO oldTablePO, TableEntity newTable, Long newSchemaId) {
    Long lastVersion;
    Long currentVersion;
    lastVersion = oldTablePO.getLastVersion() + 1;
    currentVersion = lastVersion;

    try {
      TablePO.Builder builder =
          TablePO.builder()
              .withTableId(oldTablePO.getTableId())
              .withTableName(newTable.name())
              .withMetalakeId(oldTablePO.getMetalakeId())
              .withCatalogId(oldTablePO.getCatalogId())
              .withSchemaId(newSchemaId)
              .withAuditInfo(JsonUtils.anyFieldMapper().writeValueAsString(newTable.auditInfo()))
              .withCurrentVersion(currentVersion)
              .withLastVersion(lastVersion)
              .withDeletedAt(DEFAULT_DELETED_AT)
              .withComment(newTable.comment())
              .withProperties(
                  newTable.properties() == null
                      ? null
                      : JsonUtils.anyFieldMapper().writeValueAsString(newTable.properties()))
              .withIndexes(
                  newTable.indexes() == null
                      ? null
                      : JsonUtils.anyFieldMapper()
                          .writeValueAsString(DTOConverters.toDTOs(newTable.indexes())))
              .withDistribution(
                  newTable.distribution() == null
                      ? null
                      : JsonUtils.anyFieldMapper()
                          .writeValueAsString(DTOConverters.toDTO(newTable.distribution())))
              .withSortOrders(
                  newTable.sortOrders() == null
                      ? null
                      : JsonUtils.anyFieldMapper()
                          .writeValueAsString(DTOConverters.toDTOs(newTable.sortOrders())))
              .withPartitions(
                  newTable.partitioning() == null
                      ? null
                      : JsonUtils.anyFieldMapper()
                          .writeValueAsString(DTOConverters.toDTOs(newTable.partitioning())))
              .withFormat(
                  newTable.properties() == null
                      ? null
                      : newTable.properties().getOrDefault(Table.PROPERTY_TABLE_FORMAT, null));

      return builder.build();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to serialize json object:", e);
    }
  }

  /**
   * Convert {@link TablePO} to {@link TableEntity}
   *
   * @param tablePO TablePO object to be converted
   * @param namespace Namespace object to be associated with the table
   * @return TableEntity object from TablePO object
   */
  public static TableEntity fromTablePO(TablePO tablePO, Namespace namespace) {
    return fromTableAndColumnPOs(tablePO, Collections.emptyList(), namespace);
  }

  public static TableEntity fromTableAndColumnPOs(
      TablePO tablePO, List<ColumnPO> columnPOs, Namespace namespace) {
    try {
      Map<String, String> properties =
          StringUtils.isBlank(tablePO.getProperties())
              ? Maps.newHashMap()
              : JsonUtils.anyFieldMapper().readValue(tablePO.getProperties(), Map.class);
      if (StringUtils.isNotBlank(tablePO.getFormat())) {
        properties.put(Table.PROPERTY_TABLE_FORMAT, tablePO.getFormat());
      }

      return TableEntity.builder()
          .withId(tablePO.getTableId())
          .withName(tablePO.getTableName())
          .withNamespace(namespace)
          .withColumns(fromColumnPOs(columnPOs))
          .withAuditInfo(
              JsonUtils.anyFieldMapper().readValue(tablePO.getAuditInfo(), AuditInfo.class))
          .withDistribution(
              StringUtils.isBlank(tablePO.getDistribution())
                  ? null
                  : DTOConverters.fromDTO(
                      JsonUtils.anyFieldMapper()
                          .readValue(tablePO.getDistribution(), DistributionDTO.class)))
          .withSortOrders(
              StringUtils.isBlank(tablePO.getSortOrders())
                  ? null
                  : DTOConverters.fromDTOs(
                      JsonUtils.anyFieldMapper()
                          .readValue(tablePO.getSortOrders(), SortOrderDTO[].class)))
          .withIndexes(
              StringUtils.isBlank(tablePO.getIndexes())
                  ? null
                  : DTOConverters.fromDTOs(
                      JsonUtils.anyFieldMapper().readValue(tablePO.getIndexes(), IndexDTO[].class)))
          // TODO add field partition, distribution and sort order;
          .withPartitioning(
              StringUtils.isBlank(tablePO.getPartitions())
                  ? null
                  : JsonUtils.anyFieldMapper()
                      .readValue(tablePO.getPartitions(), Partitioning[].class))
          .withComment(tablePO.getComment())
          .withProperties(properties)
          .withColumns(fromColumnPOs(columnPOs))
          .build();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to deserialize json object:", e);
    }
  }

  public static ColumnEntity fromColumnPO(ColumnPO columnPO) {
    try {
      return ColumnEntity.builder()
          .withId(columnPO.getColumnId())
          .withName(columnPO.getColumnName())
          .withPosition(columnPO.getColumnPosition())
          .withDataType(JsonUtils.anyFieldMapper().readValue(columnPO.getColumnType(), Type.class))
          .withComment(columnPO.getColumnComment())
          .withAutoIncrement(
              ColumnPO.AutoIncrement.fromValue(columnPO.getAutoIncrement()).autoIncrement())
          .withNullable(ColumnPO.Nullable.fromValue(columnPO.getNullable()).nullable())
          .withDefaultValue(
              columnPO.getDefaultValue() == null
                  ? Column.DEFAULT_VALUE_NOT_SET
                  : DTOConverters.fromFunctionArg(
                      (FunctionArg)
                          JsonUtils.anyFieldMapper()
                              .readValue(columnPO.getDefaultValue(), Expression.class)))
          .withAuditInfo(
              JsonUtils.anyFieldMapper().readValue(columnPO.getAuditInfo(), AuditInfo.class))
          .build();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to deserialize json object:", e);
    }
  }

  public static List<ColumnEntity> fromColumnPOs(List<ColumnPO> columnPOs) {
    return columnPOs.stream().map(POConverters::fromColumnPO).collect(Collectors.toList());
  }

  public static ColumnPO initializeColumnPO(
      TablePO tablePO, ColumnEntity columnEntity, ColumnPO.ColumnOpType opType) {
    try {
      return ColumnPO.builder()
          .withColumnId(columnEntity.id())
          .withColumnName(columnEntity.name())
          .withColumnPosition(columnEntity.position())
          .withMetalakeId(tablePO.getMetalakeId())
          .withCatalogId(tablePO.getCatalogId())
          .withSchemaId(tablePO.getSchemaId())
          .withTableId(tablePO.getTableId())
          .withTableVersion(tablePO.getCurrentVersion())
          .withColumnType(JsonUtils.anyFieldMapper().writeValueAsString(columnEntity.dataType()))
          .withColumnComment(columnEntity.comment())
          .withNullable(ColumnPO.Nullable.fromBoolean(columnEntity.nullable()).value())
          .withAutoIncrement(
              ColumnPO.AutoIncrement.fromBoolean(columnEntity.autoIncrement()).value())
          .withDefaultValue(
              columnEntity.defaultValue() == null
                      || columnEntity.defaultValue().equals(Column.DEFAULT_VALUE_NOT_SET)
                  ? null
                  : JsonUtils.anyFieldMapper()
                      .writeValueAsString(DTOConverters.toFunctionArg(columnEntity.defaultValue())))
          .withColumnOpType(opType.value())
          .withAuditInfo(JsonUtils.anyFieldMapper().writeValueAsString(columnEntity.auditInfo()))
          .withDeletedAt(DEFAULT_DELETED_AT)
          .build();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to serialize json object:", e);
    }
  }

  public static List<ColumnPO> initializeColumnPOs(
      TablePO tablePO, List<ColumnEntity> columnEntities, ColumnPO.ColumnOpType opType) {
    return columnEntities.stream()
        .map(columnEntity -> initializeColumnPO(tablePO, columnEntity, opType))
        .collect(Collectors.toList());
  }

  /**
   * Convert list of {@link TablePO} to list of {@link TableEntity}
   *
   * @param tablePOs list of TablePO objects
   * @param namespace Namespace object to be associated with the table
   * @return list of TableEntity objects from list of TablePO objects
   */
  public static List<TableEntity> fromTablePOs(List<TablePO> tablePOs, Namespace namespace) {
    return tablePOs.stream()
        .map(tablePO -> POConverters.fromTablePO(tablePO, namespace))
        .collect(Collectors.toList());
  }

  /**
   * Initialize FilesetPO
   *
   * @param filesetEntity the source {@link FilesetEntity} object
   * @param builder the {@link FilesetPO.Builder} used to assemble the {@link FilesetPO}
   * @return {@code FilesetPO} object with version initialized
   * @throws RuntimeException if JSON serialization of the entity fails
   */
  public static FilesetPO initializeFilesetPOWithVersion(
      FilesetEntity filesetEntity, FilesetPO.Builder builder) {
    try {
      String props = JsonUtils.anyFieldMapper().writeValueAsString(filesetEntity.properties());
      List<FilesetVersionPO> filesetVersionPOs =
          filesetEntity.storageLocations().entrySet().stream()
              .map(
                  entry ->
                      FilesetVersionPO.builder()
                          .withMetalakeId(builder.getFilesetMetalakeId())
                          .withCatalogId(builder.getFilesetCatalogId())
                          .withSchemaId(builder.getFilesetSchemaId())
                          .withFilesetId(filesetEntity.id())
                          .withVersion(INIT_VERSION)
                          .withFilesetComment(filesetEntity.comment())
                          .withLocationName(entry.getKey())
                          .withStorageLocation(entry.getValue())
                          .withProperties(props)
                          .withDeletedAt(DEFAULT_DELETED_AT)
                          .build())
              .collect(Collectors.toList());
      return builder
          .withFilesetId(filesetEntity.id())
          .withFilesetName(filesetEntity.name())
          .withType(filesetEntity.filesetType().name())
          .withAuditInfo(JsonUtils.anyFieldMapper().writeValueAsString(filesetEntity.auditInfo()))
          .withCurrentVersion(INIT_VERSION)
          .withLastVersion(INIT_VERSION)
          .withOccVersion(INIT_VERSION)
          .withDeletedAt(DEFAULT_DELETED_AT)
          .withFilesetVersionPOs(filesetVersionPOs)
          .build();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to serialize json object:", e);
    }
  }

  /**
   * Updates fileset metadata, advancing OCC and reusing a known unchanged content snapshot.
   *
   * @param oldFilesetPO the existing {@link FilesetPO} containing the current and last version data
   * @param newFileset the {@link FilesetEntity} with updated metadata and storage locations
   * @param maxStoredVersion the highest version the fileset still has a stored snapshot for, or
   *     {@code null} when it has not been queried or no active snapshot exists
   * @return the updated fileset row, carrying only newly allocated snapshot rows
   * @throws RuntimeException if JSON serialization of properties fails
   */
  public static FilesetPO updateFilesetPOWithVersion(
      FilesetPO oldFilesetPO, FilesetEntity newFileset, @Nullable Long maxStoredVersion) {
    try {
      // Every successful fileset alter advances the OCC token, which is the value the CAS compares.
      Long occVersion = oldFilesetPO.getOccVersion() + 1;
      String props = JsonUtils.anyFieldMapper().writeValueAsString(newFileset.properties());

      // The current version is a different thing: it is the join key reads use to find the fileset
      // details, so it may only ever point at a version that has a stored snapshot. An alter that
      // leaves every stored field untouched, such as a rename or an audit-only change, therefore
      // keeps it where it is and writes no snapshot at all.
      if (filesetSnapshotUnchanged(oldFilesetPO, newFileset, props)) {
        return newFilesetPOBuilder(oldFilesetPO, newFileset)
            .withCurrentVersion(oldFilesetPO.getCurrentVersion())
            .withLastVersion(oldFilesetPO.getLastVersion())
            .withOccVersion(occVersion)
            .withFilesetVersionPOs(Collections.emptyList())
            .build();
      }

      // The stored snapshots are taken into account as well, because a fileset written before the
      // version reset was fixed can carry snapshots newer than the version its metadata row
      // records. Starting from the metadata row alone would rebuild a version that already exists
      // and collide with the unique key over (fileset_id, version, storage_location_name).
      long previousVersion =
          Math.max(oldFilesetPO.getLastVersion(), oldFilesetPO.getCurrentVersion());
      if (maxStoredVersion != null) {
        previousVersion = Math.max(previousVersion, maxStoredVersion);
      }
      Long currentVersion = previousVersion + 1;
      List<FilesetVersionPO> newFilesetVersionPOs =
          newFileset.storageLocations().entrySet().stream()
              .map(
                  entry ->
                      FilesetVersionPO.builder()
                          .withMetalakeId(oldFilesetPO.getMetalakeId())
                          .withCatalogId(oldFilesetPO.getCatalogId())
                          .withSchemaId(oldFilesetPO.getSchemaId())
                          .withFilesetId(newFileset.id())
                          .withVersion(currentVersion)
                          .withFilesetComment(newFileset.comment())
                          .withLocationName(entry.getKey())
                          .withStorageLocation(entry.getValue())
                          .withProperties(props)
                          .withDeletedAt(DEFAULT_DELETED_AT)
                          .build())
              .collect(Collectors.toList());
      return newFilesetPOBuilder(oldFilesetPO, newFileset)
          .withCurrentVersion(currentVersion)
          .withLastVersion(currentVersion)
          .withOccVersion(occVersion)
          .withFilesetVersionPOs(newFilesetVersionPOs)
          .build();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to serialize json object:", e);
    }
  }

  private static FilesetPO.Builder newFilesetPOBuilder(
      FilesetPO oldFilesetPO, FilesetEntity newFileset) throws JsonProcessingException {
    return FilesetPO.builder()
        .withFilesetId(newFileset.id())
        .withFilesetName(newFileset.name())
        .withMetalakeId(oldFilesetPO.getMetalakeId())
        .withCatalogId(oldFilesetPO.getCatalogId())
        .withSchemaId(oldFilesetPO.getSchemaId())
        .withType(newFileset.filesetType().name())
        .withAuditInfo(JsonUtils.anyFieldMapper().writeValueAsString(newFileset.auditInfo()))
        .withDeletedAt(DEFAULT_DELETED_AT);
  }

  /**
   * Tells whether an alter leaves every field {@code fileset_version_info} stores untouched.
   *
   * <p>Compares exactly the persisted columns: comment, properties, and the storage locations.
   * Properties are compared by value, because the same map can serialize in a different key order
   * after a read/write round trip. This decides only whether to write a snapshot, never whether a
   * concurrent write happened, which is what the OCC version is for; a wrong {@code false} costs
   * one redundant snapshot, the behaviour every alter used to have.
   *
   * @param oldFilesetPO the row being replaced, carrying the snapshot its current version points at
   * @param newFileset the updated fileset
   * @param newProperties the updated properties, already serialized
   * @return true when no stored field changed and no new snapshot is needed
   */
  private static boolean filesetSnapshotUnchanged(
      FilesetPO oldFilesetPO, FilesetEntity newFileset, String newProperties) {
    List<FilesetVersionPO> storedVersions = oldFilesetPO.getFilesetVersionPOs();
    if (storedVersions == null || storedVersions.isEmpty()) {
      // Nothing to point at, so the alter has to write a snapshot whatever it changed.
      return false;
    }
    Map<String, String> storedLocations =
        storedVersions.stream()
            .collect(
                Collectors.toMap(
                    FilesetVersionPO::getLocationName, FilesetVersionPO::getStorageLocation));
    if (!storedLocations.equals(newFileset.storageLocations())) {
      return false;
    }
    // Rows for the same snapshot share the comment and properties; only locations differ.
    FilesetVersionPO snapshot = storedVersions.get(0);
    return Objects.equals(snapshot.getFilesetComment(), newFileset.comment())
        && filesetPropertiesUnchanged(
            snapshot.getProperties(), newProperties, newFileset.properties());
  }

  private static boolean filesetPropertiesUnchanged(
      String storedProperties, String newProperties, Map<String, String> newPropertyMap) {
    if (Objects.equals(storedProperties, newProperties)) {
      return true;
    }

    // The alter path copies properties into a HashMap, so the same map can serialize in a
    // different key order than the stored snapshot. Compare the maps so a rename does not
    // allocate a redundant snapshot.
    try {
      return Objects.equals(
          JsonUtils.anyFieldMapper().readValue(storedProperties, Map.class), newPropertyMap);
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to deserialize fileset properties:", e);
    }
  }

  /**
   * Updates policy metadata, advancing OCC and reusing a known unchanged content snapshot.
   *
   * <p>The row keeps the ID it already has: {@code oldPolicyPO} is the row being replaced, and its
   * ID is what the version snapshots and every relation row point at. An alter cannot change the
   * ID, because {@code PolicyMetaService.updatePolicy} rejects an updater that returns a different
   * one; an overwrite of a name held by another row deliberately updates that row rather than
   * inserting a second one under the same name, so the ID the caller supplied is dropped.
   *
   * @param oldPolicyPO The policy row observed by the caller.
   * @param newPolicy The policy values to persist.
   * @return The updated policy row and the content snapshot it points at.
   */
  public static PolicyPO updatePolicyPOWithVersion(PolicyPO oldPolicyPO, PolicyEntity newPolicy) {
    try {
      return buildNextPolicyPOVersion(
          oldPolicyPO,
          newPolicy.name(),
          newPolicy.policyType().policyType(),
          JsonUtils.anyFieldMapper().writeValueAsString(newPolicy.auditInfo()),
          newPolicy.comment(),
          newPolicy.enabled(),
          JsonUtils.anyFieldMapper().writeValueAsString(newPolicy.content()));
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to serialize json object:", e);
    }
  }

  /**
   * Updates a policy from values that were serialized before acquiring a row lock.
   *
   * <p>This overload is used by overwrite: the initialized replacement already contains the
   * serialized audit and content values, so advancing the locked row does not repeat CPU-bound JSON
   * serialization while other writers wait for the lock.
   *
   * @param oldPolicyPO The locked policy row being replaced.
   * @param replacementPolicyPO The initialized replacement values.
   * @return The updated policy row and the content snapshot it points at.
   */
  public static PolicyPO updatePolicyPOWithVersion(
      PolicyPO oldPolicyPO, PolicyPO replacementPolicyPO) {
    PolicyVersionPO replacementVersionPO = replacementPolicyPO.getPolicyVersionPO();
    return buildNextPolicyPOVersion(
        oldPolicyPO,
        replacementPolicyPO.getPolicyName(),
        replacementPolicyPO.getPolicyType(),
        replacementPolicyPO.getAuditInfo(),
        replacementVersionPO.getPolicyComment(),
        replacementVersionPO.isEnabled(),
        replacementVersionPO.getContent());
  }

  /**
   * Convert {@link FilesetPO} to {@link FilesetEntity}
   *
   * @param filesetPO FilesetPO object to be converted
   * @param namespace Namespace object to be associated with the fileset
   * @return FilesetEntity object from FilesetPO object
   */
  public static FilesetEntity fromFilesetPO(FilesetPO filesetPO, Namespace namespace) {
    Map<String, String> storageLocations =
        filesetPO.getFilesetVersionPOs().stream()
            .collect(
                Collectors.toMap(
                    FilesetVersionPO::getLocationName, FilesetVersionPO::getStorageLocation));
    try {
      return FilesetEntity.builder()
          .withId(filesetPO.getFilesetId())
          .withName(filesetPO.getFilesetName())
          .withNamespace(namespace)
          .withComment(filesetPO.getFilesetVersionPOs().get(0).getFilesetComment())
          .withFilesetType(Fileset.Type.valueOf(filesetPO.getType()))
          .withStorageLocations(storageLocations)
          .withProperties(
              JsonUtils.anyFieldMapper()
                  .readValue(filesetPO.getFilesetVersionPOs().get(0).getProperties(), Map.class))
          .withAuditInfo(
              JsonUtils.anyFieldMapper().readValue(filesetPO.getAuditInfo(), AuditInfo.class))
          .build();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to deserialize json object:", e);
    }
  }

  public static TopicEntity fromTopicPO(TopicPO topicPO, Namespace namespace) {
    try {
      return TopicEntity.builder()
          .withId(topicPO.getTopicId())
          .withName(topicPO.getTopicName())
          .withNamespace(namespace)
          .withComment(topicPO.getComment())
          .withProperties(JsonUtils.anyFieldMapper().readValue(topicPO.getProperties(), Map.class))
          .withAuditInfo(
              JsonUtils.anyFieldMapper().readValue(topicPO.getAuditInfo(), AuditInfo.class))
          .build();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to deserialize json object:", e);
    }
  }

  /**
   * Convert list of {@link FilesetPO} to list of {@link FilesetEntity}
   *
   * @param filesetPOs list of FilesetPO objects
   * @param namespace Namespace object to be associated with the fileset
   * @return list of FilesetEntity objects from list of FilesetPO objects
   */
  public static List<FilesetEntity> fromFilesetPOs(
      List<FilesetPO> filesetPOs, Namespace namespace) {
    return filesetPOs.stream()
        .map(filesetPO -> POConverters.fromFilesetPO(filesetPO, namespace))
        .collect(Collectors.toList());
  }

  public static List<TopicEntity> fromTopicPOs(List<TopicPO> topicPOs, Namespace namespace) {
    return topicPOs.stream()
        .map(topicPO -> POConverters.fromTopicPO(topicPO, namespace))
        .collect(Collectors.toList());
  }

  public static TopicPO initializeTopicPOWithVersion(
      TopicEntity topicEntity, TopicPO.Builder builder) {
    try {
      return builder
          .withTopicId(topicEntity.id())
          .withTopicName(topicEntity.name())
          .withComment(topicEntity.comment())
          .withProperties(JsonUtils.anyFieldMapper().writeValueAsString(topicEntity.properties()))
          .withAuditInfo(JsonUtils.anyFieldMapper().writeValueAsString(topicEntity.auditInfo()))
          .withCurrentVersion(INIT_VERSION)
          .withLastVersion(INIT_VERSION)
          .withDeletedAt(DEFAULT_DELETED_AT)
          .build();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to serialize json object:", e);
    }
  }

  public static TopicPO updateTopicPOWithVersion(TopicPO oldTopicPO, TopicEntity newEntity) {
    // Every successful alter advances beyond both stored version markers. They normally match, but
    // taking the larger value also prevents an inconsistent legacy row from moving either marker
    // backwards and making an old request current again.
    Long nextVersion = Math.max(oldTopicPO.getCurrentVersion(), oldTopicPO.getLastVersion()) + 1;
    try {
      return TopicPO.builder()
          .withTopicId(oldTopicPO.getTopicId())
          .withTopicName(newEntity.name())
          .withMetalakeId(oldTopicPO.getMetalakeId())
          .withCatalogId(oldTopicPO.getCatalogId())
          .withSchemaId(oldTopicPO.getSchemaId())
          .withComment(newEntity.comment())
          .withProperties(JsonUtils.anyFieldMapper().writeValueAsString(newEntity.properties()))
          .withAuditInfo(JsonUtils.anyFieldMapper().writeValueAsString(newEntity.auditInfo()))
          .withCurrentVersion(nextVersion)
          .withLastVersion(nextVersion)
          .withDeletedAt(DEFAULT_DELETED_AT)
          .build();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to serialize json object:", e);
    }
  }

  /**
   * Initialize UserPO
   *
   * @param userEntity the {@link UserEntity} containing source data for the PO object
   * @param builder the {@link UserPO.Builder} used to assemble the {@link UserPO}
   * @return {@code UserPO} object with version initialized
   * @throws RuntimeException if JSON serialization of the entity fails
   */
  public static UserPO initializeUserPOWithVersion(UserEntity userEntity, UserPO.Builder builder) {
    try {
      return builder
          .withUserId(userEntity.id())
          .withUserName(userEntity.name())
          .withAuditInfo(JsonUtils.anyFieldMapper().writeValueAsString(userEntity.auditInfo()))
          .withCurrentVersion(INIT_VERSION)
          .withLastVersion(INIT_VERSION)
          .withDeletedAt(DEFAULT_DELETED_AT)
          .build();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to serialize json object:", e);
    }
  }

  /**
   * Update UserPO version
   *
   * @param oldUserPO the old UserPO object
   * @param newUser the new UserEntity object
   * @return UserPO object with updated version
   */
  public static UserPO updateUserPOWithVersion(UserPO oldUserPO, UserEntity newUser) {
    Long nextVersion = oldUserPO.getCurrentVersion() + 1;
    try {
      return UserPO.builder()
          .withUserId(oldUserPO.getUserId())
          .withUserName(newUser.name())
          .withMetalakeId(oldUserPO.getMetalakeId())
          .withAuditInfo(JsonUtils.anyFieldMapper().writeValueAsString(newUser.auditInfo()))
          .withCurrentVersion(nextVersion)
          .withLastVersion(nextVersion)
          .withDeletedAt(DEFAULT_DELETED_AT)
          .build();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to serialize json object:", e);
    }
  }

  /**
   * Convert {@link UserPO} to {@link UserEntity}
   *
   * @param userPO UserPo object to be converted
   * @param rolePOs list of rolePO
   * @param namespace Namespace object to be associated with the user
   * @return UserEntity object from UserPO object
   */
  public static UserEntity fromUserPO(UserPO userPO, List<RolePO> rolePOs, Namespace namespace) {
    try {
      List<String> roleNames =
          rolePOs.stream().map(RolePO::getRoleName).collect(Collectors.toList());
      List<Long> roleIds = rolePOs.stream().map(RolePO::getRoleId).collect(Collectors.toList());

      UserEntity.Builder builder =
          UserEntity.builder()
              .withId(userPO.getUserId())
              .withName(userPO.getUserName())
              .withNamespace(namespace)
              .withAuditInfo(
                  JsonUtils.anyFieldMapper().readValue(userPO.getAuditInfo(), AuditInfo.class));
      if (!roleNames.isEmpty()) {
        builder.withRoleNames(roleNames);
      }
      if (!roleIds.isEmpty()) {
        builder.withRoleIds(roleIds);
      }
      return builder.build();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to deserialize json object:", e);
    }
  }

  /**
   * Convert {@link ExtendedUserPO} to {@link UserEntity}
   *
   * @param userPO ExtendedUserPO object to be converted
   * @param namespace Namespace object to be associated with the user
   * @return UserEntity object from ExtendedUserPO object
   */
  public static UserEntity fromExtendedUserPO(ExtendedUserPO userPO, Namespace namespace) {
    try {
      UserEntity.Builder builder =
          UserEntity.builder()
              .withId(userPO.getUserId())
              .withName(userPO.getUserName())
              .withNamespace(namespace)
              .withAuditInfo(
                  JsonUtils.anyFieldMapper().readValue(userPO.getAuditInfo(), AuditInfo.class));
      if (StringUtils.isNotBlank(userPO.getRoleNames())) {
        List<String> roleNamesFromJson =
            JsonUtils.anyFieldMapper().readValue(userPO.getRoleNames(), List.class);
        List<String> roleNames =
            roleNamesFromJson.stream().filter(StringUtils::isNotBlank).collect(Collectors.toList());
        if (!roleNames.isEmpty()) {
          builder.withRoleNames(roleNames);
        }
      }

      if (StringUtils.isNotBlank(userPO.getRoleIds())) {
        // Different JSON AGG from backends will produce different types data, we
        // can only use Object. PostSQL produces the data with type Long. H2 produces
        // the data with type String.
        List<Object> roleIdsFromJson =
            JsonUtils.anyFieldMapper().readValue(userPO.getRoleIds(), List.class);
        List<Long> roleIds =
            roleIdsFromJson.stream()
                .filter(Objects::nonNull)
                .map(String::valueOf)
                .filter(StringUtils::isNotBlank)
                .map(Long::valueOf)
                .collect(Collectors.toList());

        if (!roleIds.isEmpty()) {
          builder.withRoleIds(roleIds);
        }
      }
      return builder.build();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to deserialize json object:", e);
    }
  }

  /**
   * Convert {@link GroupPO} to {@link GroupEntity}
   *
   * @param groupPO GroupPO object to be converted
   * @param rolePOs list of rolePO
   * @param namespace Namespace object to be associated with the group
   * @return GroupEntity object from GroupPO object
   */
  public static GroupEntity fromGroupPO(
      GroupPO groupPO, List<RolePO> rolePOs, Namespace namespace) {
    try {
      List<String> roleNames =
          rolePOs.stream().map(RolePO::getRoleName).collect(Collectors.toList());
      List<Long> roleIds = rolePOs.stream().map(RolePO::getRoleId).collect(Collectors.toList());

      GroupEntity.Builder builder =
          GroupEntity.builder()
              .withId(groupPO.getGroupId())
              .withName(groupPO.getGroupName())
              .withNamespace(namespace)
              .withAuditInfo(
                  JsonUtils.anyFieldMapper().readValue(groupPO.getAuditInfo(), AuditInfo.class));
      if (!roleNames.isEmpty()) {
        builder.withRoleNames(roleNames);
      }
      if (!roleIds.isEmpty()) {
        builder.withRoleIds(roleIds);
      }
      return builder.build();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to deserialize json object:", e);
    }
  }

  /**
   * Convert {@link ExtendedGroupPO} to {@link GroupEntity}
   *
   * @param groupPO ExtendedGroupPO object to be converted
   * @param namespace Namespace object to be associated with the user
   * @return GroupEntity object from ExtendedGroupPO object
   */
  public static GroupEntity fromExtendedGroupPO(ExtendedGroupPO groupPO, Namespace namespace) {
    try {
      GroupEntity.Builder builder =
          GroupEntity.builder()
              .withId(groupPO.getGroupId())
              .withName(groupPO.getGroupName())
              .withNamespace(namespace)
              .withAuditInfo(
                  JsonUtils.anyFieldMapper().readValue(groupPO.getAuditInfo(), AuditInfo.class));

      if (StringUtils.isNotBlank(groupPO.getRoleNames())) {
        List<String> roleNamesFromJson =
            JsonUtils.anyFieldMapper().readValue(groupPO.getRoleNames(), List.class);
        List<String> roleNames =
            roleNamesFromJson.stream().filter(StringUtils::isNotBlank).collect(Collectors.toList());
        if (!roleNames.isEmpty()) {
          builder.withRoleNames(roleNames);
        }
      }

      if (StringUtils.isNotBlank(groupPO.getRoleIds())) {
        // Different JSON AGG from backends will produce different types data, we
        // can only use Object. PostSQL produces the data with type Long. H2 produces
        // the data with type String.
        List<Object> roleIdsFromJson =
            JsonUtils.anyFieldMapper().readValue(groupPO.getRoleIds(), List.class);
        List<Long> roleIds =
            roleIdsFromJson.stream()
                .filter(Objects::nonNull)
                .map(String::valueOf)
                .filter(StringUtils::isNotBlank)
                .map(Long::valueOf)
                .collect(Collectors.toList());

        if (!roleIds.isEmpty()) {
          builder.withRoleIds(roleIds);
        }
      }
      return builder.build();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to deserialize json object:", e);
    }
  }

  /**
   * Initialize UserRoleRelPO
   *
   * @param userEntity UserEntity object
   * @param roleIds list of role ids
   * @return UserRoleRelPO object with version initialized
   */
  public static List<UserRoleRelPO> initializeUserRoleRelsPOWithVersion(
      UserEntity userEntity, List<Long> roleIds) {
    try {
      List<UserRoleRelPO> userRoleRelPOs = Lists.newArrayList();
      for (Long roleId : roleIds) {
        UserRoleRelPO roleRelPO =
            UserRoleRelPO.builder()
                .withUserId(userEntity.id())
                .withRoleId(roleId)
                .withAuditInfo(
                    JsonUtils.anyFieldMapper()
                        .writeValueAsString(roleAssignmentAudit(userEntity.auditInfo())))
                .withCurrentVersion(INIT_VERSION)
                .withLastVersion(INIT_VERSION)
                .withDeletedAt(DEFAULT_DELETED_AT)
                .build();
        userRoleRelPOs.add(roleRelPO);
      }
      return userRoleRelPOs;
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to serialize json object:", e);
    }
  }

  /**
   * Initialize RolePO
   *
   * @param roleEntity the {@link RoleEntity} containing source data for the PO object
   * @param builder the {@link RolePO.Builder} used to assemble the {@link RolePO}
   * @return {@code RolePO} object with version initialized
   * @throws RuntimeException if JSON serialization of the entity fails
   */
  public static RolePO initializeRolePOWithVersion(RoleEntity roleEntity, RolePO.Builder builder) {
    try {
      return builder
          .withRoleId(roleEntity.id())
          .withRoleName(roleEntity.name())
          .withProperties(JsonUtils.anyFieldMapper().writeValueAsString(roleEntity.properties()))
          .withAuditInfo(JsonUtils.anyFieldMapper().writeValueAsString(roleEntity.auditInfo()))
          .withCurrentVersion(INIT_VERSION)
          .withLastVersion(INIT_VERSION)
          .withDeletedAt(DEFAULT_DELETED_AT)
          .build();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to serialize json object:", e);
    }
  }

  /**
   * Initialize GroupPO
   *
   * @param groupEntity the {@link GroupEntity} containing source data for the PO object
   * @param builder the {@link GroupPO.Builder} used to assemble the {@link GroupPO}
   * @return {@code GroupPO} object with version initialized
   * @throws RuntimeException if JSON serialization of the entity fails
   */
  public static GroupPO initializeGroupPOWithVersion(
      GroupEntity groupEntity, GroupPO.Builder builder) {
    try {
      return builder
          .withGroupId(groupEntity.id())
          .withGroupName(groupEntity.name())
          .withAuditInfo(JsonUtils.anyFieldMapper().writeValueAsString(groupEntity.auditInfo()))
          .withCurrentVersion(INIT_VERSION)
          .withLastVersion(INIT_VERSION)
          .withDeletedAt(DEFAULT_DELETED_AT)
          .build();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to serialize json object:", e);
    }
  }

  /**
   * Update GroupPO version
   *
   * @param oldGroupPO the old GroupPO object
   * @param newGroup the new GroupEntity object
   * @return GroupPO object with updated version
   */
  public static GroupPO updateGroupPOWithVersion(GroupPO oldGroupPO, GroupEntity newGroup) {
    Long nextVersion = oldGroupPO.getCurrentVersion() + 1;
    try {
      return GroupPO.builder()
          .withGroupId(oldGroupPO.getGroupId())
          .withGroupName(newGroup.name())
          .withMetalakeId(oldGroupPO.getMetalakeId())
          .withAuditInfo(JsonUtils.anyFieldMapper().writeValueAsString(newGroup.auditInfo()))
          .withCurrentVersion(nextVersion)
          .withLastVersion(nextVersion)
          .withDeletedAt(DEFAULT_DELETED_AT)
          .build();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to serialize json object:", e);
    }
  }

  /**
   * Initialize GroupRoleRelPO
   *
   * @param groupEntity GroupEntity object
   * @param roleIds list of role ids
   * @return GroupRoleRelPO object with version initialized
   */
  public static List<GroupRoleRelPO> initializeGroupRoleRelsPOWithVersion(
      GroupEntity groupEntity, List<Long> roleIds) {
    try {
      List<GroupRoleRelPO> groupRoleRelPOS = Lists.newArrayList();
      for (Long roleId : roleIds) {
        GroupRoleRelPO roleRelPO =
            GroupRoleRelPO.builder()
                .withGroupId(groupEntity.id())
                .withRoleId(roleId)
                .withAuditInfo(
                    JsonUtils.anyFieldMapper()
                        .writeValueAsString(roleAssignmentAudit(groupEntity.auditInfo())))
                .withCurrentVersion(INIT_VERSION)
                .withLastVersion(INIT_VERSION)
                .withDeletedAt(DEFAULT_DELETED_AT)
                .build();
        groupRoleRelPOS.add(roleRelPO);
      }
      return groupRoleRelPOS;
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to serialize json object:", e);
    }
  }

  public static SecurableObject fromSecurableObjectPO(
      String fullName, SecurableObjectPO securableObjectPO, MetadataObject.Type type) {
    try {
      List<String> privilegeNames =
          JsonUtils.anyFieldMapper().readValue(securableObjectPO.getPrivilegeNames(), List.class);
      List<String> privilegeConditions =
          JsonUtils.anyFieldMapper()
              .readValue(securableObjectPO.getPrivilegeConditions(), List.class);

      List<Privilege> privileges = Lists.newArrayList();
      Preconditions.checkArgument(
          privilegeNames.size() == privilegeConditions.size(),
          "Privilege names and conditions must have the same size, but got %s names and %s conditions",
          privilegeNames.size(),
          privilegeConditions.size());
      for (int index = 0; index < privilegeNames.size(); index++) {
        if (Privilege.Condition.ALLOW.name().equals(privilegeConditions.get(index))) {
          privileges.add(Privileges.allow(privilegeNames.get(index)));
        } else {
          privileges.add(Privileges.deny(privilegeNames.get(index)));
        }
      }

      return SecurableObjects.parse(fullName, type, privileges);
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to deserialize json object:", e);
    }
  }

  public static RoleEntity fromRolePO(
      RolePO rolePO, List<SecurableObject> securableObjects, Namespace namespace) {
    return fromRolePO(rolePO, securableObjects, namespace, Collections.emptyMap());
  }

  /**
   * Converts a stored role and retains the object IDs read with its privileges.
   *
   * @param rolePO the stored role
   * @param securableObjects the role's privileges grouped by scope
   * @param namespace the role namespace
   * @param storedScopeIds the stored object IDs corresponding to the scopes
   * @return the converted role
   */
  public static RoleEntity fromRolePO(
      RolePO rolePO,
      List<SecurableObject> securableObjects,
      Namespace namespace,
      Map<SecurableObject, Long> storedScopeIds) {
    try {
      return RoleEntity.builder()
          .withId(rolePO.getRoleId())
          .withName(rolePO.getRoleName())
          .withNamespace(namespace)
          .withProperties(JsonUtils.anyFieldMapper().readValue(rolePO.getProperties(), Map.class))
          .withSecurableObjects(securableObjects)
          .withStoredScopeIds(storedScopeIds)
          .withAuditInfo(
              JsonUtils.anyFieldMapper().readValue(rolePO.getAuditInfo(), AuditInfo.class))
          .build();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to deserialize json object:", e);
    }
  }

  public static SecurableObjectPO.Builder initializeSecurablePOBuilderWithVersion(
      long roleId, SecurableObject securableObject, String type) {
    try {
      SecurableObjectPO.Builder builder = SecurableObjectPO.builder();
      builder
          .withRoleId(roleId)
          .withType(type)
          .withPrivilegeConditions(
              JsonUtils.anyFieldMapper()
                  .writeValueAsString(
                      securableObject.privileges().stream()
                          .map(Privilege::condition)
                          .map(Privilege.Condition::name)
                          .collect(Collectors.toList())))
          .withPrivilegeNames(
              JsonUtils.anyFieldMapper()
                  .writeValueAsString(
                      securableObject.privileges().stream()
                          .map(Privilege::name)
                          .map(Privilege.Name::name)
                          .collect(Collectors.toList())))
          .withCurrentVersion(INIT_VERSION)
          .withLastVersion(INIT_VERSION)
          .withDeletedAt(DEFAULT_DELETED_AT);

      return builder;
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to serialize json object:", e);
    }
  }

  /**
   * Updates a role PO and advances its OCC version.
   *
   * @param oldRolePO the role PO carrying the current version
   * @param newRole the updated role entity
   * @return a role PO whose current and last versions are advanced
   */
  public static RolePO updateRolePOWithVersion(RolePO oldRolePO, RoleEntity newRole) {
    Long nextVersion = oldRolePO.getCurrentVersion() + 1;
    try {
      return RolePO.builder()
          .withRoleId(oldRolePO.getRoleId())
          .withRoleName(newRole.name())
          .withMetalakeId(oldRolePO.getMetalakeId())
          .withProperties(JsonUtils.anyFieldMapper().writeValueAsString(newRole.properties()))
          .withAuditInfo(JsonUtils.anyFieldMapper().writeValueAsString(newRole.auditInfo()))
          .withCurrentVersion(nextVersion)
          .withLastVersion(nextVersion)
          .withDeletedAt(DEFAULT_DELETED_AT)
          .build();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to serialize json object:", e);
    }
  }

  public static TagEntity fromTagPO(TagPO tagPO, Namespace namespace) {
    try {
      return TagEntity.builder()
          .withId(tagPO.getTagId())
          .withName(tagPO.getTagName())
          .withNamespace(namespace)
          .withComment(tagPO.getComment())
          .withAllowedValues(
              tagPO.getAllowedValues() == null
                  ? null
                  : JsonUtils.anyFieldMapper().readValue(tagPO.getAllowedValues(), String[].class))
          .withProperties(JsonUtils.anyFieldMapper().readValue(tagPO.getProperties(), Map.class))
          .withAuditInfo(
              JsonUtils.anyFieldMapper().readValue(tagPO.getAuditInfo(), AuditInfo.class))
          .build();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to deserialize json object:", e);
    }
  }

  public static List<TagEntity> fromTagPOs(List<TagPO> tagPOs, Namespace namespace) {
    return tagPOs.stream().map(po -> fromTagPO(po, namespace)).collect(Collectors.toList());
  }

  public static TagPO initializeTagPOWithVersion(TagEntity tagEntity, TagPO.Builder builder) {
    try {
      return builder
          .withTagId(tagEntity.id())
          .withTagName(tagEntity.name())
          .withComment(tagEntity.comment())
          .withProperties(JsonUtils.anyFieldMapper().writeValueAsString(tagEntity.properties()))
          .withAllowedValues(serializeAllowedValues(tagEntity.valueConstraint()))
          .withAuditInfo(JsonUtils.anyFieldMapper().writeValueAsString(tagEntity.auditInfo()))
          .withCurrentVersion(INIT_VERSION)
          .withLastVersion(INIT_VERSION)
          .withDeletedAt(DEFAULT_DELETED_AT)
          .build();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to serialize json object:", e);
    }
  }

  public static TagPO updateTagPOWithVersion(TagPO oldTagPO, TagEntity newEntity) {
    Long nextVersion = oldTagPO.getCurrentVersion() + 1;
    try {
      return TagPO.builder()
          .withTagId(oldTagPO.getTagId())
          .withTagName(newEntity.name())
          .withMetalakeId(oldTagPO.getMetalakeId())
          .withComment(newEntity.comment())
          .withProperties(JsonUtils.anyFieldMapper().writeValueAsString(newEntity.properties()))
          .withAllowedValues(serializeAllowedValues(newEntity.valueConstraint()))
          .withAuditInfo(JsonUtils.anyFieldMapper().writeValueAsString(newEntity.auditInfo()))
          .withCurrentVersion(nextVersion)
          .withLastVersion(nextVersion)
          .withDeletedAt(DEFAULT_DELETED_AT)
          .build();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to serialize json object:", e);
    }
  }

  private static String serializeAllowedValues(TagValueConstraint valueConstraint)
      throws JsonProcessingException {
    String[] allowedValues = allowedValuesForStorage(valueConstraint);
    return allowedValues == null
        ? null
        : JsonUtils.anyFieldMapper().writeValueAsString(allowedValues);
  }

  private static String[] allowedValuesForStorage(TagValueConstraint valueConstraint) {
    // Storage encoding: null means ANY_VALUE, an empty array means NO_VALUE.
    switch (valueConstraint.type()) {
      case ANY_VALUE:
        return null;
      case NO_VALUE:
      case ALLOWED_VALUES:
        return valueConstraint.allowedValues();
      default:
        throw new IllegalArgumentException("Unknown tag value constraint: " + valueConstraint);
    }
  }

  public static TagMetadataObjectRelPO initializeTagMetadataObjectRelPOWithVersion(
      Long tagId, Long metadataObjectId, String metadataObjectType) {
    return initializeTagMetadataObjectRelPOWithVersion(
        tagId, metadataObjectId, metadataObjectType, null);
  }

  public static TagMetadataObjectRelPO initializeTagMetadataObjectRelPOWithVersion(
      Long tagId, Long metadataObjectId, String metadataObjectType, String tagValue) {
    return initializeTagMetadataObjectRelPOWithVersion(
        tagId, metadataObjectId, metadataObjectType, tagValue, null);
  }

  /**
   * Builds a tag assignment with explicit creation audit metadata.
   *
   * @param tagId The tag ID.
   * @param metadataObjectId The object ID.
   * @param metadataObjectType The object type.
   * @param tagValue The optional assignment value.
   * @param audit The audit to preserve, or null to use the current principal and time.
   * @return The initialized relation row.
   */
  public static TagMetadataObjectRelPO initializeTagMetadataObjectRelPOWithVersion(
      Long tagId,
      Long metadataObjectId,
      String metadataObjectType,
      String tagValue,
      @Nullable Audit audit) {
    try {
      Audit auditInfo =
          audit == null
              ? AuditInfo.builder()
                  .withCreator(PrincipalUtils.getCurrentPrincipal().getName())
                  .withCreateTime(Instant.now())
                  .build()
              : audit;

      return TagMetadataObjectRelPO.builder()
          .withTagId(tagId)
          .withMetadataObjectId(metadataObjectId)
          .withMetadataObjectType(metadataObjectType)
          .withTagValue(tagValue == null ? "" : tagValue)
          .withAuditInfo(JsonUtils.anyFieldMapper().writeValueAsString(auditInfo))
          .withCurrentVersion(INIT_VERSION)
          .withLastVersion(INIT_VERSION)
          .withDeletedAt(DEFAULT_DELETED_AT)
          .build();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to serialize json object:", e);
    }
  }

  public static PolicyEntity fromPolicyPO(PolicyPO policyPO, Namespace namespace) {
    try {
      Policy.BuiltInType policyType = Policy.BuiltInType.fromPolicyType(policyPO.getPolicyType());
      // Skip PolicyContent.validate() so stricter checks added after write do not break load,
      // rename, comment, or enable of already-stored policies. Create/UpdateContent still validate.
      return PolicyEntity.builder()
          .withId(policyPO.getPolicyId())
          .withName(policyPO.getPolicyName())
          .withNamespace(namespace)
          .withPolicyType(policyType)
          .withComment(policyPO.getPolicyVersionPO().getPolicyComment())
          .withEnabled(policyPO.getPolicyVersionPO().isEnabled())
          .withContent(
              JsonUtils.anyFieldMapper()
                  .readValue(policyPO.getPolicyVersionPO().getContent(), policyType.contentClass()))
          .withAuditInfo(
              JsonUtils.anyFieldMapper().readValue(policyPO.getAuditInfo(), AuditInfo.class))
          .buildSkippingContentValidation();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to deserialize json object:", e);
    }
  }

  public static List<PolicyEntity> fromPolicyPOs(List<PolicyPO> policyPOs, Namespace namespace) {
    return policyPOs.stream().map(po -> fromPolicyPO(po, namespace)).collect(Collectors.toList());
  }

  public static PolicyPO initializePolicyPOWithVersion(
      PolicyEntity policyEntity, PolicyPO.Builder builder) {
    try {
      String content = JsonUtils.anyFieldMapper().writeValueAsString(policyEntity.content());
      PolicyVersionPO policyVersionPO =
          PolicyVersionPO.builder()
              .withMetalakeId(builder.getMetalakeId())
              .withPolicyId(policyEntity.id())
              .withVersion(INIT_VERSION)
              .withPolicyComment(policyEntity.comment())
              .withEnabled(policyEntity.enabled())
              .withContent(content)
              .withDeletedAt(DEFAULT_DELETED_AT)
              .build();
      return builder
          .withPolicyId(policyEntity.id())
          .withPolicyName(policyEntity.name())
          .withPolicyType(policyEntity.policyType().policyType())
          .withAuditInfo(JsonUtils.anyFieldMapper().writeValueAsString(policyEntity.auditInfo()))
          .withCurrentVersion(INIT_VERSION)
          .withLastVersion(INIT_VERSION)
          .withOccVersion(INIT_VERSION)
          .withDeletedAt(DEFAULT_DELETED_AT)
          .withPolicyVersionPO(policyVersionPO)
          .build();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to serialize json object:", e);
    }
  }

  /**
   * Builds the role reference rows derived from a policy's content.
   *
   * <p>Only access control content names roles, so every other policy type yields no rows. Exact
   * duplicate names in the content collapse to one row. Names that differ as strings but compare
   * equal under the backend's collation, such as "analyst" and "analyst " on MySQL, are not
   * collapsed here; the insert rejects them as naming one role twice, the same way the role table
   * would.
   *
   * <p>A role name longer than the role table allows is rejected here rather than left to the
   * database, so every backend reports it the same way and none can store a shortened name.
   *
   * @param policyId the ID of the policy row the references belong to
   * @param policyEntity the policy being written
   * @return the references the content currently names
   * @throws IllegalArgumentException if a role name is longer than a role name can be
   */
  public static List<PolicyRoleRelPO> initializePolicyRoleRelPOs(
      Long policyId, PolicyEntity policyEntity) {
    ImmutableList.Builder<PolicyRoleRelPO> relations = ImmutableList.builder();
    for (String roleName : policyRoleNames(policyEntity)) {
      relations.add(
          PolicyRoleRelPO.builder()
              .withPolicyId(policyId)
              .withRoleName(roleName)
              .withCurrentVersion(INIT_VERSION)
              .withLastVersion(INIT_VERSION)
              .withDeletedAt(DEFAULT_DELETED_AT)
              .build());
    }
    return relations.build();
  }

  /**
   * Returns the role names a policy's content names, in content order and without exact duplicates.
   * See {@link #initializePolicyRoleRelPOs} for how names are validated.
   *
   * @param policyEntity the policy being written
   * @return the role names, empty for content other than access control
   * @throws IllegalArgumentException if a role name is longer than a role name can be
   */
  public static Set<String> policyRoleNames(PolicyEntity policyEntity) {
    PolicyContent content = policyEntity.content();
    if (!(content instanceof AccessControlContent)) {
      return ImmutableSet.of();
    }

    Set<String> roleNames = new LinkedHashSet<>(((AccessControlContent) content).applicableRoles());
    for (String roleName : roleNames) {
      EntityFieldLimits.checkMaxLength(
          roleName,
          EntityFieldLimits.MAX_NAME_LENGTH,
          "applicable role name",
          Entity.EntityType.POLICY);
    }
    return Collections.unmodifiableSet(roleNames);
  }

  public static OwnerRelPO initializeOwnerRelPOsWithVersion(
      Long metalakeId,
      String ownerType,
      Long ownerId,
      String metadataObjectType,
      Long metadataObjectId) {
    try {
      AuditInfo auditInfo =
          AuditInfo.builder()
              .withCreator(PrincipalUtils.getCurrentPrincipal().getName())
              .withCreateTime(Instant.now())
              .build();
      return OwnerRelPO.builder()
          .withMetalakeId(metalakeId)
          .withOwnerId(ownerId)
          .withOwnerType(ownerType)
          .withMetadataObjectId(metadataObjectId)
          .withMetadataObjectType(metadataObjectType)
          .withAuditIfo(JsonUtils.anyFieldMapper().writeValueAsString(auditInfo))
          .withCurrentVersion(INIT_VERSION)
          .withLastVersion(INIT_VERSION)
          .withDeleteAt(DEFAULT_DELETED_AT)
          .withUpdatedAt(System.currentTimeMillis())
          .build();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to serialize json object:", e);
    }
  }

  public static ModelEntity fromModelPO(ModelPO modelPO, Namespace namespace) {
    try {
      return ModelEntity.builder()
          .withId(modelPO.getModelId())
          .withName(modelPO.getModelName())
          .withNamespace(namespace)
          .withComment(modelPO.getModelComment())
          .withLatestVersion(modelPO.getModelLatestVersion())
          .withProperties(
              JsonUtils.anyFieldMapper().readValue(modelPO.getModelProperties(), Map.class))
          .withAuditInfo(
              JsonUtils.anyFieldMapper().readValue(modelPO.getAuditInfo(), AuditInfo.class))
          .build();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to deserialize json object:", e);
    }
  }

  public static List<ModelEntity> fromModelPOs(List<ModelPO> modelPOs, Namespace namespace) {
    return modelPOs.stream().map(po -> fromModelPO(po, namespace)).collect(Collectors.toList());
  }

  public static ModelPO initializeModelPO(ModelEntity modelEntity, ModelPO.Builder builder) {
    try {
      return builder
          .withModelId(modelEntity.id())
          .withModelName(modelEntity.name())
          .withModelComment(modelEntity.comment())
          .withModelLatestVersion(modelEntity.latestVersion())
          // A new model has no earlier writes, so its concurrency version starts at 1.
          .withCurrentVersion(INIT_VERSION)
          .withLastVersion(INIT_VERSION)
          .withModelProperties(
              JsonUtils.anyFieldMapper().writeValueAsString(modelEntity.properties()))
          .withAuditInfo(JsonUtils.anyFieldMapper().writeValueAsString(modelEntity.auditInfo()))
          .withDeletedAt(DEFAULT_DELETED_AT)
          .build();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to serialize json object:", e);
    }
  }

  public static ModelVersionEntity fromModelVersionPO(
      NameIdentifier modelIdent,
      List<ModelVersionPO> modelVersionPOs,
      List<ModelVersionAliasRelPO> aliasRelPOs) {
    List<String> aliases =
        aliasRelPOs.stream()
            .map(ModelVersionAliasRelPO::getModelVersionAlias)
            .collect(Collectors.toList());

    Map<String, String> uris =
        modelVersionPOs.stream()
            .collect(
                Collectors.toMap(
                    ModelVersionPO::getModelVersionUriName, ModelVersionPO::getModelVersionUri));
    ModelVersionPO modelVersionPO = modelVersionPOs.get(0);
    try {
      return ModelVersionEntity.builder()
          .withModelIdentifier(modelIdent)
          .withVersion(modelVersionPO.getModelVersion())
          .withAliases(aliases)
          .withComment(modelVersionPO.getModelVersionComment())
          .withUris(uris)
          .withProperties(
              JsonUtils.anyFieldMapper()
                  .readValue(modelVersionPO.getModelVersionProperties(), Map.class))
          .withAuditInfo(
              JsonUtils.anyFieldMapper().readValue(modelVersionPO.getAuditInfo(), AuditInfo.class))
          .build();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to deserialize json object:", e);
    }
  }

  /**
   * Creates a {@link ModelPO} for a model update.
   *
   * <p>The parent metalake, catalog, and schema IDs stay unchanged. The model fields come from the
   * new entity, and the shared concurrency version advances by one.
   *
   * @param oldModelPO the model record read before the update
   * @param newModel the updated model entity
   * @return the model record to store
   */
  public static ModelPO updateModelPO(ModelPO oldModelPO, ModelEntity newModel) {
    long nextModelVersion = oldModelPO.getCurrentVersion() + 1;
    try {
      return ModelPO.builder()
          .withModelId(newModel.id())
          .withModelName(newModel.name())
          .withMetalakeId(oldModelPO.getMetalakeId())
          .withCatalogId(oldModelPO.getCatalogId())
          .withSchemaId(oldModelPO.getSchemaId())
          .withModelComment(newModel.comment())
          .withModelLatestVersion(newModel.latestVersion())
          // Reserve the next shared concurrency version for this model change. The guard on the
          // write matches current_version, so that column is what the next version is derived from;
          // last_version only mirrors it.
          .withCurrentVersion(nextModelVersion)
          .withLastVersion(nextModelVersion)
          .withModelProperties(JsonUtils.anyFieldMapper().writeValueAsString(newModel.properties()))
          .withAuditInfo(JsonUtils.anyFieldMapper().writeValueAsString(newModel.auditInfo()))
          .withDeletedAt(DEFAULT_DELETED_AT)
          .build();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to serialize json object:", e);
    }
  }

  /**
   * Update ModelVersionPO with new ModelVersionEntity object, metalakeID, catalogID, schemaID and
   * modelID will be the same as the old one. uri, comment, properties, version and auditInfo will
   * be updated.
   *
   * @param oldModelVersionPO the old ModelVersionPO object
   * @param newModelVersion the new ModelVersionEntity object
   * @return the updated ModelVersionPO object
   */
  public static ModelVersionPO updateModelVersionPO(
      ModelVersionPO oldModelVersionPO, ModelVersionEntity newModelVersion) {
    try {
      return ModelVersionPO.builder()
          .withModelId(oldModelVersionPO.getModelId())
          .withMetalakeId(oldModelVersionPO.getMetalakeId())
          .withCatalogId(oldModelVersionPO.getCatalogId())
          .withSchemaId(oldModelVersionPO.getSchemaId())
          // The modelVersionUriName and modelVersionUri here are not actually used.
          // They are only used for occupying positions to avoid verification failures.
          .withModelVersionUriName(oldModelVersionPO.getModelVersionUriName())
          .withModelVersionUri(oldModelVersionPO.getModelVersionUri())
          .withModelVersion(oldModelVersionPO.getModelVersion())
          .withModelVersionComment(newModelVersion.comment())
          .withModelVersionProperties(
              JsonUtils.anyFieldMapper().writeValueAsString(newModelVersion.properties()))
          .withAuditInfo(JsonUtils.anyFieldMapper().writeValueAsString(newModelVersion.auditInfo()))
          .withDeletedAt(DEFAULT_DELETED_AT)
          .build();
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to serialize json object:", e);
    }
  }

  /**
   * Construct a list of new {@link ModelVersionAliasRelPO} objects for the updated model version,
   * one entry per alias in the new model version.
   *
   * @param oldModelVersionAliasRelPOs The old ModelVersionAliasRelPOs list
   * @param newModelVersion The new {@link ModelVersionEntity} object
   * @param modelId The DB ID of the model entity
   * @return A list of new {@link ModelVersionAliasRelPO} objects, one per alias
   */
  public static List<ModelVersionAliasRelPO> updateModelVersionAliasRelPO(
      List<ModelVersionAliasRelPO> oldModelVersionAliasRelPOs,
      ModelVersionEntity newModelVersion,
      Long modelId) {

    if (!oldModelVersionAliasRelPOs.isEmpty()) {
      ModelVersionAliasRelPO oldModelVersionAliasRelPO = oldModelVersionAliasRelPOs.get(0);
      return newModelVersion.aliases().stream()
          .map(
              alias ->
                  createAliasRelPO(
                      oldModelVersionAliasRelPO.getModelId(),
                      oldModelVersionAliasRelPO.getModelVersion(),
                      alias))
          .collect(Collectors.toList());
    } else {
      return newModelVersion.aliases().stream()
          .map(alias -> createAliasRelPO(modelId, newModelVersion.version(), alias))
          .collect(Collectors.toList());
    }
  }

  public static List<ModelVersionPO> initializeModelVersionPO(
      ModelVersionEntity modelVersionEntity, Long modelId) {
    try {
      String modelVersionProperties =
          JsonUtils.anyFieldMapper().writeValueAsString(modelVersionEntity.properties());
      String modelVersionAuditInfo =
          JsonUtils.anyFieldMapper().writeValueAsString(modelVersionEntity.auditInfo());
      return modelVersionEntity.uris().entrySet().stream()
          .map(
              entry ->
                  ModelVersionPO.builder()
                      .withModelId(modelId)
                      // Note that version set here will not be used when inserting into database,
                      // it will directly use the version from the query to avoid concurrent version
                      // conflict.
                      .withModelVersion(modelVersionEntity.version())
                      .withModelVersionComment(modelVersionEntity.comment())
                      .withModelVersionUriName(entry.getKey())
                      .withModelVersionUri(entry.getValue())
                      .withModelVersionProperties(modelVersionProperties)
                      .withAuditInfo(modelVersionAuditInfo)
                      .withDeletedAt(DEFAULT_DELETED_AT)
                      .build())
          .collect(Collectors.toList());
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to serialize json object:", e);
    }
  }

  public static List<ModelVersionAliasRelPO> initializeModelVersionAliasRelPO(
      ModelVersionEntity modelVersionEntity, Long modelId) {
    return modelVersionEntity.aliases().stream()
        .map(
            a ->
                ModelVersionAliasRelPO.builder()
                    // Note that version set here will not be used when inserting into database, it
                    // will directly use the version from the query to avoid concurrent version
                    // conflict.
                    .withModelVersion(modelVersionEntity.version())
                    .withModelVersionAlias(a)
                    .withModelId(modelId)
                    .withDeletedAt(DEFAULT_DELETED_AT)
                    .build())
        .collect(Collectors.toList());
  }

  private static PolicyPO buildNextPolicyPOVersion(
      PolicyPO oldPolicyPO,
      String policyName,
      String policyType,
      String auditInfo,
      String policyComment,
      boolean enabled,
      String content) {
    // Every successful policy alter advances the OCC token, which is the value the CAS compares.
    Long occVersion = oldPolicyPO.getOccVersion() + 1;

    // The current version is the join key reads use to find the policy content, so it may only
    // point at a version that has a stored snapshot. An alter that leaves comment, enabled and
    // content untouched keeps it where it is and writes no snapshot, so the row keeps pointing at
    // the one it already has.
    PolicyVersionPO storedVersionPO = oldPolicyPO.getPolicyVersionPO();
    if (storedVersionPO != null
        && Objects.equals(storedVersionPO.getPolicyComment(), policyComment)
        && storedVersionPO.isEnabled() == enabled
        && Objects.equals(oldPolicyPO.getPolicyType(), policyType)
        && policyContentUnchanged(storedVersionPO.getContent(), content, policyType)) {
      return PolicyPO.builder()
          .withPolicyId(oldPolicyPO.getPolicyId())
          .withPolicyName(policyName)
          .withPolicyType(policyType)
          .withMetalakeId(oldPolicyPO.getMetalakeId())
          .withAuditInfo(auditInfo)
          .withCurrentVersion(oldPolicyPO.getCurrentVersion())
          .withLastVersion(oldPolicyPO.getLastVersion())
          .withOccVersion(occVersion)
          .withDeletedAt(DEFAULT_DELETED_AT)
          .withPolicyVersionPO(storedVersionPO)
          .build();
    }

    Long nextVersion = Math.max(oldPolicyPO.getCurrentVersion(), oldPolicyPO.getLastVersion()) + 1;
    PolicyVersionPO newPolicyVersionPO =
        PolicyVersionPO.builder()
            .withMetalakeId(oldPolicyPO.getMetalakeId())
            .withPolicyId(oldPolicyPO.getPolicyId())
            .withVersion(nextVersion)
            .withPolicyComment(policyComment)
            .withEnabled(enabled)
            .withContent(content)
            .withDeletedAt(DEFAULT_DELETED_AT)
            .build();
    return PolicyPO.builder()
        .withPolicyId(oldPolicyPO.getPolicyId())
        .withPolicyName(policyName)
        .withPolicyType(policyType)
        .withMetalakeId(oldPolicyPO.getMetalakeId())
        .withAuditInfo(auditInfo)
        .withCurrentVersion(nextVersion)
        .withLastVersion(nextVersion)
        .withOccVersion(occVersion)
        .withDeletedAt(DEFAULT_DELETED_AT)
        .withPolicyVersionPO(newPolicyVersionPO)
        .build();
  }

  private static AuditInfo roleAssignmentAudit(AuditInfo principalAudit) {
    // New relations are created by the principal mutation, rather than its original creation.
    // Initial assignments on principal creation have no modification audit yet.
    return AuditInfo.builder()
        .withCreator(
            principalAudit.lastModifier() != null
                ? principalAudit.lastModifier()
                : principalAudit.creator())
        .withCreateTime(
            principalAudit.lastModifiedTime() != null
                ? principalAudit.lastModifiedTime()
                : principalAudit.createTime())
        .build();
  }

  private static boolean policyContentUnchanged(
      String storedContent, String newContent, String policyType) {
    if (Objects.equals(storedContent, newContent)) {
      return true;
    }

    // Sets in policy content can serialize in a different order after a read/write round trip.
    // Compare the content objects so an audit-only update does not allocate a redundant snapshot.
    try {
      Class<? extends PolicyContent> contentClass =
          Policy.BuiltInType.fromPolicyType(policyType).contentClass();
      return Objects.equals(
          JsonUtils.anyFieldMapper().readValue(storedContent, contentClass),
          JsonUtils.anyFieldMapper().readValue(newContent, contentClass));
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to deserialize policy content:", e);
    }
  }

  private static ModelVersionAliasRelPO createAliasRelPO(Long modelId, int version, String alias) {
    return ModelVersionAliasRelPO.builder()
        .withModelVersion(version)
        .withModelVersionAlias(alias)
        .withModelId(modelId)
        .withDeletedAt(DEFAULT_DELETED_AT)
        .build();
  }
}
