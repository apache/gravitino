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
package org.apache.gravitino.storage.relational.service;

import static org.apache.gravitino.metrics.source.MetricsSource.GRAVITINO_RELATIONAL_STORE_METRIC_NAME;

import com.google.common.base.Joiner;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.gravitino.Entity;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.job.JobHandle;
import org.apache.gravitino.meta.GenericEntity;
import org.apache.gravitino.metrics.Monitored;
import org.apache.gravitino.storage.relational.mapper.CatalogMetaMapper;
import org.apache.gravitino.storage.relational.mapper.DomainMetaMapper;
import org.apache.gravitino.storage.relational.mapper.FilesetMetaMapper;
import org.apache.gravitino.storage.relational.mapper.FunctionMetaMapper;
import org.apache.gravitino.storage.relational.mapper.JobTemplateMetaMapper;
import org.apache.gravitino.storage.relational.mapper.MetalakeMetaMapper;
import org.apache.gravitino.storage.relational.mapper.ModelMetaMapper;
import org.apache.gravitino.storage.relational.mapper.PolicyMetaMapper;
import org.apache.gravitino.storage.relational.mapper.SchemaMetaMapper;
import org.apache.gravitino.storage.relational.mapper.SemanticModelMetaMapper;
import org.apache.gravitino.storage.relational.mapper.TableColumnMapper;
import org.apache.gravitino.storage.relational.mapper.TableMetaMapper;
import org.apache.gravitino.storage.relational.mapper.TagMetaMapper;
import org.apache.gravitino.storage.relational.mapper.TopicMetaMapper;
import org.apache.gravitino.storage.relational.mapper.ViewMetaMapper;
import org.apache.gravitino.storage.relational.po.CatalogPO;
import org.apache.gravitino.storage.relational.po.ColumnPO;
import org.apache.gravitino.storage.relational.po.DomainPO;
import org.apache.gravitino.storage.relational.po.FilesetPO;
import org.apache.gravitino.storage.relational.po.FunctionPO;
import org.apache.gravitino.storage.relational.po.JobTemplatePO;
import org.apache.gravitino.storage.relational.po.MetalakePO;
import org.apache.gravitino.storage.relational.po.ModelPO;
import org.apache.gravitino.storage.relational.po.PolicyPO;
import org.apache.gravitino.storage.relational.po.SchemaPO;
import org.apache.gravitino.storage.relational.po.SemanticModelPO;
import org.apache.gravitino.storage.relational.po.TableNamePO;
import org.apache.gravitino.storage.relational.po.TagPO;
import org.apache.gravitino.storage.relational.po.TopicPO;
import org.apache.gravitino.storage.relational.po.ViewPO;
import org.apache.gravitino.storage.relational.utils.SessionUtils;
import org.apache.gravitino.utils.HierarchicalSchemaUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * MetadataObjectService is used for converting full name to entity id and converting entity id to
 * full name.
 */
public class MetadataObjectService {

  private static final String DOT = ".";
  private static final Joiner DOT_JOINER = Joiner.on(DOT);
  private static final Logger LOG = LoggerFactory.getLogger(MetadataObjectService.class);

  static final Map<MetadataObject.Type, Function<List<Long>, Map<Long, String>>>
      TYPE_TO_FULLNAME_FUNCTION_MAP =
          ImmutableMap.<MetadataObject.Type, Function<List<Long>, Map<Long, String>>>builder()
              .put(MetadataObject.Type.METALAKE, MetadataObjectService::getMetalakeObjectsFullName)
              .put(MetadataObject.Type.CATALOG, MetadataObjectService::getCatalogObjectsFullName)
              .put(MetadataObject.Type.SCHEMA, MetadataObjectService::getSchemaObjectsFullName)
              .put(MetadataObject.Type.TABLE, MetadataObjectService::getTableObjectsFullName)
              .put(MetadataObject.Type.FILESET, MetadataObjectService::getFilesetObjectsFullName)
              .put(MetadataObject.Type.MODEL, MetadataObjectService::getModelObjectsFullName)
              .put(MetadataObject.Type.FUNCTION, MetadataObjectService::getFunctionObjectsFullName)
              .put(MetadataObject.Type.TOPIC, MetadataObjectService::getTopicObjectsFullName)
              .put(MetadataObject.Type.VIEW, MetadataObjectService::getViewObjectsFullName)
              .put(
                  MetadataObject.Type.SEMANTIC_MODEL,
                  MetadataObjectService::getSemanticModelObjectsFullName)
              .put(MetadataObject.Type.COLUMN, MetadataObjectService::getColumnObjectsFullName)
              .put(MetadataObject.Type.TAG, MetadataObjectService::getTagObjectsFullName)
              .put(MetadataObject.Type.POLICY, MetadataObjectService::getPolicyObjectsFullName)
              .put(MetadataObject.Type.JOB, MetadataObjectService::getJobObjectsFullName)
              .put(
                  MetadataObject.Type.JOB_TEMPLATE,
                  MetadataObjectService::getJobTemplateObjectsFullName)
              .put(MetadataObject.Type.DOMAIN, MetadataObjectService::getDomainObjectsFullName)
              .put(
                  MetadataObject.Type.ONTOLOGY,
                  ids -> OntologyMetaService.getInstance().namesById(ids))
              .build();

  static final Map<MetadataObject.Type, BasePOStorageOps<?, ?>> TYPE_TO_STORAGE_OPS_MAP =
      ImmutableMap.<MetadataObject.Type, BasePOStorageOps<?, ?>>builder()
          .put(MetadataObject.Type.SCHEMA, SchemaMetaService.getInstance().ops())
          .put(MetadataObject.Type.VIEW, ViewMetaService.getInstance().ops())
          .put(MetadataObject.Type.FUNCTION, FunctionMetaService.getInstance().ops())
          .build();

  private static Map<Long, String> getPolicyObjectsFullName(List<Long> policyIds) {
    if (policyIds == null || policyIds.isEmpty()) {
      return Maps.newHashMap();
    }

    List<PolicyPO> policyPOs =
        SessionUtils.getWithoutCommit(
            PolicyMetaMapper.class, mapper -> mapper.listPolicyPOsByPolicyIds(policyIds));

    if (policyPOs == null || policyPOs.isEmpty()) {
      return Maps.newHashMap();
    }

    HashMap<Long, String> policyIdAndNameMap = new HashMap<>();

    policyPOs.forEach(
        policyPO -> policyIdAndNameMap.put(policyPO.getPolicyId(), policyPO.getPolicyName()));

    return policyIdAndNameMap;
  }

  private static Map<Long, String> getJobObjectsFullName(List<Long> jobIds) {
    if (jobIds == null || jobIds.isEmpty()) {
      return Maps.newHashMap();
    }

    return jobIds.stream()
        .collect(Collectors.toMap(jobId -> jobId, jobId -> JobHandle.JOB_ID_PREFIX + jobId));
  }

  private static Map<Long, String> getJobTemplateObjectsFullName(List<Long> jobTemplateIds) {
    if (jobTemplateIds == null || jobTemplateIds.isEmpty()) {
      return Maps.newHashMap();
    }

    List<JobTemplatePO> jobTemplatePOs =
        SessionUtils.getWithoutCommit(
            JobTemplateMetaMapper.class,
            mapper -> mapper.listJobTemplatePOsByJobTemplateIds(jobTemplateIds));

    if (jobTemplatePOs == null || jobTemplatePOs.isEmpty()) {
      return Maps.newHashMap();
    }

    HashMap<Long, String> jobTemplateIdAndNameMap = new HashMap<>();

    jobTemplatePOs.forEach(
        jobTemplatePO ->
            jobTemplateIdAndNameMap.put(
                jobTemplatePO.jobTemplateId(), jobTemplatePO.jobTemplateName()));

    return jobTemplateIdAndNameMap;
  }

  private static Map<Long, String> getTagObjectsFullName(List<Long> tagIds) {
    if (tagIds == null || tagIds.isEmpty()) {
      return Maps.newHashMap();
    }

    List<TagPO> tagPOs =
        SessionUtils.getWithoutCommit(
            TagMetaMapper.class, mapper -> mapper.listTagPOsByTagIds(tagIds));

    if (tagPOs == null || tagPOs.isEmpty()) {
      return Maps.newHashMap();
    }

    HashMap<Long, String> tagIdAndNameMap = new HashMap<>();

    tagPOs.forEach(tagPO -> tagIdAndNameMap.put(tagPO.getTagId(), tagPO.getTagName()));

    return tagIdAndNameMap;
  }

  private static Map<Long, String> getDomainObjectsFullName(List<Long> domainIds) {
    if (domainIds == null || domainIds.isEmpty()) {
      return Maps.newHashMap();
    }

    List<DomainPO> domainPOs =
        SessionUtils.getWithoutCommit(
            DomainMetaMapper.class, mapper -> mapper.listDomainPOsByDomainIds(domainIds));

    HashMap<Long, String> domainIdAndNameMap = new HashMap<>();
    if (domainPOs != null) {
      domainPOs.forEach(
          domainPO -> domainIdAndNameMap.put(domainPO.domainId(), domainPO.domainName()));
    }
    return domainIdAndNameMap;
  }

  private MetadataObjectService() {}

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "fromGenericEntities")
  public static List<MetadataObject> fromGenericEntities(List<GenericEntity> entities) {
    if (entities == null || entities.isEmpty()) {
      return Lists.newArrayList();
    }

    Map<Entity.EntityType, List<Long>> groupIdsByType =
        entities.stream()
            .collect(
                Collectors.groupingBy(
                    GenericEntity::type,
                    Collectors.mapping(GenericEntity::id, Collectors.toList())));

    List<MetadataObject> metadataObjects = Lists.newArrayList();
    for (Map.Entry<Entity.EntityType, List<Long>> entry : groupIdsByType.entrySet()) {
      MetadataObject.Type objectType = MetadataObject.Type.valueOf(entry.getKey().name());
      Map<Long, String> metadataObjectNames =
          TYPE_TO_FULLNAME_FUNCTION_MAP.get(objectType).apply(entry.getValue());

      for (Map.Entry<Long, String> metadataObjectName : metadataObjectNames.entrySet()) {
        String fullName = metadataObjectName.getValue();

        // Metadata object may be deleted asynchronously when we query the name, so it will
        // return null, we should skip this metadata object.
        if (fullName != null) {
          metadataObjects.add(MetadataObjects.parse(fullName, objectType));
        }
      }
    }

    return metadataObjects;
  }

  /**
   * Resolves a list of live entity IDs of one {@link MetadataObject.Type} to their current {@link
   * MetadataObject} identities. Missing or concurrently deleted IDs are omitted.
   *
   * @param type The metadata object type.
   * @param ids The entity IDs to resolve.
   * @return A map of live entity ID to parsed {@link MetadataObject}.
   */
  public static Map<Long, MetadataObject> resolveMetadataObjects(
      MetadataObject.Type type, List<Long> ids) {
    if (ids == null || ids.isEmpty()) {
      return Maps.newHashMap();
    }
    Function<List<Long>, Map<Long, String>> resolver = TYPE_TO_FULLNAME_FUNCTION_MAP.get(type);
    if (resolver == null) {
      throw new IllegalArgumentException("Unsupported metadata object type: " + type);
    }
    Map<Long, String> names = resolver.apply(ids);
    Map<Long, MetadataObject> result = new HashMap<>(names.size());
    for (Map.Entry<Long, String> entry : names.entrySet()) {
      if (entry.getValue() != null) {
        result.put(entry.getKey(), MetadataObjects.parse(entry.getValue(), type));
      }
    }
    return result;
  }

  /**
   * Retrieves a map of Metalake object IDs to their full names.
   *
   * @param metalakeIds A list of Metalake object IDs to fetch names for.
   * @return A Map where the key is the Metalake ID and the value is the Metalake full name. The map
   *     may contain null values for the names if its parent object is deleted. Returns an empty map
   *     if no Metalake objects are found for the given IDs. {@code @example} value of metalake full
   *     name: "metalake1.catalog1.schema1.table1"
   */
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "getMetalakeObjectsFullName")
  public static Map<Long, String> getMetalakeObjectsFullName(List<Long> metalakeIds) {
    List<MetalakePO> metalakePOs =
        SessionUtils.getWithoutCommit(
            MetalakeMetaMapper.class, mapper -> mapper.listMetalakePOsByMetalakeIds(metalakeIds));

    if (metalakePOs == null || metalakePOs.isEmpty()) {
      return new HashMap<>();
    }

    HashMap<Long, String> metalakeIdAndNameMap = new HashMap<>();

    metalakePOs.forEach(
        metalakePO ->
            metalakeIdAndNameMap.put(metalakePO.getMetalakeId(), metalakePO.getMetalakeName()));

    return metalakeIdAndNameMap;
  }

  /**
   * Retrieves a map of Fileset object IDs to their full names.
   *
   * @param filesetIds A list of Fileset object IDs to fetch names for.
   * @return A Map where the key is the Fileset ID and the value is the Fileset full name. The map
   *     may contain null values for the names if its parent object is deleted. Returns an empty map
   *     if no Fileset objects are found for the given IDs. {@code @example} value of fileset full
   *     name: "catalog1.schema1.fileset1"
   */
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "getFilesetObjectsFullName")
  public static Map<Long, String> getFilesetObjectsFullName(List<Long> filesetIds) {
    List<FilesetPO> filesetPOs =
        SessionUtils.getWithoutCommit(
            FilesetMetaMapper.class, mapper -> mapper.listFilesetPOsByFilesetIds(filesetIds));

    if (filesetPOs == null || filesetPOs.isEmpty()) {
      return new HashMap<>();
    }

    List<Long> schemaIds =
        filesetPOs.stream().map(FilesetPO::getSchemaId).collect(Collectors.toList());

    Map<Long, String> schemaIdAndNameMap = getSchemaObjectsFullName(schemaIds);

    HashMap<Long, String> filesetIdAndNameMap = new HashMap<>();

    filesetPOs.forEach(
        filesetPO -> {
          // since the schema can be deleted, we need to check the null value,
          // and when schema is deleted, we will set fullName of filesetPO to null.
          String schemaName = schemaIdAndNameMap.getOrDefault(filesetPO.getSchemaId(), null);
          if (schemaName == null) {
            LOG.warn("The schema of fileset {} may be deleted", filesetPO.getFilesetId());
            filesetIdAndNameMap.put(filesetPO.getFilesetId(), null);
            return;
          }

          String fullName = DOT_JOINER.join(schemaName, filesetPO.getFilesetName());
          filesetIdAndNameMap.put(filesetPO.getFilesetId(), fullName);
        });

    return filesetIdAndNameMap;
  }

  /**
   * Retrieves a map of Model object IDs to their full names.
   *
   * @param modelIds A list of Model object IDs to fetch names for.
   * @return A Map where the key is the Model ID and the value is the Model full name. The map may
   *     contain null values for the names if its parent object is deleted. Returns an empty map if
   *     no Model objects are found for the given IDs. {@code @example} value of model full name:
   *     "catalog1.schema1.model1"
   */
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "getModelObjectsFullName")
  public static Map<Long, String> getModelObjectsFullName(List<Long> modelIds) {
    List<ModelPO> modelPOs =
        SessionUtils.getWithoutCommit(
            ModelMetaMapper.class, mapper -> mapper.listModelPOsByModelIds(modelIds));

    if (modelPOs == null || modelPOs.isEmpty()) {
      return new HashMap<>();
    }

    List<Long> schemaIds = modelPOs.stream().map(ModelPO::getSchemaId).collect(Collectors.toList());

    Map<Long, String> schemaIdAndNameMap = getSchemaObjectsFullName(schemaIds);

    HashMap<Long, String> modelIdAndNameMap = new HashMap<>();

    modelPOs.forEach(
        modelPO -> {
          // since the schema can be deleted, we need to check the null value,
          // and when schema is deleted, we will set fullName of modelPO to null.
          String schemaName = schemaIdAndNameMap.getOrDefault(modelPO.getSchemaId(), null);
          if (schemaName == null) {
            LOG.warn("The schema of model {} may be deleted", modelPO.getModelId());
            modelIdAndNameMap.put(modelPO.getModelId(), null);
            return;
          }

          String fullName = DOT_JOINER.join(schemaName, modelPO.getModelName());
          modelIdAndNameMap.put(modelPO.getModelId(), fullName);
        });

    return modelIdAndNameMap;
  }

  /**
   * Retrieves a map of Function object IDs to their full names.
   *
   * @param functionIds A list of Function object IDs to fetch names for.
   * @return A Map where the key is the Function ID and the value is the Function full name. The map
   *     may contain null values for the names if its parent object is deleted. Returns an empty map
   *     if no Function objects are found for the given IDs. {@code @example} value of function full
   *     name: "catalog1.schema1.function1"
   */
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "getFunctionObjectsFullName")
  public static Map<Long, String> getFunctionObjectsFullName(List<Long> functionIds) {
    if (functionIds == null || functionIds.isEmpty()) {
      return Maps.newHashMap();
    }

    @SuppressWarnings("unchecked")
    BasePOStorageOps<FunctionPO, FunctionMetaMapper> ops =
        (BasePOStorageOps<FunctionPO, FunctionMetaMapper>)
            TYPE_TO_STORAGE_OPS_MAP.get(MetadataObject.Type.FUNCTION);
    List<FunctionPO> functionPOs =
        SessionUtils.getWithoutCommit(
            FunctionMetaMapper.class, mapper -> ops.listPOs(mapper, functionIds));

    if (functionPOs == null || functionPOs.isEmpty()) {
      return new HashMap<>();
    }

    List<Long> schemaIds =
        functionPOs.stream().map(FunctionPO::schemaId).collect(Collectors.toList());

    Map<Long, String> schemaIdAndNameMap = getSchemaObjectsFullName(schemaIds);

    HashMap<Long, String> functionIdAndNameMap = new HashMap<>();

    functionPOs.forEach(
        functionPO -> {
          // since the schema can be deleted, we need to check the null value,
          // and when schema is deleted, we will set fullName of functionPO to null.
          String schemaName = schemaIdAndNameMap.getOrDefault(functionPO.schemaId(), null);
          if (schemaName == null) {
            LOG.warn("The schema of function {} may be deleted", functionPO.functionId());
            functionIdAndNameMap.put(functionPO.functionId(), null);
            return;
          }

          String fullName = DOT_JOINER.join(schemaName, functionPO.functionName());
          functionIdAndNameMap.put(functionPO.functionId(), fullName);
        });

    return functionIdAndNameMap;
  }

  /**
   * Retrieves a map of Table object IDs to their full names.
   *
   * @param tableIds A list of Table object IDs to fetch names for.
   * @return A Map where the key is the Table ID and the value is the Table full name. The map may
   *     contain null values for the names if its parent object is deleted. Returns an empty map if
   *     no Table objects are found for the given IDs. {@code @example} value of table full name:
   *     "catalog1.schema1.table1"
   */
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "getTableObjectsFullName")
  public static Map<Long, String> getTableObjectsFullName(List<Long> tableIds) {
    return getTableObjectsFullName(tableIds, null);
  }

  static Map<Long, String> getTableObjectsFullName(List<Long> tableIds, @Nullable Long metalakeId) {
    if (tableIds == null || tableIds.isEmpty()) {
      return Maps.newHashMap();
    }

    List<TableNamePO> tables =
        SessionUtils.getWithoutCommit(
            TableMetaMapper.class, mapper -> mapper.listTableNamesByIds(tableIds));
    Map<Long, String> tableIdAndNameMap = new HashMap<>();
    String separator = HierarchicalSchemaUtil.schemaSeparator();
    for (TableNamePO table : tables) {
      if (metalakeId != null && !metalakeId.equals(table.getMetalakeId())) {
        continue;
      }
      String fullName = null;
      if (table.getCatalogName() != null && table.getSchemaName() != null) {
        String schema = HierarchicalSchemaUtil.physicalToLogical(table.getSchemaName(), separator);
        fullName = DOT_JOINER.join(table.getCatalogName(), schema, table.getTableName());
      }
      tableIdAndNameMap.put(table.getTableId(), fullName);
    }
    return tableIdAndNameMap;
  }

  /**
   * Retrieves a map of column object IDs to their full names.
   *
   * @param columnsIds A list of column object IDs to fetch names for.
   * @return A Map where the key is the column ID and the value is the column full name. The map may
   *     contain null values for the names if its parent object is deleted. Returns an empty map if
   *     no column objects are found for the given IDs. {@code @example} value of table full name:
   *     "catalog1.schema1.table1.column1"
   */
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "getColumnObjectsFullName")
  public static Map<Long, String> getColumnObjectsFullName(List<Long> columnsIds) {
    List<ColumnPO> columnPOs =
        SessionUtils.getWithoutCommit(
            TableColumnMapper.class, mapper -> mapper.listColumnPOsByColumnIds(columnsIds));

    if (columnPOs == null || columnPOs.isEmpty()) {
      return new HashMap<>();
    }

    List<Long> tableIds = columnPOs.stream().map(ColumnPO::getTableId).collect(Collectors.toList());
    Map<Long, String> tableIdAndNameMap = getTableObjectsFullName(tableIds);

    HashMap<Long, String> columnIdAndNameMap = new HashMap<>();

    columnPOs.forEach(
        columnPO -> {
          // A dropped column keeps a live row whose op type is DELETE, so it must be reported as
          // deleted instead of returning its last name.
          if (columnPO.getColumnOpType() == ColumnPO.ColumnOpType.DELETE.value()) {
            columnIdAndNameMap.put(columnPO.getColumnId(), null);
            return;
          }

          // since the table can be deleted, we need to check the null value,
          // and when the table is deleted, we will set fullName of column to
          // null
          String tableName = tableIdAndNameMap.getOrDefault(columnPO.getTableId(), null);
          if (tableName == null) {
            LOG.warn(
                "The table '{}' of column '{}' may be deleted",
                columnPO.getTableId(),
                columnPO.getColumnId());
            columnIdAndNameMap.put(columnPO.getColumnId(), null);
            return;
          }

          String fullName = DOT_JOINER.join(tableName, columnPO.getColumnName());
          columnIdAndNameMap.put(columnPO.getColumnId(), fullName);
        });

    return columnIdAndNameMap;
  }

  /**
   * Retrieves a map of Topic object IDs to their full names.
   *
   * @param topicIds A list of Topic object IDs to fetch names for.
   * @return A Map where the key is the Topic ID and the value is the Topic full name. The map may
   *     contain null values for the names if its parent object is deleted. Returns an empty map if
   *     no Topic objects are found for the given IDs. {@code @example} value of topic full name:
   *     "catalog1.schema1.topic1"
   */
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "getTopicObjectsFullName")
  public static Map<Long, String> getTopicObjectsFullName(List<Long> topicIds) {
    List<TopicPO> topicPOs =
        SessionUtils.getWithoutCommit(
            TopicMetaMapper.class, mapper -> mapper.listTopicPOsByTopicIds(topicIds));

    if (topicPOs == null || topicPOs.isEmpty()) {
      return new HashMap<>();
    }

    List<Long> schemaIds = topicPOs.stream().map(TopicPO::getSchemaId).collect(Collectors.toList());

    Map<Long, String> schemaIdAndNameMap = getSchemaObjectsFullName(schemaIds);

    HashMap<Long, String> topicIdAndNameMap = new HashMap<>();

    topicPOs.forEach(
        topicPO -> {
          // since the schema can be deleted, we need to check the null value,
          // and when schema is deleted, we will set fullName of topicPO to null.
          String schemaName = schemaIdAndNameMap.getOrDefault(topicPO.getSchemaId(), null);
          if (schemaName == null) {
            LOG.warn("The schema of topic {} may be deleted", topicPO.getTopicId());
            topicIdAndNameMap.put(topicPO.getTopicId(), null);
            return;
          }

          String fullName = DOT_JOINER.join(schemaName, topicPO.getTopicName());
          topicIdAndNameMap.put(topicPO.getTopicId(), fullName);
        });

    return topicIdAndNameMap;
  }

  /**
   * Retrieves a map of View object IDs to their full names.
   *
   * @param viewIds A list of View object IDs to fetch names for.
   * @return A Map where the key is the View ID and the value is the View full name. The map may
   *     contain null values for the names if its parent object is deleted. Returns an empty map if
   *     no View objects are found for the given IDs. {@code @example} value of view full name:
   *     "catalog1.schema1.view1"
   */
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "getViewObjectsFullName")
  public static Map<Long, String> getViewObjectsFullName(List<Long> viewIds) {
    @SuppressWarnings("unchecked")
    BasePOStorageOps<ViewPO, ViewMetaMapper> ops =
        (BasePOStorageOps<ViewPO, ViewMetaMapper>)
            TYPE_TO_STORAGE_OPS_MAP.get(MetadataObject.Type.VIEW);
    List<ViewPO> viewPOs =
        SessionUtils.getWithoutCommit(ViewMetaMapper.class, mapper -> ops.listPOs(mapper, viewIds));
    if (viewPOs == null || viewPOs.isEmpty()) {
      return new HashMap<>();
    }
    List<Long> schemaIds = viewPOs.stream().map(ViewPO::getSchemaId).collect(Collectors.toList());
    Map<Long, String> schemaIdAndNameMap = getSchemaObjectsFullName(schemaIds);
    HashMap<Long, String> viewIdAndNameMap = new HashMap<>();
    viewPOs.forEach(
        viewPO -> {
          // since the schema can be deleted, we need to check the null value,
          // and when schema is deleted, we will set fullName of viewPO to null.
          String schemaName = schemaIdAndNameMap.getOrDefault(viewPO.getSchemaId(), null);
          if (schemaName == null) {
            LOG.warn("The schema of view {} may be deleted", viewPO.getViewId());
            viewIdAndNameMap.put(viewPO.getViewId(), null);
            return;
          }
          String fullName = DOT_JOINER.join(schemaName, viewPO.getViewName());
          viewIdAndNameMap.put(viewPO.getViewId(), fullName);
        });
    return viewIdAndNameMap;
  }

  /**
   * Retrieves a map of Catalog object IDs to their full names.
   *
   * @param catalogIds A list of Catalog object IDs to fetch names for.
   * @return A Map where the key is the Catalog ID and the value is the Catalog full name. The map
   *     may contain null values for the names if its parent object is deleted. Returns an empty map
   *     if no Catalog objects are found for the given IDs. {@code @example} value of catalog full
   *     name: "catalog1"
   */
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "getCatalogObjectsFullName")
  public static Map<Long, String> getCatalogObjectsFullName(List<Long> catalogIds) {
    List<CatalogPO> catalogPOs =
        SessionUtils.getWithoutCommit(
            CatalogMetaMapper.class, mapper -> mapper.listCatalogPOsByCatalogIds(catalogIds));

    if (catalogPOs == null || catalogPOs.isEmpty()) {
      return new HashMap<>();
    }

    HashMap<Long, String> catalogIdAndNameMap = new HashMap<>();

    catalogPOs.forEach(
        catalogPO -> catalogIdAndNameMap.put(catalogPO.getCatalogId(), catalogPO.getCatalogName()));

    return catalogIdAndNameMap;
  }

  /**
   * Retrieves a map of Schema object IDs to their full names.
   *
   * @param schemaIds A list of Schema object IDs to fetch names for.
   * @return A Map where the key is the Schema ID and the value is the Schema full name. The map may
   *     contain null values for the names if its parent object is deleted. Returns an empty map if
   *     no Schema objects are found for the given IDs. {@code @example} value of schema full name:
   *     "catalog1.schema1"
   */
  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "getSchemaObjectsFullName")
  public static Map<Long, String> getSchemaObjectsFullName(List<Long> schemaIds) {
    @SuppressWarnings("unchecked")
    BasePOStorageOps<SchemaPO, SchemaMetaMapper> ops =
        (BasePOStorageOps<SchemaPO, SchemaMetaMapper>)
            TYPE_TO_STORAGE_OPS_MAP.get(MetadataObject.Type.SCHEMA);
    List<SchemaPO> schemaPOs =
        SessionUtils.getWithoutCommit(
            SchemaMetaMapper.class, mapper -> ops.listPOs(mapper, schemaIds));

    if (schemaPOs == null || schemaPOs.isEmpty()) {
      return new HashMap<>();
    }

    List<Long> catalogIds =
        schemaPOs.stream().map(SchemaPO::getCatalogId).collect(Collectors.toList());

    Map<Long, String> catalogIdAndNameMap = getCatalogObjectsFullName(catalogIds);

    HashMap<Long, String> schemaIdAndNameMap = new HashMap<>();

    schemaPOs.forEach(
        schemaPO -> {
          String catalogName = catalogIdAndNameMap.getOrDefault(schemaPO.getCatalogId(), null);
          if (catalogName == null) {
            LOG.warn("The catalog of schema {} may be deleted", schemaPO.getSchemaId());
            schemaIdAndNameMap.put(schemaPO.getSchemaId(), null);
            return;
          }

          String fullName = DOT_JOINER.join(catalogName, schemaPO.getSchemaName());

          schemaIdAndNameMap.put(schemaPO.getSchemaId(), fullName);
        });

    return schemaIdAndNameMap;
  }

  private static Map<Long, String> getSemanticModelObjectsFullName(List<Long> ids) {
    if (ids == null || ids.isEmpty()) {
      return Maps.newHashMap();
    }
    List<SemanticModelPO> models =
        SessionUtils.getWithoutCommit(
            SemanticModelMetaMapper.class, mapper -> mapper.listSemanticModelPOsByIds(ids));
    if (models == null || models.isEmpty()) {
      return Maps.newHashMap();
    }
    Map<Long, String> schemas =
        getSchemaObjectsFullName(
            models.stream()
                .map(SemanticModelPO::getSchemaId)
                .distinct()
                .collect(Collectors.toList()));
    Map<Long, String> names = Maps.newHashMap();
    models.forEach(
        model -> {
          String schema = schemas.get(model.getSchemaId());
          names.put(
              model.getSemanticModelId(),
              schema == null ? null : DOT_JOINER.join(schema, model.getSemanticModelName()));
        });
    return names;
  }
}
