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

import static org.apache.gravitino.SupportsDomainOperations.JOINED_DOMAIN_BATCH_SIZE;
import static org.apache.gravitino.SupportsDomainOperations.MEMBERSHIP_LOOKUP_BATCH_SIZE;
import static org.apache.gravitino.metrics.source.MetricsSource.GRAVITINO_RELATIONAL_STORE_METRIC_NAME;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.HashBasedTable;
import com.google.common.collect.Lists;
import com.google.common.collect.Table;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.gravitino.AssociationCheck;
import org.apache.gravitino.Audit;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityAlreadyExistsException;
import org.apache.gravitino.HasIdentifier;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.RelationEdgeTarget;
import org.apache.gravitino.RelationUpdateResult;
import org.apache.gravitino.RelationalEntity;
import org.apache.gravitino.SupportsRelationOperations;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.exceptions.NoSuchTagException;
import org.apache.gravitino.exceptions.TagAlreadyExistsException;
import org.apache.gravitino.json.JsonUtils;
import org.apache.gravitino.meta.DomainEntity;
import org.apache.gravitino.meta.GenericEntity;
import org.apache.gravitino.meta.NamespacedEntityId;
import org.apache.gravitino.meta.TagEntity;
import org.apache.gravitino.metrics.Monitored;
import org.apache.gravitino.policy.HiddenPolicyTag;
import org.apache.gravitino.storage.relational.mapper.MetalakeMetaMapper;
import org.apache.gravitino.storage.relational.mapper.OwnerMetaMapper;
import org.apache.gravitino.storage.relational.mapper.PolicyTagRelMapper;
import org.apache.gravitino.storage.relational.mapper.SecurableObjectMapper;
import org.apache.gravitino.storage.relational.mapper.TagMetaMapper;
import org.apache.gravitino.storage.relational.mapper.TagMetadataObjectRelMapper;
import org.apache.gravitino.storage.relational.po.DomainAssignmentPO;
import org.apache.gravitino.storage.relational.po.MetalakePO;
import org.apache.gravitino.storage.relational.po.PolicyTagRelPO;
import org.apache.gravitino.storage.relational.po.TagMetadataObjectRelPO;
import org.apache.gravitino.storage.relational.po.TagPO;
import org.apache.gravitino.storage.relational.po.TagRelationTagPO;
import org.apache.gravitino.storage.relational.utils.ExceptionUtils;
import org.apache.gravitino.storage.relational.utils.POConverters;
import org.apache.gravitino.storage.relational.utils.SessionUtils;
import org.apache.gravitino.tag.Tag;
import org.apache.gravitino.tag.TagAssignment;
import org.apache.gravitino.tag.TagAssignmentMode;
import org.apache.gravitino.tag.TagValue;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.NamespaceUtil;

public class TagMetaService {

  private static final TypeReference<Map<String, String>> PROPERTY_MAP_TYPE =
      new TypeReference<Map<String, String>>() {};

  // One domain batch can contribute many more object IDs than domains.
  private static final int NAME_LOOKUP_BATCH_SIZE = 10_000;
  private static final TagMetaService INSTANCE = new TagMetaService();

  public static TagMetaService getInstance() {
    return INSTANCE;
  }

  private TagMetaService() {}

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "listTagsByNamespace")
  public List<TagEntity> listTagsByNamespace(Namespace ns) {
    String metalakeName = ns.level(0);
    List<TagPO> tagPOs =
        SessionUtils.getWithoutCommit(
            TagMetaMapper.class, mapper -> mapper.listTagPOsByMetalake(metalakeName));
    return tagPOs.stream()
        .map(tagPO -> POConverters.fromTagPO(tagPO, ns))
        .collect(Collectors.toList());
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "getTagByIdentifier")
  public TagEntity getTagByIdentifier(NameIdentifier ident) {
    String metalakeName = ident.namespace().level(0);
    TagPO tagPO = getTagPOByMetalakeAndName(metalakeName, ident.name());
    return POConverters.fromTagPO(tagPO, ident.namespace());
  }

  @Monitored(metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME, baseMetricName = "insertTag")
  public void insertTag(TagEntity tagEntity, boolean overwritten) throws IOException {
    Namespace ns = tagEntity.namespace();
    String metalakeName = ns.level(0);

    try {
      MetalakePO metalakePO = MetalakeMetaService.getInstance().requireMetalakeByName(metalakeName);

      TagPO.Builder builder = TagPO.builder().withMetalakeId(metalakePO.getMetalakeId());
      TagPO tagPO = POConverters.initializeTagPOWithVersion(tagEntity, builder);

      SessionUtils.doMultipleWithCommit(
          () -> lockMetalakeForTagCreate(metalakePO),
          () -> insertTagWithoutCommit(tagEntity, tagPO, overwritten));
    } catch (RuntimeException e) {
      try {
        ExceptionUtils.checkSQLException(
            e, Entity.EntityType.TAG, tagEntity.nameIdentifier().toString());
      } catch (EntityAlreadyExistsException duplicate) {
        if (overwritten) {
          // A missing-row locking read does not fence a concurrent insert at READ_COMMITTED.
          // Propagate the conflict so the whole transaction is rolled back before retrying.
          throw ExceptionUtils.concurrentModification(
              Entity.EntityType.TAG, tagEntity.nameIdentifier());
        }
        throw duplicate;
      }
      throw e;
    }
  }

  @Monitored(metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME, baseMetricName = "updateTag")
  public <E extends Entity & HasIdentifier> TagEntity updateTag(
      NameIdentifier identifier, Function<E, E> updater) throws IOException {
    String metalakeName = identifier.namespace().level(0);

    try {
      TagPO tagPO = getTagPOByMetalakeAndName(metalakeName, identifier.name());
      TagEntity oldTagEntity = POConverters.fromTagPO(tagPO, identifier.namespace());
      TagEntity updatedTagEntity = (TagEntity) updater.apply((E) oldTagEntity);
      TagPO updatedTagPO = POConverters.updateTagPOWithVersion(tagPO, updatedTagEntity);
      boolean enablingMultiValue = validateAssignmentModeChange(tagPO, updatedTagPO);
      Preconditions.checkArgument(
          Objects.equals(oldTagEntity.id(), updatedTagEntity.id()),
          "The updated tag entity id: %s must have the same id as the old entity id %s",
          updatedTagEntity.id(),
          oldTagEntity.id());

      Integer result =
          SessionUtils.doWithCommitAndFetchResult(
              TagMetaMapper.class,
              mapper -> {
                if (enablingMultiValue) {
                  mapper.selectTagByTagIdForUpdate(tagPO.getTagId());
                  validateAssignmentLimit(tagPO);
                }
                return mapper.updateTagMeta(updatedTagPO, tagPO);
              });

      if (result == null || result == 0) {
        throw tagWriteFailure(identifier, tagPO);
      }

      return updatedTagEntity;

    } catch (RuntimeException e) {
      ExceptionUtils.checkSQLException(e, Entity.EntityType.TAG, identifier.toString());
      throw e;
    }
  }

  /** Deletes an unassociated tag. */
  public boolean deleteTag(NameIdentifier identifier) {
    return deleteTag(identifier, AssociationCheck.RESTRICT);
  }

  /** Checks associations while holding the row lock before deleting the tag. */
  @Monitored(metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME, baseMetricName = "deleteTag")
  public boolean deleteTag(NameIdentifier identifier, AssociationCheck check) {
    TagPO tagPO;
    try {
      tagPO = getTagPOByMetalakeAndName(identifier.namespace().level(0), identifier.name());
    } catch (NoSuchEntityException e) {
      return false;
    }
    return deleteTag(identifier, tagPO, check);
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "listTagsForMetadataObject")
  public List<TagEntity> listTagsForMetadataObject(
      NameIdentifier objectIdent, Entity.EntityType objectType)
      throws NoSuchTagException, IOException {
    MetadataObject metadataObject =
        NameIdentifierUtil.toMetadataObjectForRead(objectIdent, objectType);
    String metalake = objectIdent.namespace().level(0);

    List<TagPO> tagPOs = null;
    try {
      Long metadataObjectId = EntityIdService.getEntityId(objectIdent, objectType);

      tagPOs =
          SessionUtils.getWithoutCommit(
              TagMetadataObjectRelMapper.class,
              mapper ->
                  mapper.listTagPOsByMetadataObjectIdAndType(
                      metadataObjectId, metadataObject.type().toString()));
    } catch (RuntimeException e) {
      ExceptionUtils.checkSQLException(e, Entity.EntityType.TAG, objectIdent.toString());
      throw e;
    }

    return tagPOsToTagEntities(tagPOs, NamespaceUtil.ofTag(metalake));
  }

  /**
   * Lists direct tag assignments for metadata objects of one type in one metalake.
   *
   * @param objectIdentifiers source identifiers
   * @param objectType source entity type
   * @return tag relation edges with their source identifiers
   */
  public List<RelationalEntity<?>> listTagsForMetadataObjects(
      List<NameIdentifier> objectIdentifiers, Entity.EntityType objectType) {
    if (objectIdentifiers.isEmpty()) {
      return new ArrayList<>();
    }
    String metalake = objectIdentifiers.get(0).namespace().level(0);
    Map<Long, NameIdentifier> identifiersById = new LinkedHashMap<>();
    Map<NameIdentifier, List<NameIdentifier>> columnsByTable = new LinkedHashMap<>();
    for (NameIdentifier identifier : objectIdentifiers) {
      Preconditions.checkArgument(
          metalake.equals(identifier.namespace().level(0)),
          "All metadata objects must belong to the same metalake");
      if (objectType == Entity.EntityType.COLUMN) {
        columnsByTable
            .computeIfAbsent(
                NameIdentifier.of(identifier.namespace().levels()), ignored -> new ArrayList<>())
            .add(identifier);
      } else {
        identifiersById.put(EntityIdService.getEntityId(identifier, objectType), identifier);
      }
    }
    columnsByTable.forEach(
        (table, columns) -> {
          Long tableId = EntityIdService.getEntityId(table, Entity.EntityType.TABLE);
          Map<String, Long> ids =
              TableColumnMetaService.getInstance()
                  .getColumnIdsByTableIdAndNames(
                      tableId,
                      columns.stream().map(NameIdentifier::name).collect(Collectors.toList()));
          columns.forEach(column -> identifiersById.put(ids.get(column.name()), column));
        });
    MetadataObject.Type type =
        NameIdentifierUtil.toMetadataObjectForRead(objectIdentifiers.get(0), objectType).type();
    List<RelationalEntity<?>> result = new ArrayList<>();
    listDirectTagsByObjectIds(metalake, type, new ArrayList<>(identifiersById.keySet()))
        .forEach(
            (id, tags) ->
                tags.forEach(
                    tag ->
                        result.add(
                            new RelationalEntity<>(
                                SupportsRelationOperations.Type.TAG_METADATA_OBJECT_REL,
                                identifiersById.get(id),
                                objectType,
                                tag))));
    return result;
  }

  /**
   * Lists live directly assigned objects for the selected domain bindings and object types.
   *
   * @param metalake The metalake containing the domains.
   * @param domains Selected domains with backing tags.
   * @param types The candidate metadata object types.
   * @param selectedAssignments Previously resolved objects by selected domain ID. An empty map
   *     resolves names; otherwise only these objects can match, and their names are reused.
   * @return Assigned objects keyed by domain ID.
   * @throws IOException If the assignments cannot be read.
   */
  public Map<Long, List<GenericEntity>> listDomainAssignments(
      String metalake,
      List<DomainEntity> domains,
      Set<MetadataObject.Type> types,
      Map<Long, List<GenericEntity>> selectedAssignments)
      throws IOException {
    Map<Long, List<GenericEntity>> result = new LinkedHashMap<>();
    if (types.isEmpty()) {
      return result;
    }
    Table<String, Long, GenericEntity> knownObjects = HashBasedTable.create();
    for (List<GenericEntity> assignments : selectedAssignments.values()) {
      for (GenericEntity object : assignments) {
        knownObjects.put(object.type().name(), object.id(), object);
      }
    }
    // The candidate semijoin limits the returned objects even for a wide domain batch.
    int domainBatchSize =
        selectedAssignments.isEmpty() ? MEMBERSHIP_LOOKUP_BATCH_SIZE : JOINED_DOMAIN_BATCH_SIZE;
    for (List<DomainEntity> batch : Lists.partition(domains, domainBatchSize)) {
      Map<Long, DomainEntity> selected =
          batch.stream().collect(Collectors.toMap(DomainEntity::id, Function.identity()));
      List<DomainAssignmentPO> rows =
          SessionUtils.getWithoutCommit(
              TagMetadataObjectRelMapper.class,
              mapper ->
                  mapper.listDomainAssignments(
                      metalake, selected.keySet(), types, selectedAssignments.keySet()));
      // Compare with the caller's stable binding and enforce case-sensitive value matching
      // independently of the database collation. A binding without a value matches only
      // assignments without a value, which are stored as an empty value.
      List<DomainAssignmentPO> matching =
          rows.stream()
              .filter(
                  row -> {
                    DomainEntity domain = selected.get(row.getDomainId());
                    return Objects.equals(domain.backingTagId(), row.getTagId())
                        && Strings.nullToEmpty(domain.backingTagValue())
                            .equals(Strings.nullToEmpty(row.getTagValue()));
                  })
              .collect(Collectors.toList());
      Table<String, Long, GenericEntity> objects = knownObjects;
      if (selectedAssignments.isEmpty()) {
        objects = HashBasedTable.create();
        for (GenericEntity object : metadataObjectsForRelations(matching)) {
          objects.put(object.type().name(), object.id(), object);
        }
      }
      Map<Long, Set<GenericEntity>> byDomain = new LinkedHashMap<>();
      for (DomainAssignmentPO row : matching) {
        GenericEntity object = objects.get(row.getMetadataObjectType(), row.getMetadataObjectId());
        if (object != null) {
          byDomain.computeIfAbsent(row.getDomainId(), ignored -> new LinkedHashSet<>()).add(object);
        }
      }
      byDomain.forEach((id, assigned) -> result.put(id, new ArrayList<>(assigned)));
    }
    return result;
  }

  /**
   * Reads direct tag assignments in bounded batches without resolving object names to IDs.
   *
   * @param metalake The metalake containing the objects.
   * @param type The metadata object type.
   * @param objectIds Stable metadata object IDs.
   * @return Tags with assignment values keyed by object ID.
   */
  public Map<Long, List<TagEntity>> listDirectTagsByObjectIds(
      String metalake, MetadataObject.Type type, List<Long> objectIds) {
    Map<Long, List<TagEntity>> result = new LinkedHashMap<>();
    for (List<Long> batch : Lists.partition(objectIds, MEMBERSHIP_LOOKUP_BATCH_SIZE)) {
      List<TagRelationTagPO> rows =
          SessionUtils.getWithoutCommit(
              TagMetadataObjectRelMapper.class,
              mapper -> mapper.listTagPOsByMetadataObjectIdsAndType(metalake, batch, type.name()));
      Map<Long, List<TagPO>> rowsByObject = new LinkedHashMap<>();
      rows.forEach(
          row ->
              rowsByObject
                  .computeIfAbsent(row.getMetadataObjectId(), ignored -> new ArrayList<>())
                  .add(row));
      rowsByObject.forEach(
          (id, tagRows) ->
              result.put(id, tagPOsToTagEntities(tagRows, NamespaceUtil.ofTag(metalake))));
    }
    return result;
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "getTagForMetadataObject")
  public TagEntity getTagForMetadataObject(
      NameIdentifier objectIdent, Entity.EntityType objectType, NameIdentifier tagIdent)
      throws NoSuchEntityException, IOException {
    MetadataObject metadataObject =
        NameIdentifierUtil.toMetadataObjectForRead(objectIdent, objectType);
    String metalake = objectIdent.namespace().level(0);

    List<TagPO> tagPOs = null;
    try {
      Long metadataObjectId = EntityIdService.getEntityId(objectIdent, objectType);

      tagPOs =
          SessionUtils.getWithoutCommit(
              TagMetadataObjectRelMapper.class,
              mapper ->
                  mapper.getTagPOsByMetadataObjectAndTagName(
                      metadataObjectId, metadataObject.type().toString(), tagIdent.name()));
    } catch (RuntimeException e) {
      ExceptionUtils.checkSQLException(e, Entity.EntityType.TAG, tagIdent.toString());
      throw e;
    }

    if (tagPOs == null || tagPOs.isEmpty()) {
      throw new NoSuchEntityException(
          NoSuchEntityException.NO_SUCH_ENTITY_MESSAGE,
          Entity.EntityType.TAG.name().toLowerCase(),
          tagIdent.name());
    }

    return tagPOsToTagEntities(tagPOs, NamespaceUtil.ofTag(metalake)).get(0);
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "listAssociatedMetadataObjectsForTag")
  public List<GenericEntity> listAssociatedMetadataObjectsForTag(NameIdentifier tagIdent)
      throws IOException {
    return listAssociatedMetadataObjectsForTag(tagIdent, null);
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "listAssociatedMetadataObjectsForTagByValue")
  public List<GenericEntity> listAssociatedMetadataObjectsForTag(
      NameIdentifier tagIdent, @Nullable String value) throws IOException {
    String metalakeName = tagIdent.namespace().level(0);
    String tagName = tagIdent.name();

    try {
      List<TagMetadataObjectRelPO> tagMetadataObjectRelPOs =
          SessionUtils.doWithCommitAndFetchResult(
              TagMetadataObjectRelMapper.class,
              mapper ->
                  value == null
                      ? mapper.listTagMetadataObjectRelsByMetalakeAndTagName(metalakeName, tagName)
                      : mapper.listTagMetadataObjectRelsByMetalakeAndTagNameAndValue(
                          metalakeName, tagName, value));

      return metadataObjectsForRelations(tagMetadataObjectRelPOs);
    } catch (RuntimeException e) {
      ExceptionUtils.checkSQLException(e, Entity.EntityType.TAG, tagIdent.toString());
      throw e;
    }
  }

  /**
   * Lists live objects carrying a tag by its stable ID, without resolving a tag name.
   *
   * @param metalake The metalake name.
   * @param tagId The stable tag ID.
   * @param value The exact assignment value, or null for every value.
   * @return The live assigned objects; an absent or deleted tag contributes none.
   * @throws IOException If the objects cannot be read.
   */
  public List<GenericEntity> listAssociatedMetadataObjectsForTagId(
      String metalake, long tagId, @Nullable String value) throws IOException {
    try {
      List<TagMetadataObjectRelPO> relations =
          SessionUtils.doWithCommitAndFetchResult(
              TagMetadataObjectRelMapper.class,
              mapper -> mapper.listTagMetadataObjectRelsByTagId(metalake, tagId, value));
      // Enforce exact value equality independently of the database collation.
      return metadataObjectsForRelations(
          relations.stream()
              .filter(rel -> value == null || value.equals(rel.getTagValue()))
              .collect(Collectors.toList()));
    } catch (RuntimeException e) {
      ExceptionUtils.checkSQLException(e, Entity.EntityType.TAG, metalake + "/tag-id/" + tagId);
      throw e;
    }
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "associateTagsWithMetadataObject")
  public List<TagEntity> associateTagsWithMetadataObject(
      NameIdentifier objectIdent,
      Entity.EntityType objectType,
      NameIdentifier[] tagsToAdd,
      NameIdentifier[] tagsToRemove)
      throws NoSuchEntityException, EntityAlreadyExistsException, IOException {
    return associateTagValuesWithMetadataObject(
            objectIdent,
            objectType,
            toValuelessTagValues(tagsToAdd),
            toValuelessTagValues(tagsToRemove),
            true /* failOnDuplicateValuelessAssignment */,
            null)
        .entities();
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "associateTagValuesWithMetadataObject")
  public List<TagEntity> associateTagValuesWithMetadataObject(
      NameIdentifier objectIdent,
      Entity.EntityType objectType,
      TagValue[] tagsToAdd,
      TagValue[] tagsToRemove)
      throws NoSuchEntityException, EntityAlreadyExistsException, IOException {
    return associateTagValuesWithMetadataObject(
            objectIdent,
            objectType,
            tagsToAdd,
            tagsToRemove,
            false /* failOnDuplicateValuelessAssignment */,
            null)
        .entities();
  }

  /**
   * Associates tag values while preserving explicit relation creation audit metadata.
   *
   * @param objectIdent The metadata object identifier.
   * @param objectType The metadata object entity type.
   * @param tagsToAdd Assignments to add.
   * @param tagsToRemove Assignments to remove.
   * @param auditInfo Explicit audit metadata, or null to use the current principal and time.
   * @return The resulting tag assignments.
   * @throws IOException If storage or serialization fails.
   */
  public List<TagEntity> associateTagValuesWithMetadataObject(
      NameIdentifier objectIdent,
      Entity.EntityType objectType,
      TagValue[] tagsToAdd,
      TagValue[] tagsToRemove,
      @Nullable Audit auditInfo)
      throws IOException {
    return associateTagValuesWithMetadataObject(
            objectIdent, objectType, tagsToAdd, tagsToRemove, false, auditInfo)
        .entities();
  }

  /**
   * Updates tag values and returns explicit transaction-local change attribution.
   *
   * @param objectIdent The metadata object identifier.
   * @param objectType The metadata object type.
   * @param tagsToAdd The requested additions.
   * @param tagsToRemove The requested removals.
   * @param auditInfo Optional creation audit metadata.
   * @return The final assignments and actual changed pairs.
   * @throws IOException If storage fails.
   */
  public RelationUpdateResult<TagEntity> associateTagValuesWithMetadataObjectWithResult(
      NameIdentifier objectIdent,
      Entity.EntityType objectType,
      TagValue[] tagsToAdd,
      TagValue[] tagsToRemove,
      @Nullable Audit auditInfo)
      throws IOException {
    return associateTagValuesWithMetadataObject(
        objectIdent, objectType, tagsToAdd, tagsToRemove, false, auditInfo);
  }

  /**
   * Runs one assignment change in a single transaction, so the tag rows stay locked from the moment
   * they are read until the relation rows are rewritten and read back. A conflict rolls the whole
   * change back instead of leaving a half-applied assignment set behind.
   *
   * <p>The mapper handed to the callback is unused: the call is only here to open and close the
   * transaction around work that talks to several mappers.
   */
  private RelationUpdateResult<TagEntity> associateTagValuesWithMetadataObject(
      NameIdentifier objectIdent,
      Entity.EntityType objectType,
      TagValue[] tagsToAdd,
      TagValue[] tagsToRemove,
      boolean failOnDuplicateValuelessAssignment,
      @Nullable Audit auditInfo)
      throws NoSuchEntityException, EntityAlreadyExistsException, IOException {
    try {
      return SessionUtils.doWithCommitAndFetchResult(
          TagMetaMapper.class,
          ignored -> {
            try {
              return associateTagValuesWithMetadataObjectWithoutCommit(
                  objectIdent,
                  objectType,
                  tagsToAdd,
                  tagsToRemove,
                  failOnDuplicateValuelessAssignment,
                  auditInfo);
            } catch (IOException e) {
              // The callback cannot throw a checked exception, so the IOException raised while
              // reading a tag's allowed values is carried across the boundary and unwrapped below.
              throw new UncheckedIOException(e);
            }
          });
    } catch (UncheckedIOException e) {
      throw e.getCause();
    }
  }

  private RelationUpdateResult<TagEntity> associateTagValuesWithMetadataObjectWithoutCommit(
      NameIdentifier objectIdent,
      Entity.EntityType objectType,
      TagValue[] tagsToAdd,
      TagValue[] tagsToRemove,
      boolean failOnDuplicateValuelessAssignment,
      @Nullable Audit auditInfo)
      throws NoSuchEntityException, EntityAlreadyExistsException, IOException {
    MetadataObject metadataObject = NameIdentifierUtil.toMetadataObject(objectIdent, objectType);
    String metalake = objectIdent.namespace().level(0);

    try {
      NamespacedEntityId observedEndpoint = EntityIdService.getEntityIds(objectIdent, objectType);
      Long metadataObjectId = observedEndpoint.entityId();
      List<TagValue> tagValuesToAdd = new ArrayList<>(Arrays.asList(nullToEmpty(tagsToAdd)));
      List<TagValue> tagValuesToRemove = new ArrayList<>(Arrays.asList(nullToEmpty(tagsToRemove)));
      Set<TagValue> commonTagValues = new LinkedHashSet<>(tagValuesToAdd);
      commonTagValues.retainAll(tagValuesToRemove);
      tagValuesToAdd.removeAll(commonTagValues);
      tagValuesToRemove.removeAll(commonTagValues);

      NameIdentifier metalakeIdent = NameIdentifier.of(metalake);
      long metalakeId =
          objectType == Entity.EntityType.METALAKE
              ? observedEndpoint.entityId()
              : observedEndpoint.namespaceIds()[0];
      LiveEndpointService.lockLiveEndpoint(
          metalakeIdent, Entity.EntityType.METALAKE, new NamespacedEntityId(metalakeId));
      if (objectType != Entity.EntityType.POLICY) {
        LiveEndpointService.lockLiveEndpoint(objectIdent, objectType, observedEndpoint);
      }

      List<String> tagNamesToUpdate = tagNamesToUpdate(tagValuesToAdd, tagValuesToRemove);
      List<TagPO> tagPOsToUpdate =
          tagNamesToUpdate.isEmpty()
              ? Collections.emptyList()
              : getTagPOsByMetalakeAndNames(metalake, tagNamesToUpdate);
      tagPOsToUpdate = lockTagsForAssignment(tagPOsToUpdate);
      if (objectType == Entity.EntityType.POLICY) {
        LiveEndpointService.lockLiveEndpoint(objectIdent, objectType, observedEndpoint);
      }
      Map<String, TagPO> tagPOsByName = tagPOsByName(tagPOsToUpdate);

      List<TagPO> currentTagPOs =
          SessionUtils.getWithoutCommit(
              TagMetadataObjectRelMapper.class,
              mapper ->
                  mapper.listTagPOsByMetadataObjectIdAndType(
                      metadataObjectId, metadataObject.type().toString()));
      Map<Long, Set<Optional<String>>> activeValuesByTagId = new LinkedHashMap<>();
      for (TagPO currentTagPO : currentTagPOs) {
        trackExistingAssignment(currentTagPO, activeValuesByTagId);
      }

      Set<TagValue> previousAssignments = assignmentPairs(activeValuesByTagId, tagPOsToUpdate);
      List<Long> tagIdsToRemove = new ArrayList<>();
      List<TagMetadataObjectRelPO> tagRelsToRemove = new ArrayList<>();
      for (TagValue tagValueToRemove : tagValuesToRemove) {
        TagPO tagPO = tagPOsByName.get(tagValueToRemove.name());
        if (tagPO == null) {
          continue;
        }

        if (!tagValueToRemove.value().isPresent() && failOnDuplicateValuelessAssignment) {
          activeValuesByTagId.remove(tagPO.getTagId());
          tagIdsToRemove.add(tagPO.getTagId());
        } else {
          boolean present =
              activeValuesByTagId
                  .computeIfAbsent(tagPO.getTagId(), ignored -> new LinkedHashSet<>())
                  .remove(tagValueToRemove.value());
          if (present) {
            tagRelsToRemove.add(
                tagRelForValue(tagPO, metadataObjectId, metadataObject, tagValueToRemove));
          }
        }
      }

      Map<Long, Boolean> multiValueByTagId = new LinkedHashMap<>();
      for (TagPO tagPO : tagPOsToUpdate) {
        multiValueByTagId.put(
            tagPO.getTagId(), TagAssignmentMode.isMultiValue(tagProperties(tagPO)));
      }
      Set<TagValue> replayedValues = new LinkedHashSet<>();
      for (TagValue tagValue : tagValuesToAdd) {
        TagPO tagPO = tagPOsByName.get(tagValue.name());
        if (tagPO != null
            && activeValuesByTagId
                .getOrDefault(tagPO.getTagId(), Collections.emptySet())
                .contains(tagValue.value())) {
          replayedValues.add(tagValue);
        }
      }
      Map<String, Set<String>> requestedValues = new LinkedHashMap<>();
      for (TagValue tagValue : tagValuesToAdd) {
        if (tagValue.value().isPresent() && tagPOsByName.containsKey(tagValue.name())) {
          requestedValues
              .computeIfAbsent(tagValue.name(), ignored -> new LinkedHashSet<>())
              .add(tagValue.value().get());
        }
      }
      for (Map.Entry<String, Set<String>> entry : requestedValues.entrySet()) {
        TagPO tagPO = tagPOsByName.get(entry.getKey());
        boolean replayOnly =
            entry.getValue().stream()
                .allMatch(value -> replayedValues.contains(TagValue.of(entry.getKey(), value)));
        Preconditions.checkArgument(
            multiValueByTagId.get(tagPO.getTagId()) || entry.getValue().size() <= 1 || replayOnly,
            "Single-value tag %s accepts at most one distinct assignment value per request unless all values already exist",
            entry.getKey());
      }

      List<TagMetadataObjectRelPO> tagRelsToAdd = new ArrayList<>();
      for (TagValue tagValueToAdd : tagValuesToAdd) {
        TagPO tagPO = tagPOsByName.get(tagValueToAdd.name());
        if (tagPO == null) {
          continue;
        }

        Set<Optional<String>> activeValues =
            activeValuesByTagId.computeIfAbsent(tagPO.getTagId(), ignored -> new LinkedHashSet<>());
        Optional<String> value = tagValueToAdd.value();
        if (!value.isPresent() && activeValues.stream().anyMatch(Optional::isPresent)) {
          continue;
        }
        value.ifPresent(TagValue::validateValue);
        validateAllowedValue(tagPO, tagValueToAdd);
        if (replayedValues.contains(tagValueToAdd) || activeValues.contains(value)) {
          if (failOnDuplicateValuelessAssignment && !value.isPresent()) {
            throw new EntityAlreadyExistsException(
                "Tag %s is already associated to metadata object %s",
                tagValueToAdd.name(), metadataObject);
          }
          continue;
        }
        if (value.isPresent() && !multiValueByTagId.get(tagPO.getTagId())) {
          for (Optional<String> previous : new ArrayList<>(activeValues)) {
            if (previous.isPresent() && !previous.equals(value)) {
              activeValues.remove(previous);
              tagRelsToRemove.add(
                  tagRelForValue(
                      tagPO,
                      metadataObjectId,
                      metadataObject,
                      TagValue.of(tagValueToAdd.name(), previous.get())));
            }
          }
        }

        if (value.isPresent()) {
          if (activeValues.remove(Optional.empty())) {
            tagRelsToRemove.add(
                tagRelForValue(
                    tagPO,
                    metadataObjectId,
                    metadataObject,
                    TagValue.noValue(tagValueToAdd.name())));
          }
        }

        activeValues.add(value);
        Preconditions.checkArgument(
            !multiValueByTagId.get(tagPO.getTagId())
                || activeValues.size() <= Tag.MAX_ASSIGNMENT_VALUES,
            "Tag %s accepts at most %s assignment values per object",
            tagValueToAdd.name(),
            Tag.MAX_ASSIGNMENT_VALUES);
        tagRelsToAdd.add(
            POConverters.initializeTagMetadataObjectRelPOWithVersion(
                tagPO.getTagId(),
                metadataObjectId,
                metadataObject.type().toString(),
                tagValueToAdd.value().orElse(null),
                auditInfo));
      }

      for (TagValue tagValue : tagValuesToAdd) {
        TagPO tagPO = tagPOsByName.get(tagValue.name());
        if (tagPO != null && tagValue.value().isPresent()) {
          Preconditions.checkArgument(
              activeValuesByTagId.getOrDefault(tagPO.getTagId(), Collections.emptySet()).size()
                  <= Tag.MAX_ASSIGNMENT_VALUES,
              "Tag %s has more than %s assignment values; remove excess values before adding or replaying values",
              tagValue.name(),
              Tag.MAX_ASSIGNMENT_VALUES);
        }
      }

      if (!tagIdsToRemove.isEmpty()) {
        SessionUtils.doWithoutCommit(
            TagMetadataObjectRelMapper.class,
            mapper ->
                mapper.batchDeleteTagMetadataObjectRelsByTagIdsAndMetadataObject(
                    metadataObjectId, metadataObject.type().toString(), tagIdsToRemove));
      }
      if (!tagRelsToRemove.isEmpty()) {
        SessionUtils.doWithoutCommit(
            TagMetadataObjectRelMapper.class,
            mapper ->
                mapper.batchDeleteTagMetadataObjectRelsByTagIdsAndValuesAndMetadataObject(
                    metadataObjectId, metadataObject.type().toString(), tagRelsToRemove));
      }
      if (!tagRelsToAdd.isEmpty()) {
        SessionUtils.doWithoutCommit(
            TagMetadataObjectRelMapper.class,
            mapper -> mapper.batchInsertTagMetadataObjectRels(tagRelsToAdd));
      }

      List<TagPO> tagPOs =
          SessionUtils.getWithoutCommit(
              TagMetadataObjectRelMapper.class,
              mapper ->
                  mapper.listTagPOsByMetadataObjectIdAndType(
                      metadataObjectId, metadataObject.type().toString()));

      Set<TagValue> added = assignmentPairs(activeValuesByTagId, tagPOsToUpdate);
      Set<TagValue> removed = new LinkedHashSet<>(previousAssignments);
      removed.removeAll(added);
      added.removeAll(previousAssignments);
      return RelationUpdateResult.withChanges(
          tagPOsToTagEntities(tagPOs, NamespaceUtil.ofTag(metalake)),
          assignmentTargets(metalake, added),
          assignmentTargets(metalake, removed));

    } catch (RuntimeException e) {
      ExceptionUtils.throwIfLockWaitTimeout(
          e,
          String.format(
              "The tags of %s %s",
              metadataObject.type().name().toLowerCase(Locale.ROOT), objectIdent));
      ExceptionUtils.checkSQLException(e, Entity.EntityType.TAG, objectIdent.toString());
      throw e;
    }
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "deleteTagMetasByLegacyTimeline")
  public int deleteTagMetasByLegacyTimeline(long legacyTimeline, int limit) {
    int[] tagDeletedCount = new int[] {0};
    int[] tagMetadataObjectRelDeletedCount = new int[] {0};
    int[] policyTagRelDeletedCount = new int[] {0};

    SessionUtils.doMultipleWithCommit(
        () ->
            tagDeletedCount[0] =
                SessionUtils.getWithoutCommit(
                    TagMetaMapper.class,
                    mapper -> mapper.deleteTagMetasByLegacyTimeline(legacyTimeline, limit)),
        () ->
            tagMetadataObjectRelDeletedCount[0] =
                SessionUtils.getWithoutCommit(
                    TagMetadataObjectRelMapper.class,
                    mapper -> mapper.deleteTagEntityRelsByLegacyTimeline(legacyTimeline, limit)),
        () ->
            policyTagRelDeletedCount[0] =
                SessionUtils.getWithoutCommit(
                    PolicyTagRelMapper.class,
                    mapper -> mapper.deleteByLegacyTimeline(legacyTimeline, limit)));

    return tagDeletedCount[0] + tagMetadataObjectRelDeletedCount[0] + policyTagRelDeletedCount[0];
  }

  /**
   * Deletes the tag the caller observed. The delete is a compare-and-set on the observed version,
   * so a tag that changed since it was read is rejected instead of being removed, and the dependent
   * rows are cleaned up in the same transaction as the tag row itself. If another transaction
   * deletes or renames the observed tag first, this method returns {@code false}, preserving the
   * idempotent delete contract.
   *
   * <p>Callers that already hold the tag row lock can supply that row directly. Other callers use
   * {@link #deleteTag(NameIdentifier)}, which reads it first.
   */
  boolean deleteTag(NameIdentifier identifier, TagPO tagPO) {
    return deleteTag(identifier, tagPO, AssociationCheck.RESTRICT);
  }

  /** Removes the already locked internal tag as part of deleting its owning policy. */
  boolean deleteHiddenTag(NameIdentifier identifier, TagPO tagPO, long policyId) {
    Preconditions.checkArgument(HiddenPolicyTag.name(policyId).equals(tagPO.getTagName()));
    return deleteLockedTag(identifier, tagPO, () -> {});
  }

  private boolean deleteTag(NameIdentifier identifier, TagPO tagPO, AssociationCheck check) {
    return deleteLockedTag(identifier, tagPO, () -> checkAssociations(identifier, tagPO, check));
  }

  private void checkAssociations(NameIdentifier identifier, TagPO tagPO, AssociationCheck check) {
    long tagId = tagPO.getTagId();
    // Binding and assignment writers take this same row lock before changing relations.
    TagPO locked = lockTags(Collections.singletonList(tagPO)).get(tagPO.getTagId());
    if (!Objects.equals(locked.getCurrentVersion(), tagPO.getCurrentVersion())) {
      throw tagWriteFailure(identifier, tagPO);
    }
    SessionUtils.clearSessionCache();
    String metalake = identifier.namespace().level(0);
    List<PolicyTagRelPO> bindings =
        SessionUtils.getWithoutCommit(
            PolicyTagRelMapper.class,
            mapper ->
                mapper.listByTagNames(metalake, Collections.singletonList(identifier.name())));
    List<TagMetadataObjectRelPO> assignments =
        SessionUtils.getWithoutCommit(
            TagMetadataObjectRelMapper.class,
            mapper -> mapper.listTagMetadataObjectRelsByTagId(metalake, tagId, null));
    check.check(
        bindings.stream().map(PolicyTagRelPO::getPolicyName).collect(Collectors.toList()),
        metadataObjectsForRelations(assignments).stream()
            .map(
                object ->
                    MetadataObjects.parse(
                        object.name(), MetadataObject.Type.valueOf(object.type().name())))
            .collect(Collectors.toList()));
  }

  private boolean deleteLockedTag(NameIdentifier identifier, TagPO tagPO, Runnable beforeDelete) {
    long tagId = tagPO.getTagId();
    try {
      SessionUtils.doMultipleWithCommit(
          beforeDelete,
          () -> deleteTagWithVersion(identifier, tagPO),
          () ->
              SessionUtils.doWithoutCommit(
                  TagMetadataObjectRelMapper.class,
                  mapper -> mapper.softDeleteTagMetadataObjectRelsByTagId(tagId)),
          () ->
              SessionUtils.doWithoutCommit(
                  PolicyTagRelMapper.class, mapper -> mapper.softDeleteByTagId(tagId)),
          () ->
              SessionUtils.doWithoutCommit(
                  OwnerMetaMapper.class,
                  mapper ->
                      mapper.softDeleteOwnerRelByMetadataObjectIdAndType(
                          tagId, MetadataObject.Type.TAG.name())),
          () ->
              SessionUtils.doWithoutCommit(
                  SecurableObjectMapper.class,
                  mapper ->
                      mapper.softDeleteObjectRelsByMetadataObject(
                          tagId, MetadataObject.Type.TAG.name())));
    } catch (NoSuchEntityException e) {
      return false;
    }

    return true;
  }

  private static Map<String, String> tagProperties(TagPO tagPO) {
    if (tagPO.getProperties() == null) {
      return Collections.emptyMap();
    }
    try {
      return JsonUtils.anyFieldMapper().readValue(tagPO.getProperties(), PROPERTY_MAP_TYPE);
    } catch (JsonProcessingException e) {
      throw new UncheckedIOException("Failed to read tag properties", e);
    }
  }

  private static List<TagEntity> tagPOsToTagEntities(List<TagPO> tagPOs, Namespace namespace) {
    Map<Long, List<TagPO>> tagPOsByTagId = new LinkedHashMap<>();
    for (TagPO tagPO : tagPOs) {
      tagPOsByTagId.computeIfAbsent(tagPO.getTagId(), ignored -> new ArrayList<>()).add(tagPO);
    }

    return tagPOsByTagId.values().stream()
        .map(tagPOGroup -> tagPOsToTagEntity(tagPOGroup, namespace))
        .collect(Collectors.toList());
  }

  private static TagEntity tagPOsToTagEntity(List<TagPO> tagPOGroup, Namespace namespace) {
    TagPO firstTagPO = tagPOGroup.get(0);
    List<String> assignmentValues =
        tagPOGroup.stream()
            .map(TagPO::getAssignmentValue)
            .filter(Objects::nonNull)
            .distinct()
            .collect(Collectors.toList());

    TagAssignment assignment =
        assignmentValues.isEmpty()
            ? TagAssignment.noValue()
            : TagAssignment.ofValues(assignmentValues.toArray(new String[0]));
    return POConverters.fromTagPO(firstTagPO, namespace).copyWithAssignment(assignment);
  }

  private static TagValue[] toValuelessTagValues(NameIdentifier[] tags) {
    if (tags == null) {
      return null;
    }

    return Arrays.stream(tags).map(tag -> TagValue.noValue(tag.name())).toArray(TagValue[]::new);
  }

  private static TagValue[] nullToEmpty(TagValue[] tagValues) {
    return tagValues == null ? new TagValue[0] : tagValues;
  }

  private static List<String> tagNamesToUpdate(
      List<TagValue> tagsToAdd, List<TagValue> tagsToRemove) {
    Set<String> tagNames = new LinkedHashSet<>();
    tagsToAdd.stream().map(TagValue::name).forEach(tagNames::add);
    tagsToRemove.stream().map(TagValue::name).forEach(tagNames::add);
    return new ArrayList<>(tagNames);
  }

  private static Map<String, TagPO> tagPOsByName(List<TagPO> tagPOs) {
    Map<String, TagPO> tagPOsByName = new LinkedHashMap<>();
    for (TagPO tagPO : tagPOs) {
      tagPOsByName.put(tagPO.getTagName(), tagPO);
    }
    return tagPOsByName;
  }

  private static void trackExistingAssignment(
      TagPO tagPO, Map<Long, Set<Optional<String>>> activeValuesByTagId) {
    activeValuesByTagId
        .computeIfAbsent(tagPO.getTagId(), ignored -> new LinkedHashSet<>())
        .add(Optional.ofNullable(tagPO.getAssignmentValue()));
  }

  private static TagMetadataObjectRelPO tagRelForValue(
      TagPO tagPO, Long metadataObjectId, MetadataObject metadataObject, TagValue tagValue) {
    return POConverters.initializeTagMetadataObjectRelPOWithVersion(
        tagPO.getTagId(),
        metadataObjectId,
        metadataObject.type().toString(),
        tagValue.value().orElse(null));
  }

  private static Set<TagValue> assignmentPairs(
      Map<Long, Set<Optional<String>>> valuesByTagId, List<TagPO> lockedTags) {
    Set<TagValue> pairs = new LinkedHashSet<>();
    for (TagPO tag : lockedTags) {
      for (Optional<String> value :
          valuesByTagId.getOrDefault(tag.getTagId(), Collections.emptySet())) {
        pairs.add(
            value
                .map(v -> TagValue.of(tag.getTagName(), v))
                .orElseGet(() -> TagValue.noValue(tag.getTagName())));
      }
    }
    return pairs;
  }

  private static RelationEdgeTarget[] assignmentTargets(String metalake, Set<TagValue> pairs) {
    return pairs.stream()
        .map(
            pair ->
                RelationEdgeTarget.of(
                    NameIdentifierUtil.ofTag(metalake, pair.name()),
                    Entity.EntityType.TAG,
                    pair.value().orElse(null)))
        .toArray(RelationEdgeTarget[]::new);
  }

  static void validateAllowedValue(TagPO tagPO, TagValue tagValue) throws JsonProcessingException {
    TagEntity.validateAllowedValue(
        tagPO.getAllowedValues() == null
            ? null
            : JsonUtils.anyFieldMapper().readValue(tagPO.getAllowedValues(), String[].class),
        tagValue);
  }

  /**
   * Holds the parent metalake row for the rest of the transaction, so a tag cannot be created under
   * a metalake that is going away.
   *
   * <p>The lock is shared, not exclusive: many tags can be created under the same metalake at the
   * same time, while dropping the metalake takes an exclusive lock on this row, so a drop and a
   * create cannot overlap.
   *
   * <p>The name is compared again because the ID alone cannot tell a rename apart: the caller
   * looked the metalake up by name, so a renamed row means the name in the request no longer
   * exists. The metalake version is deliberately not compared, matching {@code CatalogMetaService}:
   * holding the row is what makes the create safe, and an unrelated metalake edit that commits in
   * between would otherwise reject the create for no reason.
   */
  private void lockMetalakeForTagCreate(MetalakePO observedMetalakePO) {
    OccWriteSupport.lockParentForChildWrite(
        observedMetalakePO.getMetalakeName(),
        Entity.EntityType.METALAKE,
        () ->
            SessionUtils.getWithoutCommit(
                MetalakeMetaMapper.class,
                mapper ->
                    mapper.selectMetalakeMetaByIdForShare(observedMetalakePO.getMetalakeId())),
        null,
        current -> Objects.equals(current.getMetalakeName(), observedMetalakePO.getMetalakeName()));
  }

  /**
   * Writes a new tag or replaces the active tag selected by name or stable ID.
   *
   * <p>The overwrite path uses locking reads instead of a database-specific upsert. This keeps the
   * stored tag ID and OCC sequence stable across all databases. A name-targeted overwrite that
   * races with a rename creates a new row under the now-free name instead of reverting the renamed
   * row.
   */
  private void insertTagWithoutCommit(
      TagEntity tagEntity, TagPO initializedTagPO, boolean overwritten) {
    if (!overwritten) {
      insertNewTagWithoutCommit(initializedTagPO);
      return;
    }

    TagPO existingTagPO = findAndLockTagForOverwrite(initializedTagPO);
    if (existingTagPO == null) {
      if (SessionUtils.getWithoutCommit(
              TagMetaMapper.class,
              mapper -> mapper.countDeletedTagMetasById(initializedTagPO.getTagId()))
          > 0) {
        throw new EntityAlreadyExistsException(
            "The tag ID %s is reserved by a deleted tag; use a new ID",
            initializedTagPO.getTagId());
      }
      insertNewTagWithoutCommit(initializedTagPO);
      return;
    }

    TagPO replacementTagPO = POConverters.updateTagPOWithVersion(existingTagPO, tagEntity);
    NameIdentifier observedIdentifier =
        NameIdentifier.of(tagEntity.namespace(), existingTagPO.getTagName());
    updateTagRootWithVersion(observedIdentifier, existingTagPO, replacementTagPO);
  }

  private void insertNewTagWithoutCommit(TagPO tagPO) {
    TagAssignmentMode.validateProperties(tagProperties(tagPO));
    SessionUtils.doWithoutCommit(TagMetaMapper.class, mapper -> mapper.insertTagMeta(tagPO));
  }

  private TagPO findAndLockTagForOverwrite(TagPO initializedTagPO) {
    return OccWriteSupport.findAndLockForOverwrite(
        () ->
            SessionUtils.getWithoutCommit(
                TagMetaMapper.class,
                mapper ->
                    mapper.selectTagMetaByMetalakeIdAndNameForUpdate(
                        initializedTagPO.getMetalakeId(), initializedTagPO.getTagName())),
        () ->
            SessionUtils.getWithoutCommit(
                TagMetaMapper.class,
                mapper -> mapper.selectTagByTagIdForUpdate(initializedTagPO.getTagId())),
        current -> Objects.equals(current.getMetalakeId(), initializedTagPO.getMetalakeId()));
  }

  private void updateTagRootWithVersion(NameIdentifier identifier, TagPO oldTagPO, TagPO newTagPO) {
    if (validateAssignmentModeChange(oldTagPO, newTagPO)) {
      validateAssignmentLimit(oldTagPO);
    }
    Integer updated =
        SessionUtils.getWithoutCommit(
            TagMetaMapper.class, mapper -> mapper.updateTagMeta(newTagPO, oldTagPO));
    if (updated == null || updated == 0) {
      throw tagWriteFailure(identifier, oldTagPO);
    }
  }

  private boolean validateAssignmentModeChange(TagPO oldTagPO, TagPO newTagPO) {
    Map<String, String> oldProperties = tagProperties(oldTagPO);
    Map<String, String> newProperties = tagProperties(newTagPO);
    TagAssignmentMode.validateChange(oldProperties, newProperties);
    return !TagAssignmentMode.isMultiValue(oldProperties)
        && TagAssignmentMode.isMultiValue(newProperties);
  }

  private void validateAssignmentLimit(TagPO tagPO) {
    int oversizedObjects =
        SessionUtils.getWithoutCommit(
            TagMetadataObjectRelMapper.class,
            mapper ->
                mapper.countObjectsOverAssignmentLimit(
                    tagPO.getTagId(), Tag.MAX_ASSIGNMENT_VALUES));
    Preconditions.checkArgument(
        oversizedObjects == 0,
        "Tag %s has objects with more than %s assignment values; remove excess values before enabling %s",
        tagPO.getTagName(),
        Tag.MAX_ASSIGNMENT_VALUES,
        Tag.PROPERTY_MULTI_VALUE);
  }

  private void deleteTagWithVersion(NameIdentifier identifier, TagPO observedTagPO) {
    OccWriteSupport.deleteWithVersion(
        () ->
            SessionUtils.getWithoutCommit(
                TagMetaMapper.class,
                mapper ->
                    mapper.softDeleteTagMetaByIdAndVersion(
                        observedTagPO.getTagId(), observedTagPO.getCurrentVersion())),
        () -> tagWriteFailure(identifier, observedTagPO));
  }

  private RuntimeException tagWriteFailure(NameIdentifier identifier, TagPO observedTagPO) {
    return OccWriteSupport.writeFailure(
        identifier,
        Entity.EntityType.TAG,
        () ->
            SessionUtils.getWithoutCommit(
                TagMetaMapper.class,
                mapper -> mapper.selectTagByTagIdForUpdate(observedTagPO.getTagId())),
        null,
        current ->
            Objects.equals(current.getTagName(), observedTagPO.getTagName())
                && Objects.equals(current.getMetalakeId(), observedTagPO.getMetalakeId()));
  }

  /**
   * Locks every tag taking part in an assignment change and returns the rows that still carry the
   * name the caller resolved, so the assignment cannot be written against a tag that is being
   * renamed or dropped.
   *
   * <p>The rows are locked by one statement in tag ID order, like {@link #lockTags}. Unlike that
   * method, a tag that was dropped or renamed after it was resolved is left out instead of failing
   * the change: an assignment ignores a tag name that does not exist, and whether that name
   * disappeared before or after it was resolved must not change the outcome.
   */
  @VisibleForTesting
  static List<TagPO> lockTagsForAssignment(List<TagPO> observedTagPOs) {
    if (observedTagPOs.isEmpty()) {
      return new ArrayList<>();
    }
    List<Long> tagIds =
        observedTagPOs.stream().map(TagPO::getTagId).distinct().collect(Collectors.toList());
    Map<Long, TagPO> lockedById = new LinkedHashMap<>();
    SessionUtils.getWithoutCommit(
            TagMetaMapper.class, mapper -> mapper.listTagPOsByTagIdsForUpdate(tagIds))
        .forEach(tagPO -> lockedById.put(tagPO.getTagId(), tagPO));

    List<TagPO> liveTagPOs = new ArrayList<>();
    for (TagPO observedTagPO : observedTagPOs) {
      TagPO current = lockedById.get(observedTagPO.getTagId());
      if (current != null
          && Objects.equals(current.getTagName(), observedTagPO.getTagName())
          && Objects.equals(current.getMetalakeId(), observedTagPO.getMetalakeId())) {
        liveTagPOs.add(current);
      }
    }
    return liveTagPOs;
  }

  /**
   * Locks the given tag rows and returns them as they are now, keyed by tag ID.
   *
   * <p>The rows are locked by one statement that orders them by tag ID, so callers that touch
   * overlapping tags take the row locks in the same order and queue up instead of deadlocking, and
   * a change touching many tags still costs a single round trip.
   *
   * <p>A row that is gone, or whose name or metalake no longer matches what the caller resolved by
   * name, is reported as missing: the caller asked for a tag name, and that name no longer points
   * at this row.
   */
  static Map<Long, TagPO> lockTags(List<TagPO> observedTagPOs) {
    Map<Long, TagPO> observedById = new LinkedHashMap<>();
    observedTagPOs.forEach(tagPO -> observedById.put(tagPO.getTagId(), tagPO));
    if (observedById.isEmpty()) {
      return new LinkedHashMap<>();
    }

    List<TagPO> lockedRows =
        SessionUtils.getWithoutCommit(
            TagMetaMapper.class,
            mapper -> mapper.listTagPOsByTagIdsForUpdate(new ArrayList<>(observedById.keySet())));
    Map<Long, TagPO> lockedById = new LinkedHashMap<>();
    lockedRows.forEach(tagPO -> lockedById.put(tagPO.getTagId(), tagPO));

    Map<Long, TagPO> lockedTagPOs = new LinkedHashMap<>();
    for (TagPO observedTagPO : observedById.values()) {
      TagPO lockedTagPO =
          OccWriteSupport.lockParentForChildWrite(
              observedTagPO.getTagName(),
              Entity.EntityType.TAG,
              () -> lockedById.get(observedTagPO.getTagId()),
              null,
              current ->
                  Objects.equals(current.getTagName(), observedTagPO.getTagName())
                      && Objects.equals(current.getMetalakeId(), observedTagPO.getMetalakeId()));
      lockedTagPOs.put(lockedTagPO.getTagId(), lockedTagPO);
    }
    return lockedTagPOs;
  }

  /**
   * Resolves a tag by name and locks it exclusively, in the caller's transaction, for a domain to
   * bind it as its backing tag. The tag is re-checked after it is locked, so a tag dropped or
   * renamed after it was resolved is reported as missing. The session cache is cleared before the
   * tag is resolved, so neither the tag nor the reads that follow the lock are served from earlier
   * reads in the session, such as those of a caller's outer transaction.
   *
   * @param metalakeId The metalake ID.
   * @param namespace The tag namespace of the metalake.
   * @param tagName The tag name.
   * @return The locked tag.
   * @throws NoSuchTagException If the tag does not exist.
   */
  TagEntity lockAndGetTagForDomainBinding(Long metalakeId, Namespace namespace, String tagName) {
    // Earlier reads in the session, such as those of a caller's outer transaction, may be cached:
    // the tag, which may since have been dropped and created again under a new ID, and the domains
    // bound to it, which the caller reads after the lock. Both must be read as they are now.
    SessionUtils.clearSessionCache();
    TagPO observedTagPO =
        SessionUtils.getWithoutCommit(
            TagMetaMapper.class,
            mapper -> mapper.selectTagMetaByMetalakeIdAndName(metalakeId, tagName));
    List<TagPO> lockedTagPOs =
        observedTagPO == null
            ? Collections.emptyList()
            : lockTagsForAssignment(Collections.singletonList(observedTagPO));
    if (lockedTagPOs.isEmpty()) {
      throw new NoSuchTagException(
          "Tag with name %s under metalake %s does not exist", tagName, namespace.level(0));
    }
    return POConverters.fromTagPO(lockedTagPOs.get(0), namespace);
  }

  /**
   * Inserts the new backing tag of a new domain, in the caller's transaction. The caller holds the
   * shared lock on the metalake.
   *
   * @param tagEntity The new tag.
   * @param metalakeId The metalake ID.
   * @throws TagAlreadyExistsException If a tag with the same name exists.
   */
  void insertTagOfNewDomain(TagEntity tagEntity, Long metalakeId) {
    TagPO tagPO =
        POConverters.initializeTagPOWithVersion(
            tagEntity, TagPO.builder().withMetalakeId(metalakeId));
    try {
      insertNewTagWithoutCommit(tagPO);
    } catch (RuntimeException e) {
      if (ExceptionUtils.isDuplicateKey(e)) {
        throw new TagAlreadyExistsException(
            e,
            "Tag with name %s under metalake %s already exists",
            tagEntity.name(),
            tagEntity.namespace().level(0));
      }
      throw e;
    }
  }

  private TagPO getTagPOByMetalakeAndName(String metalakeName, String tagName) {
    TagPO tagPO =
        SessionUtils.getWithoutCommit(
            TagMetaMapper.class,
            mapper -> mapper.selectTagMetaByMetalakeAndName(metalakeName, tagName));

    if (tagPO == null) {
      throw new NoSuchEntityException(
          NoSuchEntityException.NO_SUCH_ENTITY_MESSAGE,
          Entity.EntityType.TAG.name().toLowerCase(),
          tagName);
    }
    return tagPO;
  }

  public Long getTagIdByTagName(Long metalakeId, String tagName) {
    TagPO tagPO =
        SessionUtils.getWithoutCommit(
            TagMetaMapper.class,
            mapper -> mapper.selectTagMetaByMetalakeIdAndName(metalakeId, tagName));

    if (tagPO == null) {
      throw new NoSuchEntityException(
          NoSuchEntityException.NO_SUCH_ENTITY_MESSAGE,
          Entity.EntityType.TAG.name().toLowerCase(),
          tagName);
    }
    return tagPO.getTagId();
  }

  private List<TagPO> getTagPOsByMetalakeAndNames(String metalakeName, List<String> tagNames) {
    return SessionUtils.getWithoutCommit(
        TagMetaMapper.class,
        mapper -> mapper.listTagPOsByMetalakeAndTagNames(metalakeName, tagNames));
  }

  @Monitored(
      metricsSource = GRAVITINO_RELATIONAL_STORE_METRIC_NAME,
      baseMetricName = "batchGetTagByIdentifier")
  public List<TagEntity> batchGetTagByIdentifier(List<NameIdentifier> identifiers) {
    NameIdentifier firstIdent = identifiers.get(0);
    String metalakeName = firstIdent.namespace().level(0);
    List<String> tagNames =
        identifiers.stream().map(NameIdentifier::name).collect(Collectors.toList());

    return SessionUtils.doWithCommitAndFetchResult(
        TagMetaMapper.class,
        mapper -> {
          List<TagPO> tagPOs = mapper.batchSelectTagByIdentifier(metalakeName, tagNames);
          return POConverters.fromTagPOs(tagPOs, firstIdent.namespace());
        });
  }

  private List<GenericEntity> metadataObjectsForRelations(
      List<? extends TagMetadataObjectRelPO> tagMetadataObjectRelPOs) {
    List<GenericEntity> metadataObjects = Lists.newArrayList();
    Map<String, List<TagMetadataObjectRelPO>> tagMetadataObjectRelPOsByType =
        tagMetadataObjectRelPOs.stream()
            .collect(Collectors.groupingBy(TagMetadataObjectRelPO::getMetadataObjectType));

    for (Map.Entry<String, List<TagMetadataObjectRelPO>> entry :
        tagMetadataObjectRelPOsByType.entrySet()) {
      String metadataObjectType = entry.getKey();
      List<TagMetadataObjectRelPO> rels = entry.getValue();

      List<Long> metadataObjectIds =
          rels.stream()
              .map(TagMetadataObjectRelPO::getMetadataObjectId)
              .distinct()
              .collect(Collectors.toList());
      for (List<Long> batch : Lists.partition(metadataObjectIds, NAME_LOOKUP_BATCH_SIZE)) {
        Map<Long, String> metadataObjectNames =
            MetadataObjectService.TYPE_TO_FULLNAME_FUNCTION_MAP
                .get(MetadataObject.Type.valueOf(metadataObjectType))
                .apply(batch);

        for (Map.Entry<Long, String> metadataObjectName : metadataObjectNames.entrySet()) {
          String fullName = metadataObjectName.getValue();

          // Metadata object may be deleted asynchronously when we query the name, so it will
          // return null, we should skip this metadata object.
          if (fullName != null) {
            metadataObjects.add(
                GenericEntity.builder()
                    .withName(fullName)
                    .withEntityType(Entity.EntityType.valueOf(metadataObjectType))
                    .withId(metadataObjectName.getKey())
                    .build());
          }
        }
      }
    }

    return metadataObjects;
  }
}
