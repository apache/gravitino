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
package org.apache.gravitino.tag;

import static org.apache.gravitino.metalake.MetalakeManager.checkMetalake;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import java.io.IOException;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityAlreadyExistsException;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.RelationEdgeTarget;
import org.apache.gravitino.RelationQuery;
import org.apache.gravitino.RelationUpdate;
import org.apache.gravitino.RelationUpdateResult;
import org.apache.gravitino.RelationalEntity;
import org.apache.gravitino.SupportsRelationOperations;
import org.apache.gravitino.catalog.CapabilityHelpers;
import org.apache.gravitino.connector.capability.Capability;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.exceptions.NoSuchMetadataObjectException;
import org.apache.gravitino.exceptions.NoSuchTagException;
import org.apache.gravitino.exceptions.NotFoundException;
import org.apache.gravitino.exceptions.OptimisticLockException;
import org.apache.gravitino.exceptions.PolicyAlreadyAssociatedException;
import org.apache.gravitino.exceptions.TagAlreadyAssociatedException;
import org.apache.gravitino.exceptions.TagAlreadyExistsException;
import org.apache.gravitino.json.PolicyAssociationSelectorSerde;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.ColumnEntity;
import org.apache.gravitino.meta.GenericEntity;
import org.apache.gravitino.meta.PolicyEntity;
import org.apache.gravitino.meta.TableEntity;
import org.apache.gravitino.meta.TagEntity;
import org.apache.gravitino.policy.AllValuesSelector;
import org.apache.gravitino.policy.Policy;
import org.apache.gravitino.policy.PolicyAssociationSelector;
import org.apache.gravitino.policy.RowFilterContent;
import org.apache.gravitino.policy.TagValueSelector;
import org.apache.gravitino.policy.TagValuesSelector;
import org.apache.gravitino.policy.sql.RestrictedSqlExpressionParserFacade;
import org.apache.gravitino.policy.sql.SqlDefinition;
import org.apache.gravitino.policy.sql.SqlType;
import org.apache.gravitino.rel.types.Type;
import org.apache.gravitino.rel.types.Types;
import org.apache.gravitino.storage.IdGenerator;
import org.apache.gravitino.storage.relational.service.MetadataObjectService;
import org.apache.gravitino.utils.MetadataObjectUtil;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.NamespaceUtil;
import org.apache.gravitino.utils.PrincipalUtils;
import org.apache.gravitino.utils.RenameUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class TagManager implements TagDispatcher {

  private static final Logger LOG = LoggerFactory.getLogger(TagManager.class);

  /** Metadata object types that support tag assignments. */
  public static final Set<MetadataObject.Type> SUPPORTED_METADATA_OBJECT_TYPES_FOR_TAGS =
      ImmutableSet.of(
          MetadataObject.Type.CATALOG,
          MetadataObject.Type.SCHEMA,
          MetadataObject.Type.TABLE,
          MetadataObject.Type.VIEW,
          MetadataObject.Type.FILESET,
          MetadataObject.Type.TOPIC,
          MetadataObject.Type.COLUMN,
          MetadataObject.Type.MODEL,
          MetadataObject.Type.FUNCTION,
          MetadataObject.Type.SEMANTIC_MODEL,
          MetadataObject.Type.ONTOLOGY);

  private final IdGenerator idGenerator;

  private final EntityStore entityStore;

  public TagManager(IdGenerator idGenerator, EntityStore entityStore) {
    this.idGenerator = idGenerator;
    this.entityStore = entityStore;
  }

  public String[] listTags(String metalake) {
    return Arrays.stream(listTagsInfo(metalake)).map(Tag::name).toArray(String[]::new);
  }

  public Tag[] listTagsInfo(String metalake) {
    checkMetalake(NameIdentifier.of(metalake), entityStore);
    try {
      return entityStore
          .list(NamespaceUtil.ofTag(metalake), TagEntity.class, Entity.EntityType.TAG)
          .stream()
          .toArray(Tag[]::new);
    } catch (IOException ioe) {
      LOG.error("Failed to list tags under metalake {}", metalake, ioe);
      throw new RuntimeException(ioe);
    }
  }

  public Tag createTag(String metalake, String name, String comment, Map<String, String> properties)
      throws TagAlreadyExistsException {
    return createTag(metalake, name, comment, properties, TagValueConstraint.anyValue());
  }

  public Tag createTag(
      String metalake,
      String name,
      String comment,
      Map<String, String> properties,
      TagValueConstraint valueConstraint)
      throws TagAlreadyExistsException {
    if (valueConstraint != null) {
      Arrays.stream(valueConstraint.allowedValues()).forEach(TagValue::validateValue);
    }
    NameIdentifierUtil.checkMetadataObjectName(
        NameIdentifierUtil.ofTag(metalake, name), Entity.EntityType.TAG);
    Map<String, String> tagProperties = properties == null ? Collections.emptyMap() : properties;
    TagAssignmentMode.validateProperties(tagProperties);
    checkMetalake(NameIdentifier.of(metalake), entityStore);
    TagEntity tagEntity =
        TagEntity.builder()
            .withId(idGenerator.nextId())
            .withName(name)
            .withNamespace(NamespaceUtil.ofTag(metalake))
            .withComment(comment)
            .withProperties(tagProperties)
            .withAllowedValues(allowedValuesForStorage(valueConstraint))
            .withAuditInfo(
                AuditInfo.builder()
                    .withCreator(PrincipalUtils.getCurrentPrincipal().getName())
                    .withCreateTime(Instant.now())
                    .build())
            .build();

    try {
      entityStore.put(tagEntity, false /* overwritten */);
      return tagEntity;
    } catch (EntityAlreadyExistsException e) {
      throw new TagAlreadyExistsException(
          "Tag with name %s under metalake %s already exists", name, metalake);
    } catch (IOException ioe) {
      LOG.error("Failed to create tag {} under metalake {}", name, metalake, ioe);
      throw new RuntimeException(ioe);
    }
  }

  public Tag getTag(String metalake, String name) throws NoSuchTagException {
    checkMetalake(NameIdentifier.of(metalake), entityStore);
    return loadTagEntity(metalake, name);
  }

  public Tag alterTag(String metalake, String name, TagChange... changes)
      throws NoSuchTagException, IllegalArgumentException {
    checkMetalake(NameIdentifier.of(metalake), entityStore);
    try {
      return entityStore.update(
          NameIdentifierUtil.ofTag(metalake, name),
          TagEntity.class,
          Entity.EntityType.TAG,
          tagEntity -> updateTagEntity(tagEntity, changes));
    } catch (NoSuchEntityException e) {
      throw new NoSuchTagException(
          "Tag with name %s under metalake %s does not exist", name, metalake);
    } catch (EntityAlreadyExistsException e) {
      String newName =
          RenameUtils.getLastRenameName(
              name, changes, TagChange.RenameTag.class, TagChange.RenameTag::getNewName);
      throw new TagAlreadyExistsException(
          e, "Tag with name %s under metalake %s already exists", newName, metalake);
    } catch (OptimisticLockException ole) {
      // The store now rejects a stale alter with this exception instead of an IOException,
      // and the REST layer maps it to a conflict. Log it here so the operator-facing record
      // still names the tag and the metalake.
      LOG.warn(
          "Failed to alter tag {} under metalake {} because of a concurrent operation",
          name,
          metalake,
          ole);
      throw ole;
    } catch (IOException ioe) {
      LOG.error("Failed to alter tag {} under metalake {}", name, metalake, ioe);
      throw new RuntimeException(ioe);
    }
  }

  public boolean deleteTag(String metalake, String name) {
    checkMetalake(NameIdentifier.of(metalake), entityStore);
    try {
      return entityStore.delete(NameIdentifierUtil.ofTag(metalake, name), Entity.EntityType.TAG);
    } catch (OptimisticLockException ole) {
      LOG.warn(
          "Failed to delete tag {} under metalake {} because of a concurrent operation",
          name,
          metalake,
          ole);
      throw ole;
    } catch (IOException ioe) {
      LOG.error("Failed to delete tag {} under metalake {}", name, metalake, ioe);
      throw new RuntimeException(ioe);
    }
  }

  public MetadataObject[] listMetadataObjectsForTag(String metalake, String name)
      throws NoSuchTagException {
    return listMetadataObjectsForTag(metalake, name, null);
  }

  @Override
  public RelationalEntity<?>[] listPolicyAssociationsForTag(String metalake, String name) {
    NameIdentifier tagIdentifier = NameIdentifierUtil.ofTag(metalake, name);
    checkMetalake(NameIdentifier.of(metalake), entityStore);
    loadTagEntity(metalake, name);
    try {
      return entityStore
          .relationOperations()
          .batchListEntitiesByRelation(
              SupportsRelationOperations.Type.POLICY_TAG_REL,
              Collections.singletonList(tagIdentifier),
              Entity.EntityType.TAG)
          .toArray(new RelationalEntity<?>[0]);
    } catch (IOException e) {
      LOG.error(
          "Failed to list policy associations for tag {} under metalake {}", name, metalake, e);
      throw new RuntimeException(e);
    }
  }

  @Override
  public void addPolicyForTag(
      String metalake, String tagName, String policyName, PolicyAssociationSelector selector) {
    NameIdentifier tagIdentifier = NameIdentifierUtil.ofTag(metalake, tagName);
    NameIdentifier policyIdentifier = NameIdentifierUtil.ofPolicy(metalake, policyName);
    checkMetalake(NameIdentifier.of(metalake), entityStore);
    RelationUpdate update =
        RelationUpdate.of(
            SupportsRelationOperations.Type.POLICY_TAG_REL,
            tagIdentifier,
            Entity.EntityType.TAG,
            new RelationEdgeTarget[] {
              RelationEdgeTarget.of(
                  policyIdentifier,
                  Entity.EntityType.POLICY,
                  PolicyAssociationSelectorSerde.serialize(selector))
            },
            new RelationEdgeTarget[0]);
    try {
      entityStore.relationOperations().updateEntityRelations(update);
    } catch (EntityAlreadyExistsException e) {
      throw new PolicyAlreadyAssociatedException(
          e,
          "Policy %s is already associated with tag %s under metalake %s",
          policyName,
          tagName,
          metalake);
    } catch (IOException e) {
      LOG.error(
          "Failed to add policy {} for tag {} under metalake {}", policyName, tagName, metalake, e);
      throw new RuntimeException(e);
    }
  }

  @Override
  public void removePolicyFromTag(String metalake, String tagName, String policyName) {
    NameIdentifier tagIdentifier = NameIdentifierUtil.ofTag(metalake, tagName);
    NameIdentifier policyIdentifier = NameIdentifierUtil.ofPolicy(metalake, policyName);
    checkMetalake(NameIdentifier.of(metalake), entityStore);
    RelationUpdate update =
        RelationUpdate.of(
            SupportsRelationOperations.Type.POLICY_TAG_REL,
            tagIdentifier,
            Entity.EntityType.TAG,
            new RelationEdgeTarget[0],
            new RelationEdgeTarget[] {
              RelationEdgeTarget.of(policyIdentifier, Entity.EntityType.POLICY, null)
            });
    try {
      entityStore.relationOperations().updateEntityRelations(update);
    } catch (IOException e) {
      LOG.error(
          "Failed to remove policy {} from tag {} under metalake {}",
          policyName,
          tagName,
          metalake,
          e);
      throw new RuntimeException(e);
    }
  }

  @Override
  public MetadataObject[] listMetadataObjectsForTag(
      String metalake, String name, @Nullable String value) throws NoSuchTagException {
    NameIdentifier tagId = NameIdentifierUtil.ofTag(metalake, name);
    checkMetalake(NameIdentifier.of(metalake), entityStore);
    try {
      if (!entityStore.exists(tagId, Entity.EntityType.TAG)) {
        throw new NoSuchTagException(
            "Tag with name %s under metalake %s does not exist", name, metalake);
      }

      List<GenericEntity> entities =
          entityStore
              .relationOperations()
              .listEntitiesByRelation(
                  RelationQuery.of(
                      SupportsRelationOperations.Type.TAG_METADATA_OBJECT_REL,
                      tagId,
                      Entity.EntityType.TAG,
                      true,
                      value));
      return MetadataObjectService.fromGenericEntities(entities).toArray(new MetadataObject[0]);
    } catch (IOException e) {
      LOG.error("Failed to list metadata objects for tag {}", name, e);
      throw new RuntimeException(e);
    }
  }

  public String[] listTagsForMetadataObject(String metalake, MetadataObject metadataObject)
      throws NotFoundException {
    return Arrays.stream(listTagsInfoForMetadataObject(metalake, metadataObject))
        .map(Tag::name)
        .toArray(String[]::new);
  }

  public Tag[] listTagsInfoForMetadataObject(String metalake, MetadataObject metadataObject)
      throws NoSuchMetadataObjectException {
    MetadataObjectUtil.checkTagLookupTarget(metadataObject);
    NameIdentifier entityIdent = checkAndNormalizeMetadataObject(metalake, metadataObject);
    Entity.EntityType entityType = MetadataObjectUtil.toEntityType(metadataObject);

    try {
      checkMetalake(NameIdentifier.of(metalake), entityStore);
      List<TagEntity> tags =
          entityStore
              .relationOperations()
              .listEntitiesByRelation(
                  SupportsRelationOperations.Type.TAG_METADATA_OBJECT_REL, entityIdent, entityType);
      return tags.toArray(new Tag[0]);
    } catch (NoSuchEntityException e) {
      throw new NoSuchMetadataObjectException(
          e, "Failed to list tags for metadata object %s due to not found", metadataObject);
    } catch (IOException e) {
      LOG.error("Failed to list tags for metadata object {}", metadataObject, e);
      throw new RuntimeException(e);
    }
  }

  public Tag getTagForMetadataObject(String metalake, MetadataObject metadataObject, String name)
      throws NoSuchMetadataObjectException {
    MetadataObjectUtil.checkTagLookupTarget(metadataObject);
    NameIdentifier entityIdent = checkAndNormalizeMetadataObject(metalake, metadataObject);
    Entity.EntityType entityType = MetadataObjectUtil.toEntityType(metadataObject);
    NameIdentifier tagIdent = NameIdentifierUtil.ofTag(metalake, name);

    try {
      checkMetalake(NameIdentifier.of(metalake), entityStore);
      return entityStore
          .relationOperations()
          .<TagEntity>getEntityByRelation(
              SupportsRelationOperations.Type.TAG_METADATA_OBJECT_REL,
              entityIdent,
              entityType,
              tagIdent);
    } catch (NoSuchEntityException e) {
      // The store reports a missing tag and a missing metadata object with the same
      // exception type, so the message is the only thing that tells them apart.
      if (isMissingEntity(e, Entity.EntityType.TAG, name)) {
        throw new NoSuchTagException(
            e, "Tag %s does not exist for metadata object %s", name, metadataObject);
      } else {
        throw new NoSuchMetadataObjectException(
            e, "Failed to get tag for metadata object %s due to not found", metadataObject);
      }
    } catch (IOException e) {
      LOG.error("Failed to get tag for metadata object {}", metadataObject, e);
      throw new RuntimeException(e);
    }
  }

  public String[] associateTagsForMetadataObject(
      String metalake, MetadataObject metadataObject, String[] tagsToAdd, String[] tagsToRemove)
      throws NoSuchMetadataObjectException, NoSuchTagException, TagAlreadyAssociatedException {
    return associateTagValuesForMetadataObject(
            metalake,
            metadataObject,
            toNoValue(tagsToAdd),
            toNoValue(tagsToRemove),
            TagAssociationMode.TAG_NAMES)
        .tagNames();
  }

  @Override
  public String[] associateTagValuesForMetadataObject(
      String metalake, MetadataObject metadataObject, TagValue[] tagsToAdd, TagValue[] tagsToRemove)
      throws NoSuchMetadataObjectException, NoSuchTagException, TagAlreadyAssociatedException {
    return associateTagValuesForMetadataObject(
            metalake, metadataObject, tagsToAdd, tagsToRemove, TagAssociationMode.TAG_VALUES)
        .tagNames();
  }

  @Override
  public TagAssociationResult associateTagValuesWithResult(
      String metalake,
      MetadataObject metadataObject,
      TagValue[] tagsToAdd,
      TagValue[] tagsToRemove) {
    return associateTagValuesForMetadataObject(
        metalake, metadataObject, tagsToAdd, tagsToRemove, TagAssociationMode.TAG_VALUES);
  }

  private enum TagAssociationMode {
    TAG_NAMES,
    TAG_VALUES
  }

  private TagAssociationResult associateTagValuesForMetadataObject(
      String metalake,
      MetadataObject metadataObject,
      TagValue[] tagsToAdd,
      TagValue[] tagsToRemove,
      TagAssociationMode mode)
      throws NoSuchMetadataObjectException, NoSuchTagException, TagAlreadyAssociatedException {
    Preconditions.checkArgument(
        SUPPORTED_METADATA_OBJECT_TYPES_FOR_TAGS.contains(metadataObject.type()),
        "Cannot associate tags for unsupported metadata object type %s",
        metadataObject.type());
    validateTagValuesToAdd(tagsToAdd);
    validateTagValuesToRemove(tagsToRemove);

    NameIdentifier entityIdent = checkAndNormalizeMetadataObject(metalake, metadataObject);
    Entity.EntityType entityType = MetadataObjectUtil.toEntityType(metadataObject);

    Set<TagValue> tagsToAddSet =
        tagsToAdd == null ? new LinkedHashSet<>() : new LinkedHashSet<>(Arrays.asList(tagsToAdd));
    Set<TagValue> tagsToRemoveSet =
        tagsToRemove == null
            ? new LinkedHashSet<>()
            : new LinkedHashSet<>(Arrays.asList(tagsToRemove));
    Set<TagValue> common = Sets.intersection(tagsToAddSet, tagsToRemoveSet).immutableCopy();
    tagsToAddSet.removeAll(common);
    tagsToRemoveSet.removeAll(common);

    TagValue[] tagValuesToAdd = tagsToAddSet.toArray(new TagValue[0]);
    TagValue[] tagValuesToRemove = tagsToRemoveSet.toArray(new TagValue[0]);

    if (metadataObject.type() == MetadataObject.Type.TABLE && tagValuesToAdd.length > 0) {
      validateRowFilterParameterTypes(metalake, entityIdent, tagValuesToAdd);
    }

    try {
      List<TagEntity> tags;
      RelationUpdateResult<TagEntity> updateResult = null;
      if (mode == TagAssociationMode.TAG_VALUES) {
        updateResult =
            entityStore
                .relationOperations()
                .<TagEntity>updateEntityRelationsWithResult(
                    RelationUpdate.of(
                        SupportsRelationOperations.Type.TAG_METADATA_OBJECT_REL,
                        entityIdent,
                        entityType,
                        toRelationEdgeTargets(metalake, tagValuesToAdd),
                        toRelationEdgeTargets(metalake, tagValuesToRemove)));
        tags = updateResult.entities();
      } else {
        tags =
            entityStore
                .relationOperations()
                .updateEntityRelations(
                    SupportsRelationOperations.Type.TAG_METADATA_OBJECT_REL,
                    entityIdent,
                    entityType,
                    toNameIdentifiers(metalake, tagValuesToAdd),
                    toNameIdentifiers(metalake, tagValuesToRemove));
      }
      String[] names = tags.stream().map(Tag::name).distinct().toArray(String[]::new);
      if (updateResult != null && updateResult.addedTargets().isPresent()) {
        return new TagAssociationResult(
            names,
            tagValues(updateResult.addedTargets().orElseThrow()),
            tagValues(updateResult.removedTargets().orElseThrow()));
      }
      return TagAssociationResult.withoutActualDeltas(names);
    } catch (NoSuchEntityException e) {
      // The store reports missing tags to add as NoSuchTagException and ignores missing tags to
      // remove, so a missing entity here is the metadata object itself.
      throw new NoSuchMetadataObjectException(
          e, "Failed to associate tags for metadata object %s due to not found", metadataObject);
    } catch (EntityAlreadyExistsException e) {
      throw new TagAlreadyAssociatedException(
          e,
          "Failed to associate tags for metadata object due to some tag values %s already "
              + "associated to the metadata object %s",
          Arrays.toString(tagsToAdd),
          metadataObject);
    } catch (IOException e) {
      LOG.error("Failed to associate tags for metadata object {}", metadataObject, e);
      throw new RuntimeException(e);
    }
  }

  /**
   * Rejects a direct tag assignment to a table when an enabled row-filter policy bound to one of
   * the added tags declares a parameter type that differs from the known column type. This mirrors
   * the exact type equality the reader requires when binding the filter, so the mismatch is
   * reported at assignment time instead of at read time.
   */
  private void validateRowFilterParameterTypes(
      String metalake, NameIdentifier tableIdent, TagValue[] tagsToAdd) {
    Map<String, List<TagValue>> assignmentsByTag =
        Arrays.stream(tagsToAdd).collect(Collectors.groupingBy(TagValue::name));
    List<NameIdentifier> tagIdents =
        assignmentsByTag.keySet().stream()
            .map(name -> NameIdentifierUtil.ofTag(metalake, name))
            .collect(Collectors.toList());
    List<RelationalEntity<?>> relations;
    try {
      relations =
          entityStore
              .relationOperations()
              .batchListEntitiesByRelation(
                  SupportsRelationOperations.Type.POLICY_TAG_REL, tagIdents, Entity.EntityType.TAG);
    } catch (IOException e) {
      LOG.error("Failed to load policies for tags {} on table {}", tagIdents, tableIdent, e);
      throw new RuntimeException(e);
    }

    TableEntity table = null;
    for (RelationalEntity<?> relation : relations) {
      PolicyEntity policy = (PolicyEntity) relation.targetEntity();
      if (!policy.enabled()
          || policy.policyType() != Policy.BuiltInType.ROW_FILTER
          || !(policy.content() instanceof RowFilterContent)) {
        continue;
      }
      PolicyAssociationSelector selector =
          relation
              .relationValue()
              .map(PolicyAssociationSelectorSerde::deserialize)
              .orElseGet(AllValuesSelector::get);
      List<TagValue> assignments = assignmentsByTag.get(relation.source().name());
      if (assignments == null
          || assignments.stream().noneMatch(assignment -> selectorMatches(selector, assignment))) {
        continue;
      }
      if (table == null) {
        try {
          table = entityStore.get(tableIdent, Entity.EntityType.TABLE, TableEntity.class);
        } catch (NoSuchEntityException e) {
          // Not an imported table in the store; the relation write reports the missing object.
          return;
        } catch (IOException e) {
          LOG.error("Failed to load table {} for row-filter validation", tableIdent, e);
          throw new RuntimeException(e);
        }
        if (table.columns() == null || table.columns().isEmpty()) {
          return;
        }
      }
      SqlDefinition definition =
          RestrictedSqlExpressionParserFacade.parseRowFilter(
              ((RowFilterContent) policy.content()).expression());
      for (Map.Entry<String, SqlType> parameter : definition.parameters().entrySet()) {
        ColumnEntity column =
            findColumn(table, parameter.getKey(), definition.isQuotedParameter(parameter.getKey()));
        if (column == null) {
          continue;
        }
        Type declaredType = toGravitinoType(parameter.getValue());
        if (declaredType != null && !typeMatches(declaredType, column.dataType())) {
          throw new IllegalArgumentException(
              String.format(
                  "Row-filter policy %s parameter %s declares type %s, but column %s of table %s"
                      + " has type %s",
                  policy.name(),
                  parameter.getKey(),
                  declaredType.simpleString(),
                  column.name(),
                  table.name(),
                  column.dataType().simpleString()));
        }
      }
    }
  }

  private static boolean typeMatches(Type declaredType, Type columnType) {
    if (declaredType.equals(columnType)) {
      return true;
    }
    // Declared TIME/TIMESTAMP always carry precision 6, while imported columns may leave
    // precision unset; unset precision does not conflict with the declaration.
    if (declaredType instanceof Types.TimeType && columnType instanceof Types.TimeType) {
      return !((Types.TimeType) columnType).hasPrecisionSet();
    }
    if (declaredType instanceof Types.TimestampType && columnType instanceof Types.TimestampType) {
      Types.TimestampType declared = (Types.TimestampType) declaredType;
      Types.TimestampType column = (Types.TimestampType) columnType;
      return declared.hasTimeZone() == column.hasTimeZone() && !column.hasPrecisionSet();
    }
    return false;
  }

  private static boolean selectorMatches(PolicyAssociationSelector selector, TagValue assignment) {
    if (selector instanceof AllValuesSelector) {
      return true;
    }
    if (selector instanceof TagValueSelector) {
      return assignment.value().filter(((TagValueSelector) selector).value()::equals).isPresent();
    }
    if (selector instanceof TagValuesSelector) {
      return assignment.value().filter(((TagValuesSelector) selector)::contains).isPresent();
    }
    throw new IllegalArgumentException(
        "Unsupported policy association selector type: " + selector.type());
  }

  @Nullable
  private static ColumnEntity findColumn(TableEntity table, String parameter, boolean quoted) {
    ColumnEntity match = null;
    for (ColumnEntity column : table.columns()) {
      boolean matches =
          quoted
              ? column.name().equals(parameter)
              : column.name().toUpperCase(Locale.ROOT).equals(parameter);
      if (matches) {
        if (match != null) {
          throw new IllegalArgumentException(
              "Ambiguous column for row-filter parameter "
                  + parameter
                  + " on table "
                  + table.name());
        }
        match = column;
      }
    }
    return match;
  }

  @Nullable
  private static Type toGravitinoType(SqlType declared) {
    switch (declared.name()) {
      case "BOOLEAN":
        return Types.BooleanType.get();
      case "INTEGER":
        return Types.IntegerType.get();
      case "LONG":
        return Types.LongType.get();
      case "FLOAT":
        return Types.FloatType.get();
      case "DOUBLE":
        return Types.DoubleType.get();
      case "STRING":
        return Types.StringType.get();
      case "BINARY":
        return Types.BinaryType.get();
      case "DATE":
        return Types.DateType.get();
      case "DECIMAL":
        return Types.DecimalType.of(declared.precision(), declared.scale());
      case "TIME":
        return Types.TimeType.of(declared.precision());
      case "TIMESTAMP":
        return declared.withTimeZone()
            ? Types.TimestampType.withTimeZone(declared.precision())
            : Types.TimestampType.withoutTimeZone(declared.precision());
      default:
        return null;
    }
  }

  private static TagValue[] tagValues(RelationEdgeTarget[] targets) {
    return Arrays.stream(targets)
        .map(
            target ->
                target
                    .relationValue()
                    .map(value -> TagValue.of(target.nameIdentifier().name(), value))
                    .orElseGet(() -> TagValue.noValue(target.nameIdentifier().name())))
        .toArray(TagValue[]::new);
  }

  private NameIdentifier checkAndNormalizeMetadataObject(
      String metalake, MetadataObject metadataObject) {
    NameIdentifier ident = MetadataObjectUtil.toEntityIdent(metalake, metadataObject);
    // Existence checks use normalizing dispatchers and must see the original request. Applying
    // normalization first would fold quoted names again after their quotes have been removed.
    MetadataObjectUtil.checkMetadataObject(metalake, metadataObject);
    if (!SUPPORTED_METADATA_OBJECT_TYPES_FOR_TAGS.contains(metadataObject.type())
        || metadataObject.type() == MetadataObject.Type.CATALOG
        || metadataObject.type() == MetadataObject.Type.ONTOLOGY) {
      return ident;
    }

    return CapabilityHelpers.normalizeMetadataIdentifier(
        ident,
        Capability.Scope.valueOf(metadataObject.type().name()),
        GravitinoEnv.getInstance().catalogManager(),
        () -> entityStore);
  }

  private static String[] allowedValuesForStorage(TagValueConstraint valueConstraint) {
    TagValueConstraint normalizedConstraint =
        valueConstraint == null ? TagValueConstraint.anyValue() : valueConstraint;
    switch (normalizedConstraint.type()) {
      case ANY_VALUE:
        return null;
      case NO_VALUE:
        return normalizedConstraint.allowedValues();
      case ALLOWED_VALUES:
        return Arrays.stream(normalizedConstraint.allowedValues())
            .distinct()
            .toArray(String[]::new);
      default:
        throw new IllegalArgumentException("Unknown tag value constraint: " + normalizedConstraint);
    }
  }

  private static void validateTagValuesToAdd(TagValue[] tagValues) {
    if (tagValues == null) {
      return;
    }

    Map<String, Boolean> valuedByTagName = Maps.newHashMap();
    for (TagValue tagValue : tagValues) {
      Preconditions.checkNotNull(tagValue, "Tag value to add must not be null");
      boolean valued = tagValue.value().isPresent();
      tagValue.value().ifPresent(TagValue::validateValue);
      Boolean previous = valuedByTagName.putIfAbsent(tagValue.name(), valued);
      Preconditions.checkArgument(
          previous == null || previous == valued,
          "Cannot add assignments both with and without values for tag %s",
          tagValue.name());
    }
  }

  private static void validateTagValuesToRemove(TagValue[] tagValues) {
    if (tagValues == null) {
      return;
    }

    for (TagValue tagValue : tagValues) {
      Preconditions.checkNotNull(tagValue, "Tag value to remove must not be null");
    }
  }

  private static TagValue[] toNoValue(String[] tags) {
    if (tags == null) {
      return new TagValue[0];
    }

    return Arrays.stream(tags).map(TagValue::noValue).toArray(TagValue[]::new);
  }

  private static NameIdentifier[] toNameIdentifiers(String metalake, TagValue[] tagValues) {
    return Arrays.stream(tagValues)
        .map(tagValue -> NameIdentifierUtil.ofTag(metalake, tagValue.name()))
        .toArray(NameIdentifier[]::new);
  }

  private static RelationEdgeTarget[] toRelationEdgeTargets(String metalake, TagValue[] tagValues) {
    return Arrays.stream(tagValues)
        .map(
            tagValue ->
                RelationEdgeTarget.of(
                    NameIdentifierUtil.ofTag(metalake, tagValue.name()),
                    Entity.EntityType.TAG,
                    tagValue.value().orElse(null)))
        .toArray(RelationEdgeTarget[]::new);
  }

  private TagEntity updateTagEntity(TagEntity tagEntity, TagChange... changes) {
    Map<String, String> props =
        tagEntity.properties() == null
            ? Maps.newHashMap()
            : Maps.newHashMap(tagEntity.properties());
    String newName = tagEntity.name();
    String newComment = tagEntity.comment();
    TagValueConstraint constraint = tagEntity.valueConstraint();

    for (TagChange change : changes) {
      if (change instanceof TagChange.AddAllowedValues) {
        Preconditions.checkArgument(
            constraint.type() == TagValueConstraint.Type.ALLOWED_VALUES,
            "Can only append allowed values to a tag with an allowed-values list");
        Set<String> values = new LinkedHashSet<>(Arrays.asList(constraint.allowedValues()));
        values.addAll(Arrays.asList(((TagChange.AddAllowedValues) change).getValues()));
        constraint = TagValueConstraint.ofAllowedValues(values.toArray(new String[0]));
      } else if (change instanceof TagChange.RenameTag) {
        newName = ((TagChange.RenameTag) change).getNewName();
        NameIdentifierUtil.checkMetadataObjectName(
            NameIdentifier.of(tagEntity.namespace(), newName), Entity.EntityType.TAG);
      } else if (change instanceof TagChange.UpdateTagComment) {
        newComment = ((TagChange.UpdateTagComment) change).getNewComment();
      } else if (change instanceof TagChange.SetProperty) {
        TagChange.SetProperty setProperty = (TagChange.SetProperty) change;
        if (Tag.PROPERTY_MULTI_VALUE.equals(setProperty.getProperty())) {
          Map<String, String> previous = new LinkedHashMap<>(props);
          props.put(setProperty.getProperty(), setProperty.getValue());
          TagAssignmentMode.validateChange(previous, props);
        } else {
          props.put(setProperty.getProperty(), setProperty.getValue());
        }
      } else if (change instanceof TagChange.RemoveProperty) {
        TagChange.RemoveProperty removeProperty = (TagChange.RemoveProperty) change;
        if (Tag.PROPERTY_MULTI_VALUE.equals(removeProperty.getProperty())) {
          Map<String, String> previous = new LinkedHashMap<>(props);
          props.remove(removeProperty.getProperty());
          TagAssignmentMode.validateChange(previous, props);
        } else {
          props.remove(removeProperty.getProperty());
        }
      } else {
        throw new IllegalArgumentException("Unsupported tag change: " + change);
      }
    }

    return TagEntity.builder()
        .withId(tagEntity.id())
        .withName(newName)
        .withNamespace(tagEntity.namespace())
        .withComment(newComment)
        .withProperties(props)
        .withAllowedValues(allowedValuesForStorage(constraint))
        .withAuditInfo(
            AuditInfo.builder()
                .withCreator(tagEntity.auditInfo().creator())
                .withCreateTime(tagEntity.auditInfo().createTime())
                .withLastModifier(PrincipalUtils.getCurrentPrincipal().getName())
                .withLastModifiedTime(Instant.now())
                .build())
        .build();
  }

  private TagEntity loadTagEntity(String metalake, String name) {
    try {
      return entityStore.get(
          NameIdentifierUtil.ofTag(metalake, name), Entity.EntityType.TAG, TagEntity.class);
    } catch (NoSuchEntityException e) {
      throw new NoSuchTagException(
          e, "Tag with name %s under metalake %s does not exist", name, metalake);
    } catch (IOException e) {
      LOG.error("Failed to get tag {} under metalake {}", name, metalake, e);
      throw new RuntimeException(e);
    }
  }

  /**
   * Tells a "the related entity does not exist" failure apart from a "the metadata object does not
   * exist" one. The store signals both with {@link NoSuchEntityException}, so the message built by
   * the relational services is the only discriminator; it is rebuilt here from the same constant
   * and the same lowercasing behavior they use.
   */
  private static boolean isMissingEntity(
      NoSuchEntityException e, Entity.EntityType type, String name) {
    String expected =
        String.format(
            NoSuchEntityException.NO_SUCH_ENTITY_MESSAGE, type.name().toLowerCase(), name);
    return expected.equals(e.getMessage());
  }
}
