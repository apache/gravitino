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

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.RelationalEntity;
import org.apache.gravitino.SupportsRelationOperations;
import org.apache.gravitino.authorization.AuthorizationRequestContext;
import org.apache.gravitino.catalog.CapabilityHelpers;
import org.apache.gravitino.connector.capability.Capability;
import org.apache.gravitino.exceptions.IllegalMetadataObjectException;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.exceptions.NoSuchMetadataObjectException;
import org.apache.gravitino.meta.TableEntity;
import org.apache.gravitino.meta.TagEntity;
import org.apache.gravitino.utils.MetadataObjectUtil;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Resolves effective tags for a metadata object using direct-assignment override semantics.
 *
 * <p>The requested object is evaluated first, followed by its ancestors from nearest to outermost.
 * The first assignment for a tag name wins, so a direct or nearer assignment overrides a more
 * distant inherited assignment, including its assignment values.
 */
public class EffectiveTagResolver {

  private static final Logger LOG = LoggerFactory.getLogger(EffectiveTagResolver.class);

  private final EntityStore entityStore;

  /**
   * Creates an effective tag resolver.
   *
   * @param entityStore The entity store used to read tag relations.
   */
  public EffectiveTagResolver(EntityStore entityStore) {
    this.entityStore = entityStore;
  }

  /**
   * Resolves effective tags for a metadata object.
   *
   * @param metalake The metalake name.
   * @param metadataObject The metadata object.
   * @return Effective tags in deterministic nearest-assignment order.
   */
  public TagEntity[] resolve(String metalake, MetadataObject metadataObject) {
    ResolvedTag[] resolved = resolveWithSources(metalake, metadataObject);
    TagEntity[] tags = new TagEntity[resolved.length];
    for (int i = 0; i < resolved.length; i++) {
      tags[i] = resolved[i].tag();
    }
    return tags;
  }

  /**
   * Resolves effective tags and the metadata object that contributed each assignment.
   *
   * @param metalake The metalake name.
   * @param metadataObject The metadata object.
   * @return Effective tags with sources in deterministic nearest-assignment order.
   */
  public ResolvedTag[] resolveWithSources(String metalake, MetadataObject metadataObject) {
    MetadataObjectUtil.checkMetadataObject(metalake, metadataObject);
    return resolveWithSources(
        metadataObject, object -> loadTags(metalake, normalizeForLookup(metalake, object), false));
  }

  /**
   * An effective tag assignment together with the metadata object that contributed it.
   *
   * <p>The source is the nearest object in the inheritance chain that assigned the tag name.
   */
  public static final class ResolvedTag {

    private final TagEntity tag;
    private final MetadataObject source;

    /**
     * Creates a resolved tag.
     *
     * @param tag The effective tag entity, including assignment and inherited flag.
     * @param source The metadata object that contributed this assignment.
     */
    public ResolvedTag(TagEntity tag, MetadataObject source) {
      this.tag = Objects.requireNonNull(tag, "tag");
      this.source = Objects.requireNonNull(source, "source");
    }

    /**
     * Returns the effective tag entity.
     *
     * @return The effective tag entity.
     */
    public TagEntity tag() {
      return tag;
    }

    /**
     * Returns the metadata object that contributed this assignment.
     *
     * @return The contributing metadata object.
     */
    public MetadataObject source() {
      return source;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof ResolvedTag)) {
        return false;
      }
      ResolvedTag that = (ResolvedTag) o;
      return Objects.equals(tag, that.tag) && Objects.equals(source, that.source);
    }

    @Override
    public int hashCode() {
      return Objects.hash(tag, source);
    }

    @Override
    public String toString() {
      return "ResolvedTag{tag=" + tag + ", source=" + source + '}';
    }
  }

  /**
   * Resolves effective tags for multiple objects, reading each distinct ancestor only once.
   *
   * @param metalake the metalake name
   * @param metadataObjects the objects to resolve
   * @return effective tags keyed by requested object
   */
  public Map<MetadataObject, TagEntity[]> resolve(
      String metalake, List<MetadataObject> metadataObjects) {
    Map<MetadataObject, TagEntity[]> result = new LinkedHashMap<>();
    resolveWithSources(metalake, metadataObjects)
        .forEach(
            (object, tags) ->
                result.put(
                    object, Arrays.stream(tags).map(ResolvedTag::tag).toArray(TagEntity[]::new)));
    return result;
  }

  /**
   * Resolves effective tags with their sources, reading each distinct ancestor only once.
   *
   * @param metalake the metalake name
   * @param metadataObjects the objects to resolve
   * @return effective tags with sources keyed by requested object
   */
  public Map<MetadataObject, ResolvedTag[]> resolveWithSources(
      String metalake, List<MetadataObject> metadataObjects) {
    if (metadataObjects.isEmpty()) {
      return new LinkedHashMap<>();
    }
    MetadataObjectUtil.checkMetadataObjects(metalake, metadataObjects);
    return resolveValidated(metalake, metadataObjects, false);
  }

  /**
   * Resolves assignments for display using only stored metadata.
   *
   * <p>Unregistered objects have no direct assignments but can inherit from registered ancestors.
   * External metadata is neither validated nor imported. This method must not be used for policy
   * enforcement.
   *
   * @param metalake the metalake name
   * @param metadataObjects the objects to resolve
   * @return effective tags with their contributing sources
   */
  public Map<MetadataObject, ResolvedTag[]> resolveWithSourcesForDisplay(
      String metalake, List<MetadataObject> metadataObjects) {
    if (metadataObjects.isEmpty()) {
      return new LinkedHashMap<>();
    }
    for (MetadataObject object : metadataObjects) {
      Entity.EntityType type = MetadataObjectUtil.toEntityType(object);
      NameIdentifier identifier = MetadataObjectUtil.toEntityIdent(metalake, object);
      // Validate the identifier without loading the external object.
      NameIdentifierUtil.toMetadataObject(identifier, type);
      if (type == Entity.EntityType.METALAKE && !metalake.equals(object.name())) {
        throw new IllegalMetadataObjectException("The metalake object name must be %s", metalake);
      }
    }
    return resolveValidated(metalake, metadataObjects, true);
  }

  private Map<MetadataObject, ResolvedTag[]> resolveValidated(
      String metalake, List<MetadataObject> metadataObjects, boolean storedOnly) {
    Map<MetadataObject, List<MetadataObject>> resolutionOrders = new LinkedHashMap<>();
    Map<MetadataObject, MetadataObject> normalizedObjects = new LinkedHashMap<>();
    Map<Entity.EntityType, Set<MetadataObject>> objectsByType =
        new EnumMap<>(Entity.EntityType.class);
    for (MetadataObject requested : metadataObjects) {
      List<MetadataObject> order = new ArrayList<>();
      order.add(requested);
      order.addAll(MetadataObjectUtil.getParentMetadataObjects(requested));
      resolutionOrders.put(requested, order);
      for (MetadataObject object : order) {
        MetadataObject normalized =
            normalizedObjects.computeIfAbsent(
                object, key -> storedOnly ? key : normalizeForLookup(metalake, key));
        objectsByType
            .computeIfAbsent(
                MetadataObjectUtil.toEntityType(object), ignored -> new LinkedHashSet<>())
            .add(normalized);
      }
    }

    Map<MetadataObject, List<TagEntity>> directTags = new LinkedHashMap<>();
    // Stored column names per table, so many columns of one table load that table only once.
    Map<NameIdentifier, Optional<Set<String>>> tableColumns = new HashMap<>();
    for (Map.Entry<Entity.EntityType, Set<MetadataObject>> entry : objectsByType.entrySet()) {
      List<NameIdentifier> identifiers = new ArrayList<>();
      Map<NameIdentifier, MetadataObject> objectsByIdentifier = new LinkedHashMap<>();
      try {
        for (MetadataObject object : entry.getValue()) {
          NameIdentifier identifier = MetadataObjectUtil.toEntityIdent(metalake, object);
          if (storedOnly && !existsInStore(identifier, entry.getKey(), tableColumns)) {
            continue;
          }
          identifiers.add(identifier);
          objectsByIdentifier.put(identifier, object);
        }
        if (identifiers.isEmpty()) {
          continue;
        }
        for (RelationalEntity<?> relation :
            entityStore
                .relationOperations()
                .batchListEntitiesByRelation(
                    SupportsRelationOperations.Type.TAG_METADATA_OBJECT_REL,
                    identifiers,
                    entry.getKey())) {
          directTags
              .computeIfAbsent(
                  objectsByIdentifier.get(relation.source()), ignored -> new ArrayList<>())
              .add((TagEntity) relation.targetEntity());
        }
      } catch (NoSuchEntityException e) {
        throw new NoSuchMetadataObjectException(
            e, "Failed to resolve effective tags for metadata objects due to not found");
      } catch (IOException e) {
        LOG.error("Failed to resolve effective tags for metadata objects", e);
        throw new RuntimeException(e);
      }
    }

    Map<MetadataObject, ResolvedTag[]> result = new LinkedHashMap<>();
    resolutionOrders.forEach(
        (requested, order) -> {
          Map<String, ResolvedTag> effectiveTags = new LinkedHashMap<>();
          for (int index = 0; index < order.size(); index++) {
            boolean inherited = index > 0;
            MetadataObject source = order.get(index);
            directTags
                .getOrDefault(normalizedObjects.get(source), Collections.emptyList())
                .forEach(
                    tag ->
                        effectiveTags.putIfAbsent(
                            tag.name(), new ResolvedTag(tag.copyWithInherited(inherited), source)));
          }
          result.put(requested, effectiveTags.values().toArray(new ResolvedTag[0]));
        });
    return result;
  }

  private boolean existsInStore(
      NameIdentifier identifier,
      Entity.EntityType type,
      Map<NameIdentifier, Optional<Set<String>>> tableColumns)
      throws IOException {
    if (type != Entity.EntityType.TABLE && type != Entity.EntityType.COLUMN) {
      return entityStore.exists(identifier, type);
    }
    // Columns are stored with their table rather than as standalone entities.
    NameIdentifier tableIdentifier =
        type == Entity.EntityType.TABLE
            ? identifier
            : NameIdentifier.of(identifier.namespace().levels());
    Optional<Set<String>> columns = tableColumns.get(tableIdentifier);
    if (columns == null) {
      try {
        columns =
            Optional.of(
                entityStore
                    .get(tableIdentifier, Entity.EntityType.TABLE, TableEntity.class)
                    .columns()
                    .stream()
                    .map(column -> column.name())
                    .collect(Collectors.toSet()));
      } catch (NoSuchEntityException e) {
        columns = Optional.empty();
      }
      tableColumns.put(tableIdentifier, columns);
    }
    return columns.isPresent()
        && (type == Entity.EntityType.TABLE || columns.get().contains(identifier.name()));
  }

  /**
   * Resolves effective tags for an already normalized authorization target. Missing objects have no
   * direct assignments and can still inherit tags from their ancestors.
   *
   * @param metalake the containing metalake
   * @param target the canonical target
   * @param context the request cache shared by privilege checks
   * @return the effective assignments and their sources
   */
  public ResolvedTag[] resolveWithSources(
      String metalake, MetadataObject target, AuthorizationRequestContext context) {
    return resolveWithSources(
        target,
        object ->
            context.computeDirectTagsIfAbsent(
                metalake, object, () -> loadTags(metalake, object, true)));
  }

  private static ResolvedTag[] resolveWithSources(
      MetadataObject metadataObject, Function<MetadataObject, List<TagEntity>> reader) {
    List<MetadataObject> resolutionOrder = new ArrayList<>();
    resolutionOrder.add(metadataObject);
    resolutionOrder.addAll(MetadataObjectUtil.getParentMetadataObjects(metadataObject));

    Map<String, ResolvedTag> effectiveTags = new LinkedHashMap<>();
    for (int index = 0; index < resolutionOrder.size(); index++) {
      MetadataObject object = resolutionOrder.get(index);
      boolean inherited = index > 0;
      reader
          .apply(object)
          .forEach(
              tag ->
                  effectiveTags.putIfAbsent(
                      tag.name(), new ResolvedTag(tag.copyWithInherited(inherited), object)));
    }
    return effectiveTags.values().toArray(new ResolvedTag[0]);
  }

  private List<TagEntity> loadTags(String metalake, MetadataObject object, boolean allowMissing) {
    NameIdentifier identifier = MetadataObjectUtil.toEntityIdent(metalake, object);
    Entity.EntityType entityType = MetadataObjectUtil.toEntityType(object);
    try {
      return entityStore
          .relationOperations()
          .listEntitiesByRelation(
              SupportsRelationOperations.Type.TAG_METADATA_OBJECT_REL, identifier, entityType);
    } catch (NoSuchEntityException e) {
      if (allowMissing) {
        return Collections.emptyList();
      }
      throw new NoSuchMetadataObjectException(
          e, "Failed to resolve effective tags for metadata object %s due to not found", object);
    } catch (IOException e) {
      LOG.error("Failed to resolve effective tags for metadata object {}", object, e);
      throw new RuntimeException(e);
    }
  }

  private MetadataObject normalizeForLookup(String metalake, MetadataObject object) {
    switch (object.type()) {
      case SCHEMA:
      case TABLE:
      case COLUMN:
      case VIEW:
      case FUNCTION:
      case FILESET:
      case TOPIC:
      case MODEL:
      case SEMANTIC_MODEL:
        // resolveWithSources checks the original requested objects before building the chain.
        // Normalize each original chain node: normalizing an already unquoted name again can
        // change its meaning.
        NameIdentifier identifier =
            CapabilityHelpers.normalizeMetadataIdentifier(
                MetadataObjectUtil.toEntityIdent(metalake, object),
                Capability.Scope.valueOf(object.type().name()),
                GravitinoEnv.getInstance().catalogManager(),
                () -> entityStore);
        return NameIdentifierUtil.toMetadataObject(
            identifier, MetadataObjectUtil.toEntityType(object));
      default:
        return object;
    }
  }
}
