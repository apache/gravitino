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
package org.apache.gravitino.utils;

import static com.google.common.base.Preconditions.checkNotNull;

import com.google.common.base.Joiner;
import com.google.common.base.Preconditions;
import com.google.common.base.Splitter;
import com.google.common.collect.BiMap;
import com.google.common.collect.ImmutableBiMap;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.SupportsOntologyIdLookup;
import org.apache.gravitino.authorization.AuthorizationUtils;
import org.apache.gravitino.exceptions.IllegalMetadataObjectException;
import org.apache.gravitino.exceptions.NoSuchDomainException;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.exceptions.NoSuchJobException;
import org.apache.gravitino.exceptions.NoSuchJobTemplateException;
import org.apache.gravitino.exceptions.NoSuchMetadataObjectException;
import org.apache.gravitino.exceptions.NoSuchPolicyException;
import org.apache.gravitino.exceptions.NoSuchRoleException;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.exceptions.NoSuchTagException;
import org.apache.gravitino.kb.KnowledgeBaseArticle;
import org.apache.gravitino.meta.OntologyEntity;

public class MetadataObjectUtil {

  private static final Joiner DOT = Joiner.on(".");
  private static final Splitter DOT_SPLITTER = Splitter.on('.');

  private static final BiMap<MetadataObject.Type, Entity.EntityType> TYPE_TO_TYPE_MAP =
      ImmutableBiMap.<MetadataObject.Type, Entity.EntityType>builder()
          .put(MetadataObject.Type.METALAKE, Entity.EntityType.METALAKE)
          .put(MetadataObject.Type.CATALOG, Entity.EntityType.CATALOG)
          .put(MetadataObject.Type.SCHEMA, Entity.EntityType.SCHEMA)
          .put(MetadataObject.Type.TABLE, Entity.EntityType.TABLE)
          .put(MetadataObject.Type.TOPIC, Entity.EntityType.TOPIC)
          .put(MetadataObject.Type.FILESET, Entity.EntityType.FILESET)
          .put(MetadataObject.Type.COLUMN, Entity.EntityType.COLUMN)
          .put(MetadataObject.Type.ROLE, Entity.EntityType.ROLE)
          .put(MetadataObject.Type.MODEL, Entity.EntityType.MODEL)
          .put(MetadataObject.Type.TAG, Entity.EntityType.TAG)
          .put(MetadataObject.Type.POLICY, Entity.EntityType.POLICY)
          .put(MetadataObject.Type.JOB_TEMPLATE, Entity.EntityType.JOB_TEMPLATE)
          .put(MetadataObject.Type.JOB, Entity.EntityType.JOB)
          .put(MetadataObject.Type.VIEW, Entity.EntityType.VIEW)
          .put(MetadataObject.Type.SEMANTIC_MODEL, Entity.EntityType.SEMANTIC_MODEL)
          .put(MetadataObject.Type.FUNCTION, Entity.EntityType.FUNCTION)
          .put(MetadataObject.Type.GLOSSARY_TERM, Entity.EntityType.GLOSSARY_TERM)
          .put(MetadataObject.Type.DOMAIN, Entity.EntityType.DOMAIN)
          .put(MetadataObject.Type.ONTOLOGY, Entity.EntityType.ONTOLOGY)
          .put(MetadataObject.Type.KNOWLEDGE_BASE_ARTICLE, Entity.EntityType.KNOWLEDGE_BASE_ARTICLE)
          .build();

  private MetadataObjectUtil() {}

  /**
   * Checks the target of a tag or tag-derived policy lookup before resolving its identity.
   *
   * @param object the metadata object to look up
   * @throws IllegalArgumentException if the target is null, a tag, or a policy
   */
  public static void checkTagLookupTarget(MetadataObject object) {
    Preconditions.checkArgument(object != null, "Metadata object cannot be null");
    Preconditions.checkArgument(
        object.type() != MetadataObject.Type.TAG && object.type() != MetadataObject.Type.POLICY,
        "Cannot look up tags or policies for metadata object type %s",
        object.type());
  }

  /**
   * Map the given {@link MetadataObject}'s type to the corresponding {@link Entity.EntityType}.
   *
   * @param metadataObject The metadata object
   * @return The entity type
   * @throws IllegalArgumentException if the metadata object type is unknown
   */
  public static Entity.EntityType toEntityType(MetadataObject metadataObject) {
    Preconditions.checkArgument(metadataObject != null, "metadataObject cannot be null");

    return Optional.ofNullable(TYPE_TO_TYPE_MAP.get(metadataObject.type()))
        .orElseThrow(
            () ->
                new IllegalArgumentException(
                    "Unknown metadata object type: " + metadataObject.type()));
  }

  /**
   * Map the given {@link MetadataObject}'s type to the corresponding {@link Entity.EntityType}.
   *
   * @param type The metadata object type
   * @return The entity type
   * @throws IllegalArgumentException if the metadata object type is unknown
   */
  public static Entity.EntityType toEntityType(MetadataObject.Type type) {
    Preconditions.checkArgument(type != null, "metadataObject type cannot be null");

    return Optional.ofNullable(TYPE_TO_TYPE_MAP.get(type))
        .orElseThrow(() -> new IllegalArgumentException("Unknown metadata object type: " + type));
  }

  /**
   * Returns the entity types that metadata object types are mapped to. A metadata object type that
   * is not backed by an entity yet has no entry here.
   *
   * @return The entity types of the metadata objects.
   */
  public static Set<Entity.EntityType> metadataObjectEntityTypes() {
    return TYPE_TO_TYPE_MAP.values();
  }

  /**
   * Convert the given {@link MetadataObject} full name to the corresponding {@link NameIdentifier}.
   *
   * @param metalakeName The metalake name
   * @param metadataObject The metadata object
   * @return The entity identifier
   * @throws IllegalArgumentException if the metadata object type is unsupported or unknown.
   */
  public static NameIdentifier toEntityIdent(String metalakeName, MetadataObject metadataObject) {
    Preconditions.checkArgument(
        StringUtils.isNotBlank(metalakeName), "metalakeName cannot be blank");
    Preconditions.checkArgument(metadataObject != null, "metadataObject cannot be null");

    switch (metadataObject.type()) {
      case METALAKE:
        return NameIdentifierUtil.ofMetalake(metadataObject.name());
      case ROLE:
        return AuthorizationUtils.ofRole(metalakeName, metadataObject.name());
      case TAG:
        return NameIdentifierUtil.ofTag(metalakeName, metadataObject.name());
      case POLICY:
        return NameIdentifierUtil.ofPolicy(metalakeName, metadataObject.name());
      case JOB:
        return NameIdentifierUtil.ofJob(metalakeName, metadataObject.name());
      case JOB_TEMPLATE:
        return NameIdentifierUtil.ofJobTemplate(metalakeName, metadataObject.name());
      case ONTOLOGY:
        return NameIdentifierUtil.ofOntology(metalakeName, metadataObject.name());
      case GLOSSARY_TERM:
        return NameIdentifierUtil.ofGlossaryTerm(metalakeName, metadataObject.name());
      case KNOWLEDGE_BASE_ARTICLE:
        return NameIdentifier.of(
            metalakeName, KnowledgeBaseArticle.normalizeName(metadataObject.fullName()));
      case DOMAIN:
        String domainName = metadataObject.fullName();
        NameValidationUtils.validateName("domain", domainName);
        return NameIdentifierUtil.ofDomain(metalakeName, domainName);
      case COLUMN:
        if (StringUtils.isNotBlank(metadataObject.parent())
            && StringUtils.isNotBlank(metadataObject.name())) {
          List<String> tableLevels = DOT_SPLITTER.splitToList(metadataObject.parent());
          if (tableLevels.size() == 3) {
            return NameIdentifierUtil.ofColumn(
                metalakeName,
                tableLevels.get(0),
                tableLevels.get(1),
                tableLevels.get(2),
                metadataObject.name());
          }
        }
        return NameIdentifier.parse(DOT.join(metalakeName, metadataObject.fullName()));
      case VIEW:
      case SEMANTIC_MODEL:
      case CATALOG:
      case SCHEMA:
      case TABLE:
      case TOPIC:
      case FILESET:
      case MODEL:
      case FUNCTION:
        String fullName = DOT.join(metalakeName, metadataObject.fullName());
        return NameIdentifier.parse(fullName);
      default:
        throw new IllegalArgumentException(
            "Unknown metadata object type: " + metadataObject.type());
    }
  }

  /**
   * Returns the ancestor metadata objects from which the given metadata object inherits tags and
   * policies, ordered from the nearest ancestor to the outermost (the metadata object itself is not
   * included).
   *
   * <p>This is similar to repeatedly calling {@link MetadataObjects#parent(MetadataObject)}, but it
   * additionally expands hierarchical (multi-level) schemas: a schema name such as {@code a:b:c}
   * (using the configured schema separator) has the intermediate schemas {@code a:b} and {@code a}
   * as ancestors. Without this expansion, inheritance would jump directly from {@code a:b:c} to the
   * catalog and skip the intermediate parent schemas, so tags/policies assigned to a parent schema
   * would not be inherited by its child schemas and the objects within them.
   *
   * <p>The hierarchical schema separator is resolved from {@link
   * HierarchicalSchemaUtil#schemaSeparator()}, which reads the server config from {@link
   * org.apache.gravitino.GravitinoEnv} and falls back to the default {@code ":"} ({@link
   * org.apache.gravitino.Configs#SCHEMA_SEPARATOR}) when the config is not available (for example
   * in unit tests that do not boot the server). Tests that need a deterministic separator without
   * booting the server should call {@link #getParentMetadataObjects(MetadataObject, String)} with
   * an explicit separator instead.
   *
   * @param object The metadata object
   * @return The ancestor metadata objects, nearest first
   */
  public static List<MetadataObject> getParentMetadataObjects(MetadataObject object) {
    return getParentMetadataObjects(object, HierarchicalSchemaUtil.schemaSeparator());
  }

  /**
   * Returns the ancestor metadata objects of the given metadata object using the provided
   * hierarchical schema separator. See {@link #getParentMetadataObjects(MetadataObject)}.
   *
   * @param object The metadata object
   * @param separator The external hierarchical schema separator
   * @return The ancestor metadata objects, nearest first
   */
  static List<MetadataObject> getParentMetadataObjects(MetadataObject object, String separator) {
    Preconditions.checkArgument(object != null, "metadataObject cannot be null");

    List<MetadataObject> parents = new ArrayList<>();
    MetadataObject current = object;
    while (current != null) {
      // When the current object is a hierarchical (multi-level) schema, its intermediate parent
      // schemas are ancestors too. Add them (nearest first) before walking up to the catalog.
      if (current.type() == MetadataObject.Type.SCHEMA
          && HierarchicalSchemaUtil.isHierarchical(current.name(), separator)) {
        String catalogName = current.parent();
        List<String> ancestorSchemas =
            HierarchicalSchemaUtil.getAncestorNames(current.name(), separator);
        for (int i = ancestorSchemas.size() - 1; i >= 0; i--) {
          parents.add(
              MetadataObjects.of(catalogName, ancestorSchemas.get(i), MetadataObject.Type.SCHEMA));
        }
      }

      MetadataObject parent = MetadataObjects.parent(current);
      if (parent != null) {
        parents.add(parent);
      }
      current = parent;
    }

    return parents;
  }

  /**
   * This method will check if the entity is existed explicitly, internally this check will load the
   * entity from underlying sources to entity store if not stored, and will allocate an uid for this
   * entity, with this uid tags can be associated with this entity. This method should be called out
   * of the tree lock, otherwise it will cause deadlock.
   *
   * @param metalake The metalake name
   * @param object The metadata object
   * @throws NoSuchMetadataObjectException if the metadata object type doesn't exist.
   */
  public static void checkMetadataObject(String metalake, MetadataObject object) {
    GravitinoEnv env = GravitinoEnv.getInstance();
    NameIdentifier identifier = toEntityIdent(metalake, object);

    Supplier<NoSuchMetadataObjectException> exceptionToThrowSupplier =
        () ->
            new NoSuchMetadataObjectException(
                "Metadata object %s type %s doesn't exist", object.fullName(), object.type());

    switch (object.type()) {
      case METALAKE:
        if (!metalake.equals(object.name())) {
          throw new IllegalMetadataObjectException("The metalake object name must be %s", metalake);
        }
        NameIdentifierUtil.checkMetalake(identifier);
        check(
            env.internalMetalakeDispatcher().metalakeExists(identifier), exceptionToThrowSupplier);
        break;

      case CATALOG:
        NameIdentifierUtil.checkCatalog(identifier);
        check(env.internalCatalogDispatcher().catalogExists(identifier), exceptionToThrowSupplier);
        break;

      case SCHEMA:
        NameIdentifierUtil.checkSchema(identifier);
        check(env.internalSchemaDispatcher().schemaExists(identifier), exceptionToThrowSupplier);
        break;

      case FILESET:
        NameIdentifierUtil.checkFileset(identifier);
        check(env.internalFilesetDispatcher().filesetExists(identifier), exceptionToThrowSupplier);
        break;

      case TABLE:
        NameIdentifierUtil.checkTable(identifier);
        check(env.internalTableDispatcher().tableExists(identifier), exceptionToThrowSupplier);
        break;

      case COLUMN:
        NameIdentifierUtil.checkColumn(identifier);
        NameIdentifier tableIdent = NameIdentifier.of(identifier.namespace().levels());
        try {
          // Column IDs must reflect source schema changes even when the table identity is
          // unchanged.
          env.internalTableDispatcher().loadTable(tableIdent);
        } catch (NoSuchTableException | NoSuchSchemaException e) {
          throw exceptionToThrowSupplier.get();
        }
        break;

      case TOPIC:
        NameIdentifierUtil.checkTopic(identifier);
        check(env.internalTopicDispatcher().topicExists(identifier), exceptionToThrowSupplier);
        break;

      case MODEL:
        NameIdentifierUtil.checkModel(identifier);
        check(env.internalModelDispatcher().modelExists(identifier), exceptionToThrowSupplier);
        break;

      case FUNCTION:
        NameIdentifierUtil.checkFunction(identifier);
        check(
            env.internalFunctionDispatcher().functionExists(identifier), exceptionToThrowSupplier);
        break;

      case VIEW:
        NameIdentifierUtil.checkView(identifier);
        check(env.internalViewDispatcher().viewExists(identifier), exceptionToThrowSupplier);
        break;

      case SEMANTIC_MODEL:
        NameIdentifierUtil.checkSemanticModel(identifier);
        check(
            env.internalSemanticModelDispatcher().semanticModelExists(identifier),
            exceptionToThrowSupplier);
        break;

      case ROLE:
        AuthorizationUtils.checkRole(identifier);
        try {
          env.internalAccessControlDispatcher().getRole(metalake, object.fullName());
        } catch (NoSuchRoleException nsr) {
          throw exceptionToThrowSupplier.get();
        }
        break;

      case TAG:
        NameIdentifierUtil.checkTag(identifier);
        try {
          env.internalTagDispatcher().getTag(metalake, object.fullName());
        } catch (NoSuchTagException nsr) {
          throw exceptionToThrowSupplier.get();
        }
        break;

      case POLICY:
        NameIdentifierUtil.checkPolicy(identifier);
        try {
          env.internalPolicyDispatcher().getPolicy(metalake, object.fullName());
        } catch (NoSuchPolicyException nsr) {
          throw checkNotNull(exceptionToThrowSupplier).get();
        }
        break;

      case JOB:
        NameIdentifierUtil.checkJob(identifier);
        try {
          env.internalJobOperationDispatcher().getJob(metalake, object.fullName(), false);
        } catch (NoSuchJobException e) {
          throw exceptionToThrowSupplier.get();
        }
        break;

      case JOB_TEMPLATE:
        NameIdentifierUtil.checkJobTemplate(identifier);
        try {
          env.internalJobOperationDispatcher().getJobTemplate(metalake, object.fullName());
        } catch (NoSuchJobTemplateException e) {
          throw exceptionToThrowSupplier.get();
        }
        break;

      case ONTOLOGY:
        try {
          // An existence check needs only the ID, not the ontology definition.
          EntityStore store = env.entityStore();
          if (store instanceof SupportsOntologyIdLookup) {
            ((SupportsOntologyIdLookup) store).getOntologyId(identifier);
          } else {
            store.get(identifier, Entity.EntityType.ONTOLOGY, OntologyEntity.class);
          }
        } catch (NoSuchEntityException e) {
          throw exceptionToThrowSupplier.get();
        } catch (IOException e) {
          throw new RuntimeException("Failed to load ontology metadata", e);
        }
        break;

      case DOMAIN:
        NameIdentifierUtil.checkDomain(identifier);
        try {
          env.internalDomainDispatcher().getDomain(metalake, object.fullName());
        } catch (NoSuchDomainException e) {
          throw exceptionToThrowSupplier.get();
        }
        break;

      default:
        throw new IllegalArgumentException(
            String.format("Doesn't support the type %s", object.type()));
    }
  }

  /**
   * Checks metadata objects, probing each table and refreshing its columns at most once per call.
   *
   * <p>Every object's identifier is validated. Successful table checks are shared only within this
   * call. Like {@link #checkMetadataObject(String, MetadataObject)}, this must be called outside
   * the tree lock because checking an object may load it into the entity store.
   *
   * @param metalake The metalake name.
   * @param objects The metadata objects to check, in order.
   * @throws NoSuchMetadataObjectException if a metadata object does not exist.
   */
  public static void checkMetadataObjects(String metalake, List<MetadataObject> objects) {
    Set<NameIdentifier> checkedTables = new HashSet<>();
    Set<NameIdentifier> refreshedTables = new HashSet<>();
    for (MetadataObject object : objects) {
      Preconditions.checkArgument(object != null, "metadataObject cannot be null");
      if (object.type() != MetadataObject.Type.TABLE
          && object.type() != MetadataObject.Type.COLUMN) {
        checkMetadataObject(metalake, object);
        continue;
      }

      NameIdentifier identifier = toEntityIdent(metalake, object);
      NameIdentifier tableIdentifier;
      if (object.type() == MetadataObject.Type.COLUMN) {
        NameIdentifierUtil.checkColumn(identifier);
        tableIdentifier = NameIdentifier.of(identifier.namespace().levels());
      } else {
        NameIdentifierUtil.checkTable(identifier);
        tableIdentifier = identifier;
      }
      if (object.type() == MetadataObject.Type.COLUMN) {
        if (refreshedTables.add(tableIdentifier)) {
          checkMetadataObject(metalake, object);
          checkedTables.add(tableIdentifier);
        }
      } else if (checkedTables.add(tableIdentifier)) {
        checkMetadataObject(metalake, object);
      }
    }
  }

  private static void check(
      final boolean expression, Supplier<? extends RuntimeException> exceptionToThrowSupplier) {
    if (!expression) {
      Preconditions.checkArgument(
          exceptionToThrowSupplier != null, "exceptionToThrowSupplier should not be null");
      throw exceptionToThrowSupplier.get();
    }
  }
}
