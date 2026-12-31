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
package org.apache.gravitino.catalog;

import static org.apache.gravitino.Entity.EntityType.FILESET;
import static org.apache.gravitino.Entity.EntityType.FUNCTION;
import static org.apache.gravitino.Entity.EntityType.SCHEMA;
import static org.apache.gravitino.catalog.PropertiesMetadataHelpers.validatePropertyForCreate;
import static org.apache.gravitino.utils.NameIdentifierUtil.getCatalogIdentifier;
import static org.apache.gravitino.utils.NameIdentifierUtil.ofFileset;

import com.google.common.base.Preconditions;
import java.io.IOException;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import javax.annotation.Nullable;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.Triple;
import org.apache.gravitino.EntityAlreadyExistsException;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.Schema;
import org.apache.gravitino.SchemaChange;
import org.apache.gravitino.StringIdentifier;
import org.apache.gravitino.connector.HasPropertyMetadata;
import org.apache.gravitino.connector.SupportsCascadeDropCheck;
import org.apache.gravitino.connector.capability.Capability;
import org.apache.gravitino.exceptions.GravitinoRuntimeException;
import org.apache.gravitino.exceptions.NoSuchCatalogException;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.NonEmptySchemaException;
import org.apache.gravitino.exceptions.OptimisticLockException;
import org.apache.gravitino.exceptions.SchemaAlreadyExistsException;
import org.apache.gravitino.lock.LockType;
import org.apache.gravitino.lock.TreeLockUtils;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.FilesetEntity;
import org.apache.gravitino.meta.FunctionEntity;
import org.apache.gravitino.meta.SchemaEntity;
import org.apache.gravitino.secret.SecretAlterChanges;
import org.apache.gravitino.secret.SecretBinding;
import org.apache.gravitino.secret.SecretConstants;
import org.apache.gravitino.secret.SecretManager;
import org.apache.gravitino.secret.SecretPropertyUtils;
import org.apache.gravitino.secret.SecretReference;
import org.apache.gravitino.secret.SecretUrn;
import org.apache.gravitino.secret.SecretVersionChanges;
import org.apache.gravitino.secret.SecretVersionChangesHolder;
import org.apache.gravitino.storage.IdGenerator;
import org.apache.gravitino.utils.PrincipalUtils;
import org.apache.gravitino.utils.SchemaEntityCleaner;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class SchemaOperationDispatcher extends OperationDispatcher implements SchemaDispatcher {

  private static final Logger LOG = LoggerFactory.getLogger(SchemaOperationDispatcher.class);

  @Nullable private final FilesetDispatcher filesetDispatcher;

  /**
   * Creates a new SchemaOperationDispatcher instance.
   *
   * @param catalogManager The CatalogManager instance to be used for schema operations.
   * @param store The EntityStore instance to be used for schema operations.
   * @param idGenerator The IdGenerator instance to be used for schema operations.
   * @param secretManager The SecretManager instance to be used for secret operations.
   */
  public SchemaOperationDispatcher(
      CatalogManager catalogManager,
      EntityStore store,
      IdGenerator idGenerator,
      SecretManager secretManager) {
    this(catalogManager, store, idGenerator, secretManager, null);
  }

  /**
   * Creates a new SchemaOperationDispatcher instance.
   *
   * @param catalogManager The CatalogManager instance to be used for schema operations.
   * @param store The EntityStore instance to be used for schema operations.
   * @param idGenerator The IdGenerator instance to be used for schema operations.
   * @param secretManager The SecretManager instance to be used for secret operations.
   * @param filesetDispatcher The fileset dispatcher used to drop filesets on cascade schema drop.
   */
  public SchemaOperationDispatcher(
      CatalogManager catalogManager,
      EntityStore store,
      IdGenerator idGenerator,
      SecretManager secretManager,
      FilesetDispatcher filesetDispatcher) {
    super(catalogManager, store, idGenerator, secretManager);
    this.filesetDispatcher = filesetDispatcher;
  }

  /**
   * Lists the schemas within the specified namespace.
   *
   * @param namespace The namespace in which to list schemas.
   * @return An array of NameIdentifier objects representing the schemas within the specified
   *     namespace.
   * @throws NoSuchCatalogException If the catalog namespace does not exist.
   */
  @Override
  public NameIdentifier[] listSchemas(Namespace namespace) throws NoSuchCatalogException {
    return TreeLockUtils.doWithTreeLock(
        NameIdentifier.of(namespace.levels()),
        LockType.READ,
        () ->
            doWithCatalog(
                getCatalogIdentifier(NameIdentifier.of(namespace.levels())),
                c -> c.doWithSchemaOps(s -> s.listSchemas(namespace)),
                NoSuchCatalogException.class));
  }

  /**
   * Creates a new schema.
   *
   * @param ident The identifier for the schema to be created.
   * @param comment The comment for the new schema.
   * @param properties Additional properties for the new schema.
   * @return The created Schema object.
   * @throws NoSuchCatalogException If the catalog corresponding to the provided identifier does not
   *     exist.
   * @throws SchemaAlreadyExistsException If a schema with the same identifier already exists.
   * @throws GravitinoRuntimeException If external creation succeeds but registration fails; resolve
   *     the entity-store error, verify the source identity, and use loadSchema to import it.
   */
  @Override
  public Schema createSchema(NameIdentifier ident, String comment, Map<String, String> properties)
      throws NoSuchCatalogException, SchemaAlreadyExistsException {
    return createSchema(ident, comment, properties, Collections.emptyMap(), Collections.emptyMap());
  }

  /**
   * {@inheritDoc}
   *
   * @throws GravitinoRuntimeException If external creation succeeds but registration fails; resolve
   *     the entity-store error, verify the source identity, and use loadSchema to import it. Secret
   *     material referenced by the externally created schema is retained for reconciliation.
   */
  @Override
  public Schema createSchema(
      NameIdentifier ident,
      String comment,
      Map<String, String> properties,
      Map<String, SecretBinding> secretBindings,
      Map<String, SecretReference> secretReferences)
      throws NoSuchCatalogException, SchemaAlreadyExistsException {
    NameIdentifier catalogIdent = getCatalogIdentifier(ident);

    long uid = idGenerator.nextId();
    Map<String, String> entityProperties =
        SecretPropertyUtils.copyEntityProperties(properties, secretBindings, secretReferences);
    Map<String, String> secretPlaintexts =
        secretManager.assembleSecretPlaintexts(
            properties, entityProperties, "schema", uid, secretBindings, secretReferences);
    doWithCatalog(
        catalogIdent,
        c ->
            c.doWithPropertiesMeta(
                p -> {
                  validatePropertyForCreate(p.schemaPropertiesMetadata(), entityProperties);
                  return null;
                }),
        IllegalArgumentException.class);
    // Add StringIdentifier to the properties, the specific catalog will handle this
    // StringIdentifier to make sure only when the operation is successful, the related
    // SchemaEntity will be visible.
    //
    // Same split as CatalogManager: create/storage properties keep secret URNs. Connectors that
    // need plaintext for runtime (e.g. Fileset FS) resolve at the conf boundary — see
    // FilesetCatalogOperations.mergeUpLevelConfigurations / CatalogManager.createBaseCatalog.
    StringIdentifier stringId = StringIdentifier.fromId(uid);
    Map<String, String> updatedProperties =
        StringIdentifier.newPropertiesWithId(stringId, entityProperties);

    // Write secrets before createSchema: create paths that resolve URNs (e.g. Fileset FS
    // mergeUpLevelConfigurations, catalog createBaseCatalog) require secrets to exist first.
    // Roll back secrets only if the catalog has not created the schema; once it has, the schema may
    // reference them even if a later step fails.
    secretManager.validateProposedSecrets(entityProperties, secretPlaintexts);
    SecretVersionChanges stagedSecrets =
        secretManager.stageSecrets(null, entityProperties, "schema", uid, secretPlaintexts);
    AtomicBoolean createdInCatalog = new AtomicBoolean();
    Schema createdSchema;
    try {
      createdSchema =
          TreeLockUtils.doWithTreeLock(
              catalogIdent,
              LockType.WRITE,
              () -> {
                boolean isManagedSchema = isManagedEntity(catalogIdent, Capability.Scope.SCHEMA);
                if (!isManagedSchema) {
                  // Check before source creation so a renamed schema can still be imported under
                  // its new name. Never interpret a store failure as permission to replace its
                  // identity.
                  try {
                    if (store.exists(ident, SCHEMA)) {
                      throw new SchemaAlreadyExistsException(
                          "Schema %s is already registered in Gravitino. If it was renamed externally, "
                              + "loadSchema under its new name before creating this name. Otherwise, "
                              + "verify the old source identity is gone before removing its registration.",
                          ident);
                    }
                  } catch (IOException e) {
                    throw new GravitinoRuntimeException(
                        e,
                        "Cannot verify the registration of schema %s. Resolve the entity-store error "
                            + "before retrying; source creation has not been attempted.",
                        ident);
                  }
                }
                // we do not retrieve the schema again (to obtain some values generated by
                // underlying catalog) since some catalogs' API is async and the schema may not
                // be created immediately
                Schema schema =
                    doWithCatalog(
                        catalogIdent,
                        c ->
                            c.doWithSchemaOps(
                                s -> {
                                  Schema created =
                                      mutateSchema(
                                          c,
                                          ident,
                                          () -> s.createSchema(ident, comment, updatedProperties));
                                  createdInCatalog.set(true);
                                  return created;
                                }),
                        NoSuchCatalogException.class,
                        SchemaAlreadyExistsException.class);

                // If the Schema is maintained by the Gravitino's store, we don't have to store
                // again.
                if (isManagedSchema) {
                  return EntityCombinedSchema.of(schema)
                      .withHiddenProperties(
                          getMaskAndOmitKeys(
                              catalogIdent,
                              HasPropertyMetadata::schemaPropertiesMetadata,
                              schema.properties()));
                }

                // Persist properties (including secret URNs) in the entity store so cleanup still
                // works when the underlying catalog does not retain schema properties.
                SchemaEntity schemaEntity =
                    SchemaEntity.builder()
                        .withId(uid)
                        .withName(ident.name())
                        .withNamespace(ident.namespace())
                        .withProperties(updatedProperties)
                        .withAuditInfo(
                            AuditInfo.builder()
                                .withCreator(PrincipalUtils.getCurrentPrincipal().getName())
                                .withCreateTime(Instant.now())
                                .build())
                        .build();

                try {
                  store.put(schemaEntity, true /* overwrite */);
                } catch (EntityAlreadyExistsException e) {
                  throw new SchemaAlreadyExistsException(
                      e,
                      "Schema %s was created in the external catalog, but its registration conflicts "
                          + "with an existing entity. Verify and reconcile the registered and source "
                          + "identities before continuing; loading the schema does not resolve this conflict.",
                      ident);
                } catch (Exception e) {
                  LOG.error(FormattedErrorMessages.STORE_OP_FAILURE, "put", ident, e);
                  throw new GravitinoRuntimeException(
                      e,
                      "Schema %s was created in the external catalog, but its registration in Gravitino "
                          + "failed. Resolve the entity-store error, verify the source identity, and use "
                          + "loadSchema to import it. Do not repeat createSchema; it will report already exists.",
                      ident);
                }

                // Merge both the metadata from catalog operation and the metadata from entity
                // store.
                return EntityCombinedSchema.of(schema, schemaEntity)
                    .withHiddenProperties(
                        getMaskAndOmitKeys(
                            catalogIdent,
                            HasPropertyMetadata::schemaPropertiesMetadata,
                            schema.properties()));
              });
    } catch (RuntimeException e) {
      // Once the catalog created the schema, the schema may reference these URNs, so keep its
      // secrets even if a later step, such as the entity-store registration, fails.
      if (!createdInCatalog.get()) {
        secretManager.rollbackSecrets(stagedSecrets);
      }
      throw e;
    }
    secretManager.commitSecrets(stagedSecrets);
    return createdSchema;
  }

  /**
   * Loads and retrieves a schema.
   *
   * @param ident The identifier of the schema to be loaded.
   * @return The loaded Schema object.
   * @throws NoSuchSchemaException If the schema does not exist.
   */
  @Override
  public Schema loadSchema(NameIdentifier ident) throws NoSuchSchemaException {
    return loadAndImportSchema(ident, AuditInfo.EMPTY);
  }

  /** {@inheritDoc} */
  @Override
  public Schema importSchema(NameIdentifier ident, AuditInfo auditInfo)
      throws NoSuchSchemaException {
    Preconditions.checkArgument(auditInfo != null, "auditInfo must not be null");
    return loadAndImportSchema(ident, auditInfo);
  }

  /**
   * Alters the schema by applying the provided schema changes.
   *
   * @param ident The identifier of the schema to be altered.
   * @param changes The array of SchemaChange objects representing the alterations to apply.
   * @return The altered Schema object.
   * @throws NoSuchSchemaException If the schema corresponding to the provided identifier does not
   *     exist.
   */
  @Override
  public Schema alterSchema(NameIdentifier ident, SchemaChange... changes)
      throws NoSuchSchemaException {

    NameIdentifier catalogIdent = getCatalogIdentifier(ident);
    // Gravitino does not support alter schema currently, so we do not need to check whether there
    // exists SchemaChange.renameSchema in the changes and can lock schema directly.
    return TreeLockUtils.doWithTreeLock(
        ident,
        LockType.WRITE,
        () -> {
          // Asked before the alter, so nothing that can throw runs between the alter and the
          // secret commit below.
          boolean isManagedSchema = isManagedEntity(catalogIdent, Capability.Scope.SCHEMA);
          Triple<Schema, SchemaChange[], SecretVersionChanges> alterResult =
              alterSchemaUnderLock(ident, catalogIdent, isManagedSchema, changes);
          Schema alteredSchema = alterResult.getLeft();
          SchemaChange[] effectiveChanges = alterResult.getMiddle();
          // Secrets of an external alter that read a SchemaEntity, to commit after its update.
          SecretVersionChanges secretVersionChanges = alterResult.getRight();

          // If the Schema is maintained by the Gravitino's store, we don't have to alter again.
          if (isManagedSchema) {
            secretManager.commitSecrets(secretVersionChanges);
            return EntityCombinedSchema.of(alteredSchema)
                .withHiddenProperties(
                    getMaskAndOmitKeys(
                        catalogIdent,
                        HasPropertyMetadata::schemaPropertiesMetadata,
                        alteredSchema.properties()));
          }

          StringIdentifier stringId = getStringIdFromProperties(alteredSchema.properties());
          // Case 1: The schema is not created by Gravitino and this schema is never imported.
          SchemaEntity se = null;
          if (stringId == null) {
            se = getEntity(ident, SCHEMA, SchemaEntity.class);
            if (se == null) {
              secretManager.commitSecrets(secretVersionChanges.withoutReleased());
              return EntityCombinedSchema.of(alteredSchema)
                  .withHiddenProperties(
                      getMaskAndOmitKeys(
                          catalogIdent,
                          HasPropertyMetadata::schemaPropertiesMetadata,
                          alteredSchema.properties()));
            }
          }

          long schemaId;
          if (stringId != null) {
            schemaId = stringId.id();
          } else {
            schemaId = se.id();
          }

          SchemaEntity updatedSchemaEntity =
              operateOnEntity(
                  ident,
                  id ->
                      store.update(
                          id,
                          SchemaEntity.class,
                          SCHEMA,
                          schemaEntity ->
                              SchemaEntity.builder()
                                  .withId(schemaEntity.id())
                                  .withName(schemaEntity.name())
                                  .withNamespace(ident.namespace())
                                  .withProperties(
                                      propertiesForSchemaEntityAlter(
                                          schemaEntity, effectiveChanges))
                                  .withAuditInfo(
                                      AuditInfo.builder()
                                          .withCreator(schemaEntity.auditInfo().creator())
                                          .withCreateTime(schemaEntity.auditInfo().createTime())
                                          .withLastModifier(
                                              PrincipalUtils.getCurrentPrincipal().getName())
                                          .withLastModifiedTime(Instant.now())
                                          .build())
                                  .build()),
                  "UPDATE",
                  schemaId);
          // operateOnEntity logs and returns null when the update fails or the updated entity's id
          // does not match. The new versions are made current either way; if it returns null, the
          // released ones are kept because the entity may still reference them.
          secretManager.commitSecrets(
              updatedSchemaEntity == null
                  ? secretVersionChanges.withoutReleased()
                  : secretVersionChanges);

          return EntityCombinedSchema.of(alteredSchema, updatedSchemaEntity)
              .withHiddenProperties(
                  getMaskAndOmitKeys(
                      catalogIdent,
                      HasPropertyMetadata::schemaPropertiesMetadata,
                      alteredSchema.properties()));
        });
  }

  private Triple<Schema, SchemaChange[], SecretVersionChanges> alterSchemaUnderLock(
      NameIdentifier ident,
      NameIdentifier catalogIdent,
      boolean isManagedSchema,
      SchemaChange... changes)
      throws NoSuchSchemaException {
    if (isManagedSchema && usesManagedSchemaOperations(catalogIdent)) {
      return alterManagedSchemaUnderLock(ident, changes);
    }
    return alterExternalSchemaUnderLock(ident, catalogIdent, changes);
  }

  private boolean usesManagedSchemaOperations(NameIdentifier catalogIdent) {
    return doWithCatalog(
        catalogIdent,
        c -> c.doWithSchemaOps(s -> s instanceof ManagedSchemaOperations),
        NoSuchSchemaException.class);
  }

  private Triple<Schema, SchemaChange[], SecretVersionChanges> alterManagedSchemaUnderLock(
      NameIdentifier ident, SchemaChange... changes) throws NoSuchSchemaException {
    validateAlterProperties(ident, HasPropertyMetadata::schemaPropertiesMetadata, changes);

    SecretVersionChangesHolder stagedSecrets = new SecretVersionChangesHolder();
    SchemaChange[][] effectiveChangesHolder = new SchemaChange[1][];
    boolean alterCommitted = false;
    try {
      SchemaEntity updatedEntity =
          store.update(
              ident,
              SchemaEntity.class,
              SCHEMA,
              existing -> {
                Map<String, String> currentProperties =
                    existing.properties() == null
                        ? new HashMap<>()
                        : new HashMap<>(existing.properties());
                Pair<SchemaChange[], SecretVersionChanges> secretResult =
                    SecretAlterChanges.prepareSchemaChanges(
                        secretManager, currentProperties, existing.id(), changes);
                stagedSecrets.set(secretResult.getRight());
                effectiveChangesHolder[0] = secretResult.getLeft();
                return SchemaEntityChanges.apply(ident, existing, secretResult.getLeft());
              });
      alterCommitted = true;
      secretManager.commitSecrets(stagedSecrets.get());
      Schema alteredSchema =
          ManagedSchemaOperations.ManagedSchema.builder()
              .withName(ident.name())
              .withComment(updatedEntity.comment())
              .withProperties(updatedEntity.properties())
              .withAuditInfo(updatedEntity.auditInfo())
              .build();
      return Triple.of(alteredSchema, effectiveChangesHolder[0], SecretVersionChanges.EMPTY);
    } catch (NoSuchEntityException e) {
      throw new NoSuchSchemaException(e, "Schema %s does not exist", ident);
    } catch (IOException e) {
      throw new RuntimeException("Failed to alter schema " + ident, e);
    } finally {
      if (!alterCommitted) {
        secretManager.rollbackSecrets(stagedSecrets.get());
      }
    }
  }

  private <T> T mutateSchema(
      CatalogManager.CatalogWrapper wrapper, NameIdentifier ident, Supplier<T> mutation) {
    // Hive writes the entire database on alter, including its location. Even a catalog
    // without pushdown can address the same HMS as a Ranger-enabled peer.
    if ("default".equalsIgnoreCase(ident.name()) && "hive".equals(wrapper.catalog().provider())) {
      return store.withWarehouseSchemaChange(wrapper.catalog().entity(), mutation);
    }
    return mutation.get();
  }

  private Triple<Schema, SchemaChange[], SecretVersionChanges> alterExternalSchemaUnderLock(
      NameIdentifier ident, NameIdentifier catalogIdent, SchemaChange... changes)
      throws NoSuchSchemaException {
    Schema currentSchema = null;
    NoSuchSchemaException missingSchema = null;
    try {
      currentSchema =
          doWithCatalog(
              catalogIdent,
              c -> c.doWithSchemaOps(s -> s.loadSchema(ident)),
              NoSuchSchemaException.class);
    } catch (NoSuchSchemaException e) {
      // Defer missing-schema handling to catalog alterSchema to preserve catalog semantics.
      missingSchema = e;
    }
    // Prefer SchemaEntity properties for secret URNs (catalog loadSchema may omit them).
    SchemaEntity schemaEntityForSecrets = getEntity(ident, SCHEMA, SchemaEntity.class);
    Map<String, String> currentProperties;
    if (schemaEntityForSecrets != null
        && schemaEntityForSecrets.properties() != null
        && !schemaEntityForSecrets.properties().isEmpty()) {
      currentProperties = new HashMap<>(schemaEntityForSecrets.properties());
    } else if (currentSchema != null && currentSchema.properties() != null) {
      currentProperties = new HashMap<>(currentSchema.properties());
    } else {
      currentProperties = new HashMap<>();
    }

    validateAlterProperties(ident, HasPropertyMetadata::schemaPropertiesMetadata, changes);

    StringIdentifier currentStringId = getStringIdFromProperties(currentProperties);
    // Null for a schema that was never imported: then the alter cannot touch write-through secrets.
    Long entityIdForSecrets;
    if (currentStringId != null) {
      entityIdForSecrets = currentStringId.id();
    } else if (schemaEntityForSecrets != null) {
      entityIdForSecrets = schemaEntityForSecrets.id();
    } else {
      entityIdForSecrets = null;
    }
    // A binding needs the id, so report the missing schema rather than the missing id.
    if (missingSchema != null
        && entityIdForSecrets == null
        && Arrays.stream(changes).anyMatch(c -> c instanceof SchemaChange.SetSecretBinding)) {
      throw missingSchema;
    }

    SecretVersionChangesHolder stagedSecrets = new SecretVersionChangesHolder();
    boolean alterCommitted = false;
    try {
      Pair<SchemaChange[], SecretVersionChanges> secretResult =
          SecretAlterChanges.prepareSchemaChanges(
              secretManager, currentProperties, entityIdForSecrets, changes);
      stagedSecrets.set(secretResult.getRight());
      SchemaChange[] effectiveChanges = secretResult.getLeft();

      Schema alteredSchema =
          doWithCatalog(
              catalogIdent,
              c ->
                  c.doWithSchemaOps(
                      s -> mutateSchema(c, ident, () -> s.alterSchema(ident, effectiveChanges))),
              NoSuchSchemaException.class);
      alterCommitted = true;
      if (schemaEntityForSecrets == null) {
        // No SchemaEntity references the released secrets.
        secretManager.commitSecrets(stagedSecrets.get());
        return Triple.of(alteredSchema, effectiveChanges, SecretVersionChanges.EMPTY);
      }
      return Triple.of(alteredSchema, effectiveChanges, stagedSecrets.get());
    } finally {
      if (!alterCommitted) {
        secretManager.rollbackSecrets(stagedSecrets.get());
      }
    }
  }

  /**
   * Drops a schema.
   *
   * @param ident The identifier of the schema to be dropped.
   * @param cascade Whether to request cascading deletion. A catalog may reject a non-empty schema
   *     even when this is true if it cannot safely contain the deletion.
   * @return True if the schema was successfully dropped, false if the schema doesn't exist.
   * @throws NonEmptySchemaException If the schema is non-empty and cascade is false, or if the
   *     catalog cannot safely support the requested cascading deletion.
   * @throws RuntimeException If an error occurs while dropping the schema.
   */
  @Override
  public boolean dropSchema(NameIdentifier ident, boolean cascade) throws NonEmptySchemaException {
    NameIdentifier catalogIdent = getCatalogIdentifier(ident);

    // Cascade: drop filesets via FilesetDispatcher first so each fileset cleans its own
    // write-through secrets (including under non-fileset catalogs). Do this before the catalog
    // lock to avoid nested TreeLocks.
    if (cascade && filesetDispatcher != null) {
      Namespace filesetNs =
          Namespace.of(ident.namespace().level(0), ident.namespace().level(1), ident.name());
      List<FilesetEntity> filesets;
      try {
        filesets = store.list(filesetNs, FilesetEntity.class, FILESET);
      } catch (NoSuchEntityException e) {
        filesets = Collections.emptyList();
      } catch (IOException e) {
        throw new RuntimeException("Failed to list filesets under schema " + ident, e);
      }
      // The MANAGED filesets of the schema do not block each other while it is dropped with all its
      // filesets.
      try (FilesetDropScope ignored = FilesetDropScope.enter(ident)) {
        // Refuse the whole drop before anything of it is deleted.
        if (!filesets.isEmpty()) {
          doWithCatalog(
              catalogIdent,
              c ->
                  c.doWithCatalogOps(
                      operations -> {
                        if (operations instanceof SupportsCascadeDropCheck) {
                          ((SupportsCascadeDropCheck) operations).checkCascadeDrop(ident);
                        }
                        return null;
                      }),
              RuntimeException.class);
        }
        for (FilesetEntity fileset : filesets) {
          filesetDispatcher.dropFileset(
              ofFileset(
                  filesetNs.level(0), filesetNs.level(1), filesetNs.level(2), fileset.name()));
        }
      }
    }

    return TreeLockUtils.doWithTreeLock(
        catalogIdent,
        LockType.WRITE,
        () -> {
          // Schema secret URNs live on SchemaEntity in the store (catalog loadSchema may omit
          // them). Fileset write-through secrets on cascade are cleaned via FilesetDispatcher
          // above (and FilesetCatalogOperations.dropSchema as a fallback for fileset catalogs).
          Map<String, String> schemaProperties = new HashMap<>();
          SchemaEntity schemaEntity = getEntity(ident, SCHEMA, SchemaEntity.class);
          if (schemaEntity != null
              && schemaEntity.properties() != null
              && !schemaEntity.properties().isEmpty()) {
            schemaProperties = new HashMap<>(schemaEntity.properties());
          }

          boolean hasProtectedObjects = !cascade && hasGravitinoOnlyObjects(ident);
          if (hasProtectedObjects
              && doWithCatalog(
                  catalogIdent,
                  c -> c.doWithSchemaOps(s -> s.schemaExists(ident)),
                  RuntimeException.class)) {
            throw new NonEmptySchemaException(
                "Schema %s contains functions or Semantic Models. Drop them first or use cascade.",
                ident);
          }

          boolean droppedFromCatalog =
              doWithCatalog(
                  catalogIdent,
                  c ->
                      c.doWithSchemaOps(
                          s -> mutateSchema(c, ident, () -> s.dropSchema(ident, cascade))),
                  NonEmptySchemaException.class,
                  RuntimeException.class);

          // For managed schema, we don't need to drop the schema from the store again.
          boolean isManagedSchema = isManagedEntity(catalogIdent, Capability.Scope.SCHEMA);
          if (isManagedSchema) {
            if (droppedFromCatalog) {
              secretManager.deleteSecretsFromProperties(schemaProperties);
            }
            return droppedFromCatalog;
          }

          // A non-cascading drop preserves a missing registration because the source schema
          // may have been renamed. An explicit cascading drop also removes stale metadata.
          boolean droppedFromStore = false;
          if (droppedFromCatalog || cascade) {
            try {
              droppedFromStore = store.delete(ident, SCHEMA, true);
            } catch (NoSuchEntityException e) {
              LOG.warn("The schema to be dropped does not exist in the store: {}", ident, e);
            } catch (OptimisticLockException e) {
              throw e;
            } catch (Exception e) {
              throw new RuntimeException(e);
            }
          }

          // Deleting an orphaned ancestor would also delete the missing schema's protected objects.
          if (droppedFromCatalog || !hasProtectedObjects) {
            SchemaEntityCleaner.deleteOrphanedSchemaEntities(
                store,
                ident,
                false,
                schemaIdent ->
                    doWithCatalog(
                        catalogIdent,
                        c -> c.doWithSchemaOps(s -> s.schemaExists(schemaIdent)),
                        RuntimeException.class));
          }
          if (droppedFromCatalog || droppedFromStore) {
            secretManager.deleteSecretsFromProperties(schemaProperties);
          }
          return droppedFromCatalog || droppedFromStore;
        });
  }

  private boolean hasGravitinoOnlyObjects(NameIdentifier ident) {
    Namespace schemaNs =
        Namespace.of(ident.namespace().level(0), ident.namespace().level(1), ident.name());
    try {
      // External catalogs cannot see functions or Semantic Models, including unpublished drafts.
      return !store.list(schemaNs, FunctionEntity.class, FUNCTION).isEmpty()
          || !store.listSemanticModelIdentifiers(schemaNs).isEmpty();
    } catch (NoSuchEntityException e) {
      return false;
    } catch (IOException e) {
      throw new RuntimeException(
          "Failed to list functions or Semantic Models under schema " + ident, e);
    }
  }

  /**
   * Builds properties to persist on {@link SchemaEntity} after alter, matching catalog alter: start
   * from existing entity properties and apply set/remove changes so write-through secret URNs are
   * preserved when the underlying catalog omits them.
   */
  private static Map<String, String> propertiesForSchemaEntityAlter(
      SchemaEntity existing, SchemaChange[] changes) {
    Map<String, String> newProps =
        existing.properties() == null ? new HashMap<>() : new HashMap<>(existing.properties());
    for (SchemaChange change : changes) {
      if (change instanceof SchemaChange.SetProperty) {
        SchemaChange.SetProperty setProperty = (SchemaChange.SetProperty) change;
        newProps.put(setProperty.getProperty(), setProperty.getValue());
      } else if (change instanceof SchemaChange.RemoveProperty) {
        newProps.remove(((SchemaChange.RemoveProperty) change).getProperty());
      }
    }
    return newProps;
  }

  private Schema loadAndImportSchema(NameIdentifier ident, AuditInfo importAudit)
      throws NoSuchSchemaException {
    // Load the schema and check if this schema is already imported.
    EntityCombinedSchema schema =
        TreeLockUtils.doWithTreeLock(ident, LockType.READ, () -> internalLoadSchema(ident));

    if (!schema.imported()) {
      try {
        schema =
            TreeLockUtils.doWithTreeLock(
                NameIdentifier.of(ident.namespace().levels()),
                LockType.WRITE,
                () -> importSchemaFromCatalog(ident, importAudit));
      } catch (EntityAlreadyExistsException e) {
        // A create-only import can conflict with a concurrent import or an identity registered
        // under another catalog. Reload to verify the winning registration's identity.
        EntityCombinedSchema reloaded =
            TreeLockUtils.doWithTreeLock(ident, LockType.READ, () -> internalLoadSchema(ident));
        if (!reloaded.imported()) {
          throw retainedExternalIdentifierConflictException(ident, SCHEMA);
        }
        LOG.debug("Reusing schema {} after a concurrent import", ident);
        schema = reloaded;
      }
    }

    SchemaEntity entity =
        fillMissingCreationAudit(
            schema.schemaEntity(),
            SchemaEntity.class,
            schema.schema().auditInfo(),
            importAudit,
            (current, audit) ->
                SchemaEntity.builder()
                    .withId(current.id())
                    .withName(current.name())
                    .withNamespace(current.namespace())
                    .withComment(current.comment())
                    .withProperties(current.properties())
                    .withAuditInfo(audit)
                    .build());
    return EntityCombinedSchema.of(schema.schema(), entity)
        .withHiddenProperties(schema.hiddenProperties())
        .withImported(schema.imported() && (schema.schemaEntity() == null || entity != null));
  }

  private EntityCombinedSchema importSchemaFromCatalog(
      NameIdentifier identifier, AuditInfo importAudit) {
    EntityCombinedSchema schema = internalLoadSchema(identifier);
    if (schema.imported()) {
      return schema;
    }

    StringIdentifier stringId = null;
    try {
      stringId = schema.stringIdentifier();
    } catch (IllegalArgumentException ie) {
      LOG.warn(FormattedErrorMessages.STRING_ID_PARSE_ERROR, ie.getMessage());
    }

    long uid;
    if (stringId != null) {
      uid = stringId.id();
    } else {
      // If the entity doesn't exist, we import the entity from the external system.
      uid = idGenerator.nextId();
    }

    SchemaEntity previousEntity = null;
    if (stringId != null) {
      try {
        for (SchemaEntity existing :
            store.list(identifier.namespace(), SchemaEntity.class, SCHEMA)) {
          if (existing.id() == uid) {
            if (existing.nameIdentifier().equals(identifier)) {
              previousEntity = existing;
              break;
            }
            try {
              doWithCatalog(
                  getCatalogIdentifier(existing.nameIdentifier()),
                  c -> c.doWithSchemaOps(ops -> ops.loadSchema(existing.nameIdentifier())),
                  NoSuchSchemaException.class);
            } catch (NoSuchSchemaException e) {
              // Preserve a genuine external rename only after confirming the old object is gone.
              previousEntity = existing;
              break;
            }
            throw new SchemaAlreadyExistsException(
                "Schema %s carries the identifier of existing schema %s; refusing to move its metadata",
                identifier, existing.nameIdentifier());
          }
        }
      } catch (IOException e) {
        throw new RuntimeException(
            "Failed to verify schema identifier ownership for " + identifier, e);
      }
    }

    AuditInfo audit =
        AuditInfo.builder()
            .withCreator(schema.auditInfo().creator())
            .withCreateTime(schema.auditInfo().createTime())
            .withLastModifier(schema.auditInfo().lastModifier())
            .withLastModifiedTime(schema.auditInfo().lastModifiedTime())
            .build();
    if (audit.creator() == null) {
      audit = audit.merge(importAudit, false /* overwrite */);
    }

    // Persist source properties, not the masked client view, so a recovered registration retains
    // secret URNs. The EntityCombinedSchema returned to the caller still applies masking.
    Map<String, String> sourceProperties =
        SecretPropertyUtils.copyEntityProperties(schema.schema().properties());
    for (Map.Entry<String, String> property : sourceProperties.entrySet()) {
      String value = property.getValue();
      if (value != null && value.startsWith(SecretConstants.URN_PREFIX)) {
        SecretUrn urn = SecretUrn.parse(value);
        if (urn.identifierSegments().size() == 3
            && !SecretPropertyUtils.isWriteThroughForEntity(
                property.getKey(), value, "schema", uid)) {
          throw new IllegalArgumentException(
              String.format(
                  "Cannot import schema %s: write-through secret for property %s is not owned by "
                      + "this schema identifier and property. Remove the copied reference or "
                      + "restore the matching source identity before importing.",
                  identifier, property.getKey()));
        }
      }
    }
    SchemaEntity schemaEntity =
        SchemaEntity.builder()
            .withId(uid)
            .withName(identifier.name())
            .withNamespace(identifier.namespace())
            .withProperties(sourceProperties)
            .withAuditInfo(audit)
            .build();
    try {
      if (previousEntity == null) {
        // An untrusted source marker must never overwrite an entity in another namespace.
        store.put(schemaEntity, false);
      } else {
        store.update(
            previousEntity.nameIdentifier(),
            SchemaEntity.class,
            SCHEMA,
            existing -> {
              if (!existing.id().equals(schemaEntity.id())) {
                throw new OptimisticLockException("Schema identifier changed during import");
              }
              return schemaEntity;
            });
      }
    } catch (EntityAlreadyExistsException e) {
      throw e;
    } catch (OptimisticLockException e) {
      // A conflict with a concurrent writer, such as a lock wait timeout; the load can be retried.
      throw e;
    } catch (Exception e) {
      LOG.error(FormattedErrorMessages.STORE_OP_FAILURE, "put", identifier, e);
      throw new RuntimeException("Failed to import schema entity to the store", e);
    }
    return EntityCombinedSchema.of(schema.schema(), schemaEntity)
        .withHiddenProperties(schema.hiddenProperties())
        .withImported(true);
  }

  private EntityCombinedSchema internalLoadSchema(NameIdentifier ident) {
    NameIdentifier catalogIdentifier = getCatalogIdentifier(ident);
    Schema schema =
        doWithCatalog(
            catalogIdentifier,
            c -> c.doWithSchemaOps(s -> s.loadSchema(ident)),
            NoSuchSchemaException.class);

    // If the Schema is maintained by the entity store, we don't have to import.
    boolean isManagedSchema = isManagedEntity(catalogIdentifier, Capability.Scope.SCHEMA);
    if (isManagedSchema) {
      return EntityCombinedSchema.of(schema)
          .withHiddenProperties(
              getMaskAndOmitKeys(
                  catalogIdentifier,
                  HasPropertyMetadata::schemaPropertiesMetadata,
                  schema.properties()))
          // The meta of managed schema is stored by Gravitino, we don't need to import it.
          .withImported(true /* imported */);
    }

    StringIdentifier stringId = getStringIdFromProperties(schema.properties());
    // Case 1: The schema is not created by Gravitino or the external system does not support
    // storing string identifiers.
    if (stringId == null) {
      SchemaEntity schemaEntity = getEntity(ident, SCHEMA, SchemaEntity.class);
      if (schemaEntity == null) {
        return EntityCombinedSchema.of(schema)
            .withHiddenProperties(
                getMaskAndOmitKeys(
                    catalogIdentifier,
                    HasPropertyMetadata::schemaPropertiesMetadata,
                    schema.properties()))
            .withImported(false);
      }

      return EntityCombinedSchema.of(schema, schemaEntity)
          .withHiddenProperties(
              getMaskAndOmitKeys(
                  catalogIdentifier,
                  HasPropertyMetadata::schemaPropertiesMetadata,
                  schema.properties()))
          // For some catalogs like PG, the identifier information is not stored in the schema's
          // metadata, we need to check if this schema is existed in the store, if so we don't
          // need to import.
          .withImported(true);
    }

    SchemaEntity schemaEntity =
        operateOnEntity(
            ident,
            identifier -> store.get(identifier, SCHEMA, SchemaEntity.class),
            "GET",
            stringId.id());

    return EntityCombinedSchema.of(schema, schemaEntity)
        .withHiddenProperties(
            getMaskAndOmitKeys(
                catalogIdentifier,
                HasPropertyMetadata::schemaPropertiesMetadata,
                schema.properties()))
        .withImported(schemaEntity != null);
  }
}
