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
package org.apache.gravitino.metalake;

import static org.apache.gravitino.Metalake.PROPERTY_IN_USE;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import java.io.Closeable;
import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import org.apache.gravitino.Entity.EntityType;
import org.apache.gravitino.EntityAlreadyExistsException;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetalakeChange;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.catalog.CatalogDispatcher;
import org.apache.gravitino.catalog.CatalogManager;
import org.apache.gravitino.catalog.FilesetDropScope;
import org.apache.gravitino.connector.HiddenPropertyMaskUtils;
import org.apache.gravitino.exceptions.AlreadyExistsException;
import org.apache.gravitino.exceptions.MetalakeAlreadyExistsException;
import org.apache.gravitino.exceptions.MetalakeInUseException;
import org.apache.gravitino.exceptions.MetalakeNotInUseException;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.exceptions.NoSuchMetalakeException;
import org.apache.gravitino.exceptions.NonEmptyEntityException;
import org.apache.gravitino.exceptions.NonEmptyMetalakeException;
import org.apache.gravitino.lock.LockType;
import org.apache.gravitino.lock.TreeLockUtils;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.BaseMetalake;
import org.apache.gravitino.meta.CatalogEntity;
import org.apache.gravitino.meta.SchemaVersion;
import org.apache.gravitino.storage.IdGenerator;
import org.apache.gravitino.utils.Executable;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.PrincipalUtils;
import org.apache.gravitino.utils.RenameUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Manages Metalakes within the Apache Gravitino system. */
public class MetalakeManager implements MetalakeDispatcher, Closeable {

  private static final String METALAKE_DOES_NOT_EXIST_MSG = "Metalake %s does not exist";

  private static final Logger LOG = LoggerFactory.getLogger(MetalakeManager.class);

  private final EntityStore store;

  private final IdGenerator idGenerator;

  private final CatalogDispatcher catalogDispatcher;

  @Override
  public void close() {
    // do nothing
  }

  /**
   * Constructs a MetalakeManager instance.
   *
   * @param store The EntityStore to use for managing Metalakes.
   * @param idGenerator The IdGenerator to use for generating Metalake identifiers.
   */
  public MetalakeManager(EntityStore store, IdGenerator idGenerator) {
    this(store, idGenerator, null);
  }

  /**
   * Constructs a MetalakeManager instance.
   *
   * @param store The EntityStore to use for managing Metalakes.
   * @param idGenerator The IdGenerator to use for generating Metalake identifiers.
   * @param catalogManager Used on force-drop to drop child catalogs via {@link
   *     CatalogManager#dropCatalog} (schema/fileset secrets cleaned on that path, including {@code
   *     FilesetCatalogOperations.dropSchema}); may be null in tests that do not exercise force-drop
   *     with catalogs.
   */
  public MetalakeManager(
      EntityStore store, IdGenerator idGenerator, CatalogManager catalogManager) {
    this(store, idGenerator, (CatalogDispatcher) catalogManager);
  }

  /**
   * Creates a manager that drops child catalogs through the supplied dispatch chain.
   *
   * @param store entity store
   * @param idGenerator metalake identifier generator
   * @param catalogDispatcher catalog dispatcher used before deleting the parent
   */
  public MetalakeManager(
      EntityStore store, IdGenerator idGenerator, CatalogDispatcher catalogDispatcher) {
    this.store = store;
    this.idGenerator = idGenerator;
    this.catalogDispatcher = catalogDispatcher;

    // preload all metalakes and put them into cache, this is useful when user load schema/table
    // directly without list/get metalake first.
    BaseMetalake[] baseMetalakes = listMetalakes();
    for (BaseMetalake baseMetalake : baseMetalakes) {
      loadMetalake(baseMetalake.nameIdentifier());
    }
  }

  /**
   * Check whether the metalake is available
   *
   * @param ident The identifier of the Metalake to check.
   * @param store The EntityStore to use for managing Metalakes.
   * @throws NoSuchMetalakeException If the Metalake with the given identifier does not exist.
   * @throws MetalakeNotInUseException If the Metalake is not in use.
   */
  public static void checkMetalake(NameIdentifier ident, EntityStore store)
      throws NoSuchMetalakeException, MetalakeNotInUseException {
    boolean metalakeInUse = metalakeInUse(store, ident);
    if (!metalakeInUse) {
      throw new MetalakeNotInUseException(
          "Metalake %s is not in use, please enable it first", ident);
    }
  }

  /**
   * Return true if the metalake is in used, false otherwise.
   *
   * @param store The EntityStore to use for managing Metalakes.
   * @param ident The identifier of the Metalake to check.
   * @return True if the metalake is in use, false otherwise.
   * @throws NoSuchMetalakeException If the Metalake with the given identifier does not exist.
   */
  public static boolean metalakeInUse(EntityStore store, NameIdentifier ident)
      throws NoSuchMetalakeException {
    try {
      BaseMetalake metalake = store.get(ident, EntityType.METALAKE, BaseMetalake.class);
      return (boolean)
          metalake.propertiesMetadata().getOrDefault(metalake.properties(), PROPERTY_IN_USE);
    } catch (NoSuchEntityException e) {
      LOG.warn("Metalake {} does not exist", ident, e);
      throw new NoSuchMetalakeException(METALAKE_DOES_NOT_EXIST_MSG, ident);

    } catch (IOException e) {
      LOG.error("Failed to do store operation", e);
      throw new RuntimeException(e);
    }
  }

  public static void checkMetalakeInUse(String metalake) {
    checkMetalake(
        NameIdentifierUtil.ofMetalake(metalake), GravitinoEnv.getInstance().entityStore());
  }

  /**
   * Lists all in-use Metalakes.
   *
   * @param entityStore The EntityStore to use for managing Metalakes.
   * @return A list of names of in-use Metalakes.
   * @throws RuntimeException If listing in-use Metalakes encounters storage issues.
   */
  public static List<String> listInUseMetalakes(EntityStore entityStore) {
    try {
      List<BaseMetalake> metalakes =
          TreeLockUtils.doWithRootTreeLock(
              LockType.READ,
              () -> entityStore.list(Namespace.empty(), BaseMetalake.class, EntityType.METALAKE));
      return metalakes.stream()
          .filter(
              m -> (boolean) m.propertiesMetadata().getOrDefault(m.properties(), PROPERTY_IN_USE))
          .map(BaseMetalake::name)
          .collect(Collectors.toList());
    } catch (IOException e) {
      throw new RuntimeException("Failed to list in-use metalakes", e);
    }
  }

  /**
   * Lists all available Metalakes.
   *
   * @return An array of Metalake instances representing the available Metalakes.
   * @throws RuntimeException If listing Metalakes encounters storage issues.
   */
  @Override
  public BaseMetalake[] listMetalakes() {
    try {
      List<BaseMetalake> metalakes =
          TreeLockUtils.doWithRootTreeLock(
              LockType.READ,
              () -> store.list(Namespace.empty(), BaseMetalake.class, EntityType.METALAKE));

      return metalakes.stream()
          .map(this::newMetalakeWithResolvedProperties)
          .toArray(BaseMetalake[]::new);
    } catch (IOException ioe) {
      LOG.error("Listing Metalakes failed due to storage issues.", ioe);
      throw new RuntimeException(ioe);
    }
  }

  /**
   * Loads a Metalake.
   *
   * @param ident The identifier of the Metalake to load.
   * @return The loaded Metalake instance.
   * @throws NoSuchMetalakeException If the Metalake with the given identifier does not exist.
   * @throws RuntimeException If loading the Metalake encounters storage issues.
   */
  @Override
  public BaseMetalake loadMetalake(NameIdentifier ident) throws NoSuchMetalakeException {
    return TreeLockUtils.doWithTreeLock(
        ident,
        LockType.READ,
        () -> {
          try {
            BaseMetalake baseMetalake = store.get(ident, EntityType.METALAKE, BaseMetalake.class);
            return newMetalakeWithResolvedProperties(baseMetalake);
          } catch (NoSuchEntityException e) {
            LOG.warn("Metalake {} does not exist", ident, e);
            throw new NoSuchMetalakeException(METALAKE_DOES_NOT_EXIST_MSG, ident);
          } catch (IOException ioe) {
            LOG.error("Loading Metalake {} failed due to storage issues", ident, ioe);
            throw new RuntimeException(ioe);
          }
        });
  }

  private BaseMetalake newMetalakeWithResolvedProperties(BaseMetalake metalakeEntity) {
    Map<String, String> newProps =
        metalakeEntity.properties() == null
            ? new HashMap<>()
            : HiddenPropertyMaskUtils.maskHiddenProperties(
                metalakeEntity.properties(), metalakeEntity.propertiesMetadata());
    newProps.putIfAbsent(
        PROPERTY_IN_USE,
        metalakeEntity.propertiesMetadata().getDefaultValue(PROPERTY_IN_USE).toString());

    return BaseMetalake.builder()
        .withId(metalakeEntity.id())
        .withName(metalakeEntity.name())
        .withComment(metalakeEntity.comment())
        .withProperties(newProps)
        .withVersion(metalakeEntity.getVersion())
        .withAuditInfo(metalakeEntity.auditInfo())
        .build();
  }

  /**
   * Creates a new Metalake.
   *
   * @param ident The identifier of the new Metalake.
   * @param comment A comment or description for the Metalake.
   * @param properties Additional properties for the Metalake.
   * @return The created Metalake instance.
   * @throws MetalakeAlreadyExistsException If a Metalake with the same identifier already exists.
   * @throws RuntimeException If creating the Metalake encounters storage issues.
   */
  @Override
  public BaseMetalake createMetalake(
      NameIdentifier ident, String comment, Map<String, String> properties)
      throws MetalakeAlreadyExistsException {
    long uid = idGenerator.nextId();

    BaseMetalake metalake =
        BaseMetalake.builder()
            .withId(uid)
            .withName(ident.name())
            .withComment(comment)
            .withProperties(properties)
            .withVersion(SchemaVersion.V_0_1)
            .withAuditInfo(
                AuditInfo.builder()
                    .withCreator(PrincipalUtils.getCurrentPrincipal().getName())
                    .withCreateTime(Instant.now())
                    .build())
            .build();

    return TreeLockUtils.doWithRootTreeLock(
        LockType.WRITE,
        () -> {
          try {
            store.put(metalake, false /* overwritten */);
            return metalake;
          } catch (EntityAlreadyExistsException | AlreadyExistsException e) {
            LOG.warn("Metalake {} already exists", ident, e);
            throw new MetalakeAlreadyExistsException("Metalake %s already exists", ident);
          } catch (IOException ioe) {
            LOG.error("Loading Metalake {} failed due to storage issues", ident, ioe);
            throw new RuntimeException(ioe);
          }
        });
  }

  /**
   * Alters a Metalake by applying specified changes.
   *
   * @param ident The identifier of the Metalake to be altered.
   * @param changes The array of MetalakeChange objects representing the changes to apply.
   * @return The altered Metalake instance after applying the changes.
   * @throws NoSuchMetalakeException If the Metalake with the given identifier does not exist.
   * @throws MetalakeAlreadyExistsException If the new name is already used by another metalake.
   * @throws IllegalArgumentException If the provided changes are invalid.
   * @throws RuntimeException If altering the Metalake encounters storage issues.
   */
  @Override
  public BaseMetalake alterMetalake(NameIdentifier ident, MetalakeChange... changes)
      throws NoSuchMetalakeException, MetalakeAlreadyExistsException, IllegalArgumentException {
    Executable<BaseMetalake, RuntimeException> exceptionExecutable =
        () -> {
          try {
            if (!metalakeInUse(store, ident)) {
              throw new MetalakeNotInUseException(
                  "Metalake %s is not in use, please enable it first", ident);
            }

            return store.update(
                ident,
                BaseMetalake.class,
                EntityType.METALAKE,
                metalake -> {
                  BaseMetalake.Builder builder = newMetalakeBuilder(metalake);
                  Map<String, String> newProps =
                      metalake.properties() == null
                          ? Maps.newHashMap()
                          : Maps.newHashMap(metalake.properties());
                  builder = updateEntity(builder, newProps, changes);

                  return builder.build();
                });
          } catch (NoSuchEntityException ne) {
            LOG.warn("Metalake {} does not exist", ident, ne);
            throw new NoSuchMetalakeException(METALAKE_DOES_NOT_EXIST_MSG, ident);

          } catch (IllegalArgumentException iae) {
            LOG.warn("Altering Metalake {} failed due to invalid changes", ident, iae);
            throw iae;

          } catch (EntityAlreadyExistsException e) {
            String newName =
                RenameUtils.getLastRenameName(
                    ident.name(),
                    changes,
                    MetalakeChange.RenameMetalake.class,
                    MetalakeChange.RenameMetalake::getNewName);
            throw new MetalakeAlreadyExistsException(e, "Metalake %s already exists", newName);

          } catch (IOException ioe) {
            LOG.error("Loading Metalake {} failed due to storage issues", ident, ioe);
            throw new RuntimeException(ioe);
          }
        };

    boolean containsRenameMetalake =
        Arrays.stream(changes).anyMatch(c -> c instanceof MetalakeChange.RenameMetalake);
    if (containsRenameMetalake) {
      return TreeLockUtils.doWithRootTreeLock(LockType.WRITE, exceptionExecutable);
    }

    return TreeLockUtils.doWithTreeLock(ident, LockType.WRITE, exceptionExecutable);
  }

  @Override
  public boolean dropMetalake(NameIdentifier ident, boolean force)
      throws NonEmptyEntityException, MetalakeInUseException {
    // Mirror CatalogManager.dropCatalog → ops.dropSchema: force-drop children through the real
    // drop path so FilesetCatalogOperations / CatalogManager clean write-through secrets (and
    // managed storage). Do this before the metalake root lock to avoid nesting tree locks.
    boolean temporarilyEnabled = false;
    if (force) {
      // Every fileset of the metalake is dropped, so none of them blocks the drop.
      try (FilesetDropScope ignored = FilesetDropScope.enter(ident)) {
        temporarilyEnabled = dropCatalogsUnderMetalake(ident);
      }
    }

    try {
      return TreeLockUtils.doWithRootTreeLock(
          LockType.WRITE,
          () -> {
            try {
              boolean inUse = metalakeInUse(store, ident);
              if (inUse && !force) {
                throw new MetalakeInUseException(
                    "Metalake %s is in use, please disable it first or use force option", ident);
              }

              List<CatalogEntity> catalogEntities =
                  store.list(Namespace.of(ident.name()), CatalogEntity.class, EntityType.CATALOG);
              if (!catalogEntities.isEmpty() && (!force || catalogDispatcher != null)) {
                throw nonEmptyMetalake(ident, force);
              }

              // After dispatching child drops, require an empty metalake under the store's row
              // lock. A concurrent catalog must never be cascade-deleted behind the hooks.
              return store.delete(ident, EntityType.METALAKE, force && catalogDispatcher == null);
            } catch (NonEmptyEntityException e) {
              NonEmptyMetalakeException failure = nonEmptyMetalake(ident, force);
              failure.initCause(e);
              throw failure;
            } catch (NoSuchMetalakeException | NoSuchEntityException e) {
              // Another server may have completed the drop after the initial existence check.
              // Dropping an already-removed metalake remains an idempotent false result.
              return false;

            } catch (IOException e) {
              throw new RuntimeException(e);
            }
          });
    } catch (RuntimeException e) {
      // Phase 1 briefly re-enabled a user-disabled metalake to clean up its catalogs. If the
      // metalake delete above then fails, the metalake still exists, so restore its disabled
      // state rather than leaving the user's disable silently undone.
      restoreDisabledState(ident, temporarilyEnabled);
      throw e;
    }
  }

  private static NonEmptyMetalakeException nonEmptyMetalake(NameIdentifier ident, boolean force) {
    return new NonEmptyMetalakeException(
        force
            ? "Metalake %s still has catalogs after cleanup, retry the force drop"
            : "Metalake %s has catalogs, please drop them first or use force option",
        ident);
  }

  private static int catalogDropOrder(CatalogEntity catalog) {
    if (!"hive".equals(catalog.getProvider())) {
      return 2;
    }
    return CatalogManager.publishesWarehouses(catalog) ? 1 : 0;
  }

  /**
   * Force-drop child catalogs via {@link CatalogDispatcher#dropCatalog} so schema/fileset secrets
   * are cleaned on the same path as a normal catalog force-drop ({@code ops.dropSchema} →
   * FilesetCatalogOperations, then catalog secrets in CatalogManager).
   *
   * <p>Callers typically {@code disableMetalake} before force-drop. {@link
   * CatalogManager#dropCatalog} requires catalog {@code metalake-in-use=true}, so a disabled
   * metalake is briefly re-enabled for child cleanup. If the cleanup fails it is re-disabled here
   * (best effort); if the cleanup succeeds this returns whether the metalake was temporarily
   * enabled, so {@code dropMetalake} can re-disable it should the metalake delete then fail. Either
   * way a user-disabled metalake does not stay enabled after a failed force drop.
   *
   * @param metalakeIdent the metalake whose child catalogs are force-dropped
   * @return {@code true} if this temporarily enabled a user-disabled metalake, so the caller must
   *     restore the disabled state if the subsequent metalake delete fails
   */
  private boolean dropCatalogsUnderMetalake(NameIdentifier metalakeIdent) {
    if (catalogDispatcher == null) {
      return false;
    }
    // True once this call has flipped the metalake to in-use. Set under the metalake write lock
    // right after the store update (before the non-atomic catalog-status update), so a failure in
    // either the enable itself or the later drops re-disables a metalake this operation enabled,
    // while a concurrent enable leaves it false so we never re-disable one we did not enable.
    AtomicBoolean weEnabled = new AtomicBoolean(false);
    try {
      try {
        enableMetalakeIfDisabled(metalakeIdent, weEnabled);
        List<CatalogEntity> catalogs =
            new ArrayList<>(
                store.list(
                    Namespace.of(metalakeIdent.name()), CatalogEntity.class, EntityType.CATALOG));
        // Keep potential HDFS publishers available until their Hive consumers have been dropped.
        catalogs.sort(Comparator.comparingInt(MetalakeManager::catalogDropOrder));
        for (CatalogEntity catalog : catalogs) {
          catalogDispatcher.dropCatalog(
              NameIdentifier.of(metalakeIdent.name(), catalog.name()), true /* force */);
        }
        // Report whether we enabled the metalake so the caller can re-disable it if the metalake
        // delete that follows fails.
        return weEnabled.get();
      } catch (NoSuchMetalakeException e) {
        // Metalake is already gone; dropMetalake will return false. Nothing to restore.
        throw e;
      } catch (IOException | RuntimeException e) {
        restoreDisabledState(metalakeIdent, weEnabled.get());
        throw e;
      }
    } catch (NoSuchMetalakeException e) {
      // Metalake is already gone; dropMetalake will return false.
      return false;
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * Best effort: undo a temporary enable this force drop performed, so a failed force drop keeps a
   * user-disabled metalake disabled. Only re-disables when {@code weEnabled} is true, i.e. this
   * operation is the one that enabled the metalake, so it never overwrites a concurrent user's
   * enable.
   */
  private void restoreDisabledState(NameIdentifier metalakeIdent, boolean weEnabled) {
    if (!weEnabled) {
      return;
    }
    try {
      disableMetalake(metalakeIdent);
    } catch (Exception restoreFailure) {
      LOG.warn(
          "Failed to restore the disabled state of metalake {} after a failed force drop; "
              + "the metalake may remain enabled",
          metalakeIdent,
          restoreFailure);
    }
  }

  @Override
  public void enableMetalake(NameIdentifier ident) throws NoSuchMetalakeException {
    enableMetalakeIfDisabled(ident, new AtomicBoolean());
  }

  /**
   * Enables the metalake only if it is currently disabled, deciding and writing atomically under
   * the metalake write lock.
   *
   * <p>{@code enabledByUs} is set to true the moment this call flips the metalake to in-use, before
   * the non-atomic catalog-status update. A force-drop caller reads it to decide whether it must
   * re-disable the metalake on failure: keying that on this flag (rather than a prior {@code
   * metalakeInUse} read) means a concurrent enable cannot make the caller claim, and later undo, an
   * enable it did not perform, and a failure partway through the enable still leaves the caller
   * able to re-disable.
   *
   * @param ident the metalake to enable
   * @param enabledByUs set to true iff this call performed the disabled to in-use flip
   */
  private void enableMetalakeIfDisabled(NameIdentifier ident, AtomicBoolean enabledByUs)
      throws NoSuchMetalakeException {
    TreeLockUtils.doWithTreeLock(
        ident,
        LockType.WRITE,
        () -> {
          try {
            boolean inUse = metalakeInUse(store, ident);
            if (inUse) {
              return null;
            }

            store.update(
                ident,
                BaseMetalake.class,
                EntityType.METALAKE,
                metalake -> {
                  BaseMetalake.Builder builder = newMetalakeBuilder(metalake);

                  Map<String, String> newProps =
                      metalake.properties() == null
                          ? Maps.newHashMap()
                          : Maps.newHashMap(metalake.properties());
                  newProps.put(PROPERTY_IN_USE, "true");
                  builder.withProperties(newProps);

                  return builder.build();
                });
            enabledByUs.set(true);

            // The only problem is that we can't make sure we can change all catalog properties
            // in a transaction. If any catalog property update fails, the metalake is already
            // enabled but catalog properties remain inconsistent.
            updateMetalakeInUseStatusInCatalog(ident, true);
            return null;
          } catch (IOException e) {
            throw new RuntimeException(e);
          }
        });
  }

  @Override
  public void disableMetalake(NameIdentifier ident) throws NoSuchMetalakeException {
    TreeLockUtils.doWithTreeLock(
        ident,
        LockType.WRITE,
        () -> {
          try {
            boolean inUse = metalakeInUse(store, ident);
            if (!inUse) {
              return null;
            }

            store.update(
                ident,
                BaseMetalake.class,
                EntityType.METALAKE,
                metalake -> {
                  BaseMetalake.Builder builder = newMetalakeBuilder(metalake);

                  Map<String, String> newProps =
                      metalake.properties() == null
                          ? Maps.newHashMap()
                          : Maps.newHashMap(metalake.properties());
                  newProps.put(PROPERTY_IN_USE, "false");
                  builder.withProperties(newProps);

                  return builder.build();
                });

            // The only problem is that we can't make sure we can change all catalog properties
            // in a transaction, if any of them fails, the metalake is already enabled and the value
            // in catalog is inconsistent.
            updateMetalakeInUseStatusInCatalog(ident, false);
            return null;
          } catch (IOException e) {
            throw new RuntimeException(e);
          }
        });
  }

  private BaseMetalake.Builder newMetalakeBuilder(BaseMetalake metalake) {
    BaseMetalake.Builder builder =
        BaseMetalake.builder()
            .withId(metalake.id())
            .withName(metalake.name())
            .withComment(metalake.comment())
            .withProperties(metalake.properties())
            .withVersion(metalake.getVersion());

    AuditInfo newInfo =
        AuditInfo.builder()
            .withCreator(metalake.auditInfo().creator())
            .withCreateTime(metalake.auditInfo().createTime())
            .withLastModifier(PrincipalUtils.getCurrentUserName())
            .withLastModifiedTime(Instant.now())
            .build();
    return builder.withAuditInfo(newInfo);
  }

  /**
   * Updates an entity with the provided changes.
   *
   * @param builder The builder for the entity.
   * @param newProps The new properties to apply.
   * @param changes The changes to apply.
   * @return The updated entity builder.
   * @throws IllegalArgumentException If an unknown MetalakeChange is encountered.
   */
  private BaseMetalake.Builder updateEntity(
      BaseMetalake.Builder builder, Map<String, String> newProps, MetalakeChange... changes) {
    for (MetalakeChange change : changes) {
      if (change instanceof MetalakeChange.RenameMetalake) {
        MetalakeChange.RenameMetalake rename = (MetalakeChange.RenameMetalake) change;
        builder.withName(rename.getNewName());

      } else if (change instanceof MetalakeChange.UpdateMetalakeComment) {
        MetalakeChange.UpdateMetalakeComment comment =
            (MetalakeChange.UpdateMetalakeComment) change;
        builder.withComment(comment.getNewComment());

      } else if (change instanceof MetalakeChange.SetProperty) {
        MetalakeChange.SetProperty setProperty = (MetalakeChange.SetProperty) change;
        newProps.put(setProperty.getProperty(), setProperty.getValue());

      } else if (change instanceof MetalakeChange.RemoveProperty) {
        MetalakeChange.RemoveProperty removeProperty = (MetalakeChange.RemoveProperty) change;
        newProps.remove(removeProperty.getProperty());

      } else {
        throw new IllegalArgumentException("Unknown metalake change type: " + change);
      }
    }

    return builder.withProperties(newProps);
  }

  private void updateMetalakeInUseStatusInCatalog(NameIdentifier ident, boolean value)
      throws IOException {
    List<NameIdentifier> failedCatalogs = Lists.newArrayList();
    store
        .list(Namespace.of(ident.name()), CatalogEntity.class, EntityType.CATALOG)
        .forEach(
            catalogEntity -> {
              try {
                // update the properties metalake-in-use in catalog to true
                GravitinoEnv.getInstance()
                    .catalogManager()
                    .setMetalakeInUseStatus(catalogEntity.nameIdentifier(), value);
                LOG.info(
                    "Enabled or disable metalake-in-use property for catalog {} success",
                    catalogEntity.nameIdentifier());
              } catch (Exception e) {
                // Only log the error and continue to update other catalogs
                LOG.error(
                    "Failed to enable or disable metalake-in-use property for catalog {}",
                    catalogEntity.nameIdentifier(),
                    e);
                failedCatalogs.add(catalogEntity.nameIdentifier());
              }
            });

    if (!failedCatalogs.isEmpty()) {
      LOG.error(
          "Total failed catalogs when update properties: {}",
          failedCatalogs.stream().map(NameIdentifier::toString).collect(Collectors.joining(", ")));
      throw new RuntimeException("Failed to update in use status of the following catalogs.");
    }
  }
}
