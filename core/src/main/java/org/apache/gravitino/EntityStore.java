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
package org.apache.gravitino;

import java.io.Closeable;
import java.io.IOException;
import java.lang.reflect.Array;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import javax.annotation.Nullable;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.gravitino.Entity.EntityType;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.exceptions.OptimisticLockException;
import org.apache.gravitino.meta.CatalogEntity;
import org.apache.gravitino.meta.FilesetLocation;
import org.apache.gravitino.meta.SchemaEntity;
import org.apache.gravitino.meta.SemanticModelEntity;
import org.apache.gravitino.meta.TableEntity;
import org.apache.gravitino.semantic.SemanticModelMetric;
import org.apache.gravitino.semantic.SemanticModelRevision;
import org.apache.gravitino.semantic.SemanticModelRevisionSelector;
import org.apache.gravitino.utils.Executable;
import org.apache.gravitino.utils.StorageLocationPath;

public interface EntityStore extends Closeable {

  /**
   * Resolves the stable ID of a Semantic Model identity, whether or not it has an active revision.
   *
   * <p>The default reads the model through {@link #get}. A store whose {@code get} returns only the
   * active revision and that supports deferred publication must override this method, so that a
   * model with only drafts still resolves.
   *
   * @param ident The Semantic Model identifier.
   * @return The stable Semantic Model ID.
   * @throws NoSuchEntityException If the Semantic Model or its namespace does not exist.
   * @throws IOException If the lookup fails.
   */
  default long getSemanticModelId(NameIdentifier ident) throws IOException {
    return get(ident, EntityType.SEMANTIC_MODEL, SemanticModelEntity.class).id();
  }

  /** Loads a retained Semantic Model snapshot or the latest saved revision. */
  default SemanticModelEntity loadSemanticModelRevision(
      NameIdentifier ident, SemanticModelRevisionSelector selector) throws IOException {
    throw new UnsupportedOperationException("Loading Semantic Model revisions is not supported");
  }

  /** Lists retained Semantic Model revision metadata newest first. */
  default SemanticModelRevision[] listSemanticModelRevisions(NameIdentifier ident)
      throws IOException {
    throw new UnsupportedOperationException("Listing Semantic Model revisions is not supported");
  }

  /** Publishes the latest Semantic Model revision. */
  default SemanticModelEntity publishSemanticModelRevision(
      NameIdentifier ident, int revision, String principal) throws IOException {
    throw new UnsupportedOperationException("Publishing Semantic Model revisions is not supported");
  }

  /** Lists model identities for governance, irrespective of publication state. */
  default List<NameIdentifier> listSemanticModelIdentifiers(Namespace namespace)
      throws IOException {
    return list(namespace, SemanticModelEntity.class, EntityType.SEMANTIC_MODEL).stream()
        .map(SemanticModelEntity::nameIdentifier)
        .toList();
  }

  /** Applies a Semantic Model update with an optional revision precondition. */
  default SemanticModelEntity updateSemanticModel(
      NameIdentifier ident,
      @Nullable Integer expectedRevision,
      boolean rename,
      Function<SemanticModelEntity, SemanticModelEntity> updater)
      throws IOException {
    return update(ident, SemanticModelEntity.class, EntityType.SEMANTIC_MODEL, updater);
  }

  /**
   * Reads metric identifiers in a schema without loading complete Semantic Models.
   *
   * @param namespace The full schema namespace.
   * @return Metric identifiers from one consistent statement or read snapshot.
   * @throws NoSuchEntityException If the schema does not exist.
   * @throws IOException If the read fails.
   * @throws UnsupportedOperationException If metric discovery is not supported.
   */
  default List<NameIdentifier> listSemanticModelMetrics(Namespace namespace) throws IOException {
    throw new UnsupportedOperationException("Metric listing is not supported");
  }

  /**
   * Reads complete metrics in a schema without loading unrelated definition fields.
   *
   * @param namespace The full schema namespace.
   * @return Decoded metrics from one consistent statement or read snapshot, without authorization
   *     filtering.
   * @throws NoSuchEntityException If the schema does not exist.
   * @throws IOException If the read fails.
   * @throws UnsupportedOperationException If metric discovery is not supported.
   */
  default List<SemanticModelMetric> listSemanticModelMetricInfos(Namespace namespace)
      throws IOException {
    throw new UnsupportedOperationException("Metric info listing is not supported");
  }

  /**
   * Initialize the entity store.
   *
   * <p>Note. This method will be called after the EntityStore object is created, and before any
   * other methods are called.
   *
   * @param config the configuration for the entity store
   * @throws RuntimeException if the initialization fails
   */
  void initialize(Config config) throws RuntimeException;

  /**
   * Lists all recorded descendant schemas of a schema, excluding the schema itself.
   *
   * @param identifier The schema identifier using the configured logical separator.
   * @return The descendant schemas in logical form.
   * @throws IOException If the schemas cannot be read.
   * @throws NoSuchEntityException If the schema does not exist.
   * @throws UnsupportedOperationException If descendant schema listing is not supported.
   */
  default List<SchemaEntity> listDescendantSchemas(NameIdentifier identifier) throws IOException {
    throw new UnsupportedOperationException("This store cannot list descendant schemas");
  }

  /**
   * List all the entities with the specified {@link org.apache.gravitino.Namespace}, and
   * deserialize them into the specified {@link Entity} object.
   *
   * <p>Note. Depends on the isolation levels provided by the underlying storage, the returned list
   * may not be consistent.
   *
   * @param <E> class of the entity
   * @param namespace the namespace of the entities
   * @param type the detailed type of the entity
   * @param entityType the general type of the entity
   * @return the list of entities
   * @throws IOException if the list operation fails
   */
  default <E extends Entity & HasIdentifier> List<E> list(
      Namespace namespace, Class<E> type, EntityType entityType) throws IOException {
    return list(namespace, type, entityType, true /* allFields */);
  }

  /**
   * List all the entities with the specified {@link org.apache.gravitino.Namespace}, and
   * deserialize them into the specified {@link Entity} object.
   *
   * <p>Note. Depends on the isolation levels provided by the underlying storage, the returned list
   * may not be consistent.
   *
   * @param <E> class of the entity
   * @param namespace the namespace of the entities
   * @param type the detailed type of the entity
   * @param entityType the general type of the entity
   * @param allFields Some fields may have a relatively high acquisition cost, EntityStore provides
   *     an optional setting to avoid fetching these high-cost fields to improve the performance. If
   *     true, the method will fetch all the fields, Otherwise, the method will fetch all the fields
   *     except for high-cost fields.
   * @return the list of entities
   * @throws IOException if the list operation fails
   */
  default <E extends Entity & HasIdentifier> List<E> list(
      Namespace namespace, Class<E> type, EntityType entityType, boolean allFields)
      throws IOException {
    throw new UnsupportedOperationException("Don't support to skip fields");
  }

  /**
   * Check if the entity with the specified {@link org.apache.gravitino.NameIdentifier} exists.
   *
   * @param ident the name identifier of the entity
   * @param entityType the general type of the entity,
   * @return true if the entity exists, false otherwise
   * @throws IOException if the check operation fails
   */
  boolean exists(NameIdentifier ident, EntityType entityType) throws IOException;

  /**
   * Returns one page of the storage locations of the current fileset versions in a metalake, read
   * from the underlying storage.
   *
   * @param metalake the metalake name
   * @param catalog the catalog to restrict to, or {@code null} for the whole metalake
   * @param schema the schema of that catalog to restrict to, or {@code null}
   * @param afterRowId only locations with a greater row ID are returned
   * @param limit the maximum number of locations
   * @return the locations in ascending row ID order
   * @throws IOException if the read fails
   * @throws UnsupportedOperationException if this store cannot list fileset locations
   */
  default List<FilesetLocation> listFilesetLocations(
      String metalake,
      @Nullable String catalog,
      @Nullable String schema,
      long afterRowId,
      int limit)
      throws IOException {
    throw new UnsupportedOperationException("This store cannot list fileset locations");
  }

  /**
   * Returns the fileset storage locations in a metalake that may overlap one of the given paths.
   * The result contains every overlapping location and possibly others.
   *
   * @param metalake the metalake name
   * @param paths the paths to look for
   * @return the candidate locations
   * @throws IOException if the read fails
   * @throws UnsupportedOperationException if this store cannot list fileset locations
   */
  default List<FilesetLocation> listFilesetLocationsByPath(
      String metalake, List<StorageLocationPath> paths) throws IOException {
    throw new UnsupportedOperationException("This store cannot list fileset locations");
  }

  /**
   * Returns the greatest row ID of any stored fileset location, so that a later {@link
   * #listFilesetLocations} can read only the locations stored after this call.
   *
   * @return the greatest row ID, or 0 if no location is stored
   * @throws IOException if the read fails
   * @throws UnsupportedOperationException if this store cannot list fileset locations
   */
  default long getMaxFilesetLocationRowId() throws IOException {
    throw new UnsupportedOperationException("This store cannot list fileset locations");
  }

  /**
   * Runs work in one transaction that holds the write lock of a metalake. Calls of this method for
   * the same metalake run one after another, so a check and the write that depends on it can not
   * interleave with another pair. Store calls made by the work on the same thread join the
   * transaction, which is rolled back if the work fails.
   *
   * <p>While the work runs, other writes that lock the metalake wait, so the work should be short.
   * Avoid calls to external systems in it. A caller that can not, for example because an update in
   * the work also writes secrets, makes the other writers wait for those calls too.
   *
   * @param <R> the type of the result
   * @param metalake the name of the metalake
   * @param work the work to run
   * @return the result of the work
   * @throws NoSuchEntityException if the metalake does not exist
   * @throws IOException if the work or the transaction fails
   * @throws UnsupportedOperationException if this store cannot lock a metalake
   */
  default <R> R executeWithMetalakeLock(String metalake, Executable<R, IOException> work)
      throws IOException {
    throw new UnsupportedOperationException("This store cannot lock a metalake");
  }

  /**
   * Store the entity into the underlying storage. If the entity already exists, it will overwrite
   * the existing entity.
   *
   * @param e the entity to store
   * @param <E> the type of the entity
   * @throws IOException if the store operation fails
   */
  default <E extends Entity & HasIdentifier> void put(E e) throws IOException {
    put(e, false);
  }

  /**
   * Store the entity into the underlying storage. According to the {@code overwritten} flag, it
   * will overwrite the existing entity or throw an {@link EntityAlreadyExistsException}.
   *
   * <p>Relational schema storage also rejects conflicting active identities when overwriting: a
   * different ID at the same name, or an active ID owned by another catalog, requires explicit
   * reconciliation. Overwrite does not authorize cascading deletion of the previous schema.
   *
   * <p>Note. The implementation should be transactional, and should be able to handle concurrent
   * store of entities.
   *
   * @param e the entity to store
   * @param overwritten whether to overwrite the existing entity
   * @param <E> the type of the entity
   * @throws IOException if the store operation fails
   * @throws EntityAlreadyExistsException if the entity already exists and the overwritten flag is
   *     set to false, or relational schema storage detects conflicting active identities
   */
  <E extends Entity & HasIdentifier> void put(E e, boolean overwritten)
      throws IOException, EntityAlreadyExistsException;

  /**
   * Update the entity into the underlying storage.
   *
   * <p>Note: the {@link org.apache.gravitino.NameIdentifier} of the updated entity may be changed.
   * Based on the design of the storage key, the implementation may have two implementations.
   *
   * <p>1) if the storage key is name relevant, it needs to delete the old entity and store the new
   * entity with the new key. 2) or if the storage key is name irrelevant, it can just store the new
   * entity with the current key.
   *
   * <p>Note: the whole update operation should be in one transaction.
   *
   * @param ident the name identifier of the entity
   * @param type the detailed type of the entity
   * @param updater the updater function to update the entity
   * @param <E> the class of the entity
   * @param entityType the general type of the entity
   * @return E the updated entity
   * @throws IOException if the store operation fails
   * @throws NoSuchEntityException if the entity does not exist
   * @throws EntityAlreadyExistsException if the updated entity already existed.
   */
  <E extends Entity & HasIdentifier> E update(
      NameIdentifier ident, Class<E> type, EntityType entityType, Function<E, E> updater)
      throws IOException, NoSuchEntityException, EntityAlreadyExistsException;

  /**
   * Get the entity from the underlying storage.
   *
   * <p>Note. The implementation should be thread-safe, and should be able to handle concurrent
   * retrieve of entities.
   *
   * @param ident the unique identifier of the entity
   * @param entityType the general type of the entity
   * @param e the entity class instance
   * @param <E> the class of entity
   * @return the entity retrieved from the underlying storage
   * @throws NoSuchEntityException if the entity does not exist
   * @throws IOException if the retrieve operation fails
   */
  <E extends Entity & HasIdentifier> E get(NameIdentifier ident, EntityType entityType, Class<E> e)
      throws NoSuchEntityException, IOException;

  /**
   * Batch get the entity from the underlying storage.
   *
   * @param idents the unique identifier of the entity
   * @param entityType the general type of the entity
   * @param clazz the entity class instance
   * @param <E> the class of entity
   * @return the entity retrieved from the underlying storage
   * @throws NoSuchEntityException if the entity does not exist
   */
  <E extends Entity & HasIdentifier> List<E> batchGet(
      List<NameIdentifier> idents, EntityType entityType, Class<E> clazz);

  /**
   * Batch get the entity from the underlying storage.
   *
   * @param idents the unique identifier of the entity
   * @param entityType the general type of the entity
   * @param clazz the entity class instance
   * @param <E> the class of entity
   * @return the entity retrieved from the underlying storage
   * @throws NoSuchEntityException if the entity does not exist
   */
  default <E extends Entity & HasIdentifier> E[] batchGet(
      NameIdentifier[] idents, EntityType entityType, Class<E> clazz) {
    return batchGet(Arrays.asList(idents), entityType, clazz)
        .toArray(size -> (E[]) Array.newInstance(clazz, size));
  }

  /**
   * Delete the entity from the underlying storage by the specified {@link
   * org.apache.gravitino.NameIdentifier}.
   *
   * @param ident the name identifier of the entity
   * @param entityType the type of the entity to be deleted
   * @return true if the entity exists and is deleted successfully, false otherwise
   * @throws IOException if the delete operation fails
   */
  default boolean delete(NameIdentifier ident, EntityType entityType) throws IOException {
    return delete(ident, entityType, false);
  }

  /**
   * Delete the entity from the underlying storage by the specified {@link
   * org.apache.gravitino.NameIdentifier}.
   *
   * @param ident the name identifier of the entity
   * @param entityType the type of the entity to be deleted
   * @param cascade support cascade delete or not
   * @return true if the entity exists and is deleted successfully, false otherwise
   * @throws IOException if the delete operation fails
   */
  boolean delete(NameIdentifier ident, EntityType entityType, boolean cascade) throws IOException;

  /**
   * Reads the current registration and column bindings, bypassing any local entity cache.
   *
   * @param ident the table identifier
   * @return the current registration
   * @throws NoSuchEntityException if the table is not registered
   * @throws IOException if the read fails
   */
  default TableEntity getTableForReconciliation(NameIdentifier ident) throws IOException {
    return get(ident, EntityType.TABLE, TableEntity.class);
  }

  /**
   * Deletes a table and its dependents only if the current registration matches. The check must be
   * atomic with the delete, including when another server reuses the name.
   *
   * @param ident the table identifier
   * @param matches condition checked against the registration being deleted
   * @return true if the expected registration was deleted, or false if it is missing or does not
   *     match
   * @throws IOException if the delete fails
   * @throws UnsupportedOperationException if conditional deletion is unavailable
   */
  default boolean deleteTableIfMatches(NameIdentifier ident, Predicate<TableEntity> matches)
      throws IOException {
    throw new UnsupportedOperationException("Conditional table deletion is not supported");
  }

  /**
   * Runs warehouse policy changes under a barrier shared with catalog cleanup. Stores that do not
   * support shared cleanup retain their existing callback behavior. Stores implementing
   * deleteCatalogWithCleanup must exclude publication for the duration of that cleanup.
   *
   * @param catalog catalog whose warehouse may be used
   * @param change synchronous authorization callback, including location lookup
   * @param <T> result type
   * @return the callback result
   * @throws OptimisticLockException if the catalog changed before the callback could run
   */
  default <T> T withWarehouseChange(CatalogEntity catalog, Supplier<T> change) {
    return change.get();
  }

  /**
   * Serializes a Hive default schema mutation with shared catalog cleanup. Callers already hold the
   * local schema or catalog tree lock. Stores supporting cleanup must exclude it until the mutation
   * returns.
   *
   * @param catalog catalog whose default schema is changing
   * @param mutation synchronous connector operation
   * @param <T> result type
   * @return the connector result
   * @throws OptimisticLockException if the catalog changed before the mutation could run
   */
  default <T> T withWarehouseSchemaChange(CatalogEntity catalog, Supplier<T> mutation) {
    return mutation.get();
  }

  /**
   * Drops a catalog after checking that no publisher appeared in its metalake. Stores supporting
   * concurrent warehouse publication must validate the snapshot atomically with deletion.
   *
   * @param ident catalog to delete
   * @param local catalogs observed in the target metalake
   * @param cleanup catalog plugin callback after validation
   * @return true when the catalog was deleted
   * @throws IOException on a storage failure
   */
  default boolean deleteCatalogIfUnchanged(
      NameIdentifier ident, List<CatalogEntity> local, Runnable cleanup) throws IOException {
    cleanup.run();
    return delete(ident, EntityType.CATALOG, true);
  }

  /**
   * Validates and locks the catalog snapshot before cleaning up a shared resource. An exception
   * from cleanup must abort deletion. External changes may need to be retried.
   *
   * @param ident catalog to delete
   * @param snapshot all catalogs observed across metalakes before cleanup
   * @param cleanup idempotent operation based on the snapshot
   * @return true when the catalog was deleted
   * @throws IOException on a storage failure
   */
  default boolean deleteCatalogWithCleanup(
      NameIdentifier ident, List<CatalogEntity> snapshot, Runnable cleanup) throws IOException {
    throw new UnsupportedOperationException("Store cannot coordinate shared catalog cleanup");
  }

  /**
   * The only post-delete action an implementation that cannot run it before commit accepts.
   *
   * <p>Compared by reference, so a caller that supplies its own action reaches an implementation
   * that honors the contract or gets told that this one cannot.
   */
  Consumer<? extends Entity> NO_POST_DELETE_ACTION = ignored -> {};

  /**
   * Returns the shared no-op post-delete action.
   *
   * @param <E> the entity type
   * @return an action that does nothing
   */
  @SuppressWarnings("unchecked")
  static <E extends Entity & HasIdentifier> Consumer<E> noPostDeleteAction() {
    return (Consumer<E>) NO_POST_DELETE_ACTION;
  }

  /**
   * Deletes an entity and returns the snapshot chosen by the delete operation.
   *
   * <p>The default implementation is intended for stores that serialize operations through {@link
   * #executeInTransaction(Executable)}. Stores that can read and delete with one native
   * compare-and-set should override this method so the returned snapshot is exactly the one that
   * was deleted.
   *
   * @param ident the name identifier of the entity
   * @param entityType the type of the entity
   * @param clazz the concrete entity class
   * @param <E> the entity type
   * @return the deleted entity, or empty when it did not exist
   * @throws IOException if the delete operation fails
   */
  default <E extends Entity & HasIdentifier> Optional<E> deleteAndGet(
      NameIdentifier ident, EntityType entityType, Class<E> clazz) throws IOException {
    return deleteAndGet(ident, entityType, clazz, noPostDeleteAction());
  }

  /**
   * Deletes an entity, runs an action against the deleted snapshot, and returns that snapshot.
   *
   * <p>A transactional store should run the action after its delete has won but before committing.
   * This lets callers couple non-database cleanup to the metadata transaction: an action failure
   * can still roll the metadata delete back.
   *
   * @param ident the name identifier of the entity
   * @param entityType the type of the entity
   * @param clazz the concrete entity class
   * @param postDeleteAction the action to run after deletion but before commit when supported
   * @param <E> the entity type
   * @return the deleted entity, or empty when it did not exist
   * @throws IOException if the delete operation fails
   */
  default <E extends Entity & HasIdentifier> Optional<E> deleteAndGet(
      NameIdentifier ident, EntityType entityType, Class<E> clazz, Consumer<E> postDeleteAction)
      throws IOException {
    if (postDeleteAction != NO_POST_DELETE_ACTION) {
      // This implementation can only run the action once the delete is committed, which is the
      // opposite of what the contract promises. Refusing is better than silently leaving the
      // caller with a committed delete and a failed cleanup.
      throw new UnsupportedOperationException(
          "This store cannot run a post-delete action while the delete can still be rolled back");
    }

    try {
      E entity = get(ident, entityType, clazz);
      if (!delete(ident, entityType)) {
        return Optional.empty();
      }
      postDeleteAction.accept(entity);
      return Optional.of(entity);
    } catch (NoSuchEntityException e) {
      return Optional.empty();
    }
  }

  /**
   * Deletes a schema and optionally its functions, then runs an action before committing.
   *
   * <p>Any remaining children, including filesets, prevent deletion. Function cleanup and the
   * schema deletion must roll back together if the action or the remaining-child check fails.
   *
   * @param ident the schema identifier
   * @param cascadeFunctions whether to delete functions in the same metadata transaction
   * @param postDeleteAction the action to run against the deleted snapshot before commit
   * @return the deleted schema, or empty when it did not exist
   * @throws IOException if the delete operation fails
   * @throws UnsupportedOperationException if the store cannot honor this transaction boundary
   */
  default Optional<SchemaEntity> deleteSchemaAndGet(
      NameIdentifier ident, boolean cascadeFunctions, Consumer<SchemaEntity> postDeleteAction)
      throws IOException {
    throw new UnsupportedOperationException(
        "This store cannot delete a schema with a pre-commit action");
  }

  /**
   * Batch delete entities from the underlying storage by the specified list of {@link
   * org.apache.gravitino.NameIdentifier} and {@link EntityType}.
   *
   * @param entitiesToDelete the list of pairs of name identifiers and entity types to be deleted
   * @param cascade if true, cascade delete the entities, otherwise just delete the entities
   * @return the number of entities deleted
   * @throws IOException if the batch delete operation fails
   */
  int batchDelete(List<Pair<NameIdentifier, EntityType>> entitiesToDelete, boolean cascade)
      throws IOException;

  /**
   * Batch put entities into the underlying storage.
   *
   * @param entities the list of entities to be stored
   * @param overwritten if true, overwrite the existing entities, otherwise throw an
   * @param <E> the type of the entities
   * @throws IOException if the batch put operation fails
   * @throws EntityAlreadyExistsException if the entity already exists and the overwritten flag is
   *     false
   */
  <E extends Entity & HasIdentifier> void batchPut(List<E> entities, boolean overwritten)
      throws IOException, EntityAlreadyExistsException;

  /**
   * Execute the specified {@link Executable} in a transaction.
   *
   * @param executable the executable to run
   * @param <R> the type of the return value
   * @param <E> the type of the exception
   * @return the return value of the executable
   * @throws IOException if the execution fails
   * @throws E if the execution fails
   */
  <R, E extends Exception> R executeInTransaction(Executable<R, E> executable)
      throws E, IOException;

  /**
   * Get the extra relation operations that are supported by the entity store.
   *
   * @return the relation operations that are supported by the entity store
   * @throws UnsupportedOperationException if the extra operations are not supported
   */
  default SupportsRelationOperations relationOperations() {
    throw new UnsupportedOperationException("relation operations are not supported");
  }

  /**
   * Get the domain operations that are supported by the entity store.
   *
   * @return the domain operations that are supported by the entity store
   * @throws UnsupportedOperationException if the domain operations are not supported
   */
  default SupportsDomainOperations domainOperations() {
    throw new UnsupportedOperationException("domain operations are not supported");
  }
}
