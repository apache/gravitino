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
package org.apache.gravitino.catalog.lakehouse.generic;

import static org.apache.gravitino.Entity.EntityType.TABLE;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.collect.Maps;
import java.io.Closeable;
import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.Schema;
import org.apache.gravitino.SchemaChange;
import org.apache.gravitino.StringIdentifier;
import org.apache.gravitino.catalog.ManagedSchemaOperations;
import org.apache.gravitino.catalog.ManagedTableOperations;
import org.apache.gravitino.catalog.lakehouse.lance.LanceTableOperations;
import org.apache.gravitino.connector.CatalogInfo;
import org.apache.gravitino.connector.CatalogOperations;
import org.apache.gravitino.connector.HasPropertyMetadata;
import org.apache.gravitino.connector.SupportsSchemas;
import org.apache.gravitino.exceptions.NoSuchCatalogException;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.exceptions.NonEmptyEntityException;
import org.apache.gravitino.exceptions.NonEmptySchemaException;
import org.apache.gravitino.exceptions.SchemaAlreadyExistsException;
import org.apache.gravitino.exceptions.TableAlreadyExistsException;
import org.apache.gravitino.lance.common.utils.LancePropertiesUtils;
import org.apache.gravitino.meta.SchemaEntity;
import org.apache.gravitino.meta.TableEntity;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.TableCatalog;
import org.apache.gravitino.rel.TableChange;
import org.apache.gravitino.rel.expressions.distributions.Distribution;
import org.apache.gravitino.rel.expressions.sorts.SortOrder;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.indexes.Index;
import org.apache.gravitino.storage.IdGenerator;
import org.apache.gravitino.utils.ExceptionMessages;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Operations for interacting with a generic lakehouse catalog in Apache Gravitino. */
public class GenericCatalogOperations implements CatalogOperations, SupportsSchemas, TableCatalog {

  private static final Logger LOG = LoggerFactory.getLogger(GenericCatalogOperations.class);

  private final ManagedSchemaOperations schemaOps;

  private final Map<String, LakehouseTableDelegator> tableDelegators;

  private final Map<String, ManagedTableOperations> tableOpsCache = new ConcurrentHashMap<>();

  private volatile LocationProvider locationProvider;

  private volatile Map<String, String> catalogProperties = Map.of();

  private final Cache<NameIdentifier, String> tableFormatCache;

  private final EntityStore store;

  private final IdGenerator idGenerator;

  public GenericCatalogOperations() {
    this(GravitinoEnv.getInstance().entityStore(), GravitinoEnv.getInstance().idGenerator());
  }

  @VisibleForTesting
  GenericCatalogOperations(EntityStore store, IdGenerator idGenerator) {
    this.store = store;
    this.idGenerator = idGenerator;

    this.schemaOps =
        new ManagedSchemaOperations() {
          @Override
          protected EntityStore store() {
            return store;
          }
        };

    this.tableFormatCache = CacheBuilder.newBuilder().maximumSize(1000).build();

    // Register all table delegators for different table formats; table operations are created
    // lazily on first access.
    Map<String, LakehouseTableDelegator> delegators =
        LakehouseTableDelegatorFactory.tableDelegators();
    if (delegators.isEmpty()) {
      throw new IllegalArgumentException("No table delegators found, this is unexpected.");
    }
    this.tableDelegators = Collections.unmodifiableMap(delegators);
  }

  @Override
  public void initialize(
      Map<String, String> conf, CatalogInfo info, HasPropertyMetadata propertiesMetadata)
      throws RuntimeException {
    // A defensive copy that tolerates null values, for the same reason as
    // TableLocationContext.Builder#withTableProperties: nothing upstream rejects a catalog
    // property whose value is null, and ImmutableMap.copyOf would turn one into a
    // NullPointerException. Here it would fail the creation of the whole catalog rather than a
    // single request.
    this.catalogProperties =
        conf == null ? Map.of() : Collections.unmodifiableMap(Maps.newHashMap(conf));

    // getOrDefault returns decode(null) rather than the default when the key is present with a
    // null value, and the decoder of a string property is the identity, so an explicitly null
    // `location-provider` arrives here as null. Falling back to the built-in provider is
    // the same answer as leaving the property out, which is what a null value means; failing the
    // whole catalog with "must not be blank" would contradict the null tolerance just above.
    String providerName =
        StringUtils.defaultIfBlank(
            (String)
                propertiesMetadata
                    .catalogPropertiesMetadata()
                    .getOrDefault(conf, GenericCatalogPropertiesMetadata.LOCATION_PROVIDER),
            DefaultLocationProvider.NAME);
    this.locationProvider = LocationProviderFactory.create(providerName);
  }

  @Override
  public void close() {
    tableFormatCache.cleanUp();
    for (ManagedTableOperations ops : tableOpsCache.values()) {
      if (ops instanceof Closeable closeable) {
        try {
          closeable.close();
        } catch (Exception e) {
          LOG.warn("Failed to close table operations: {}", ops, e);
        }
      }
    }
    tableOpsCache.clear();
  }

  @VisibleForTesting
  Map<String, ManagedTableOperations> instantiatedTableOps() {
    return Collections.unmodifiableMap(tableOpsCache);
  }

  @Override
  public void testConnection(NameIdentifier catalogIdent) {
    throw new UnsupportedOperationException(
        "Generic catalogs do not define a catalog-level connection probe");
  }

  @Override
  public NameIdentifier[] listSchemas(Namespace namespace) throws NoSuchCatalogException {
    return schemaOps.listSchemas(namespace);
  }

  /**
   * Creates a schema, asking the {@link LocationProvider} for its location first.
   *
   * <p>A provider that throws fails the creation, and a location it returns that is not blank is
   * stored as the schema's {@code location}. The provider is consulted before the schema is stored,
   * so a schema that already exists is rejected by the schema operations after it was asked, unless
   * the provider rejects it first.
   *
   * @param ident the identifier of the schema to create
   * @param comment the comment of the schema
   * @param properties the properties of the schema
   * @return the created schema
   * @throws NoSuchCatalogException if the catalog does not exist
   * @throws SchemaAlreadyExistsException if the schema already exists
   */
  @Override
  public Schema createSchema(NameIdentifier ident, String comment, Map<String, String> properties)
      throws NoSuchCatalogException, SchemaAlreadyExistsException {
    String location =
        locationProvider.provisionSchemaLocation(schemaLocationContext(ident, properties));
    Map<String, String> schemaProperties = properties;
    if (StringUtils.isNotBlank(location)) {
      schemaProperties = properties == null ? Maps.newHashMap() : Maps.newHashMap(properties);
      schemaProperties.put(Schema.PROPERTY_LOCATION, location);
    }
    return schemaOps.createSchema(ident, comment, schemaProperties);
  }

  @Override
  public Schema loadSchema(NameIdentifier ident) throws NoSuchSchemaException {
    return schemaOps.loadSchema(ident);
  }

  @Override
  public Schema alterSchema(NameIdentifier ident, SchemaChange... changes)
      throws NoSuchSchemaException {
    return schemaOps.alterSchema(ident, changes);
  }

  /**
   * Drops a schema, dropping every table it contains first when cascade is set.
   *
   * <p>The cascaded tables go through {@link #dropTable(NameIdentifier)} rather than straight to
   * the table operations, so that the location of each of them is unprovisioned and its cached
   * format invalidated. A table failing to drop aborts the cascade: the tables handled so far are
   * gone, the remaining ones and the schema itself are untouched, and the call can safely be
   * retried. A {@link LocationProvider} failing to unprovision a location does not abort it,
   * because the table it belongs to is already gone.
   *
   * <p>The provider is asked to unprovision the schema location once the schema itself is removed,
   * on every drop that removes it, including a cascade that left an external table's data in place.
   * A provider failing to unprovision is logged at WARN rather than propagated, for the same reason
   * as for a table: the schema is already gone.
   *
   * <p>The schema is removed only if it is still the one that was read before the cascade, compared
   * by ID inside the metadata delete. If another request dropped it and created a schema of the
   * same name in the meantime, the replacement is left in place, the provider is not notified, and
   * false is returned, as for a schema that no longer exists. With cascade, whatever else the
   * schema still holds, such as functions or semantic models, is removed in the same metadata
   * transaction; without it, anything left in the schema fails the drop.
   *
   * @param ident the identifier of the schema to drop
   * @param cascade whether to drop the tables contained in the schema
   * @return true if the schema was dropped, false if it did not exist
   * @throws NonEmptySchemaException if the schema contains tables and cascade is not set
   */
  @Override
  public boolean dropSchema(NameIdentifier ident, boolean cascade) throws NonEmptySchemaException {
    Namespace tableNs =
        Namespace.of(ident.namespace().level(0), ident.namespace().level(1), ident.name());
    NameIdentifier[] tableIdents;
    try {
      tableIdents = listTables(tableNs);
    } catch (NoSuchSchemaException e) {
      // If schema does not exist, return false.
      return false;
    }

    if (!cascade && tableIdents.length > 0) {
      throw new NonEmptySchemaException(
          "Schema %s is not empty, cannot drop it without cascade", ident);
    }

    Schema schema;
    try {
      schema = loadSchema(ident);
    } catch (NoSuchSchemaException e) {
      // Dropped by another request after its tables were listed.
      return false;
    }
    // Built before anything is removed, so that a schema whose context cannot be built fails the
    // request while it is still there.
    SchemaLocationContext context = schemaLocationContext(ident, schema.properties());

    // Drop all tables under the schema first if cascade is true. This goes through the same path
    // as the catalog level dropTable, so that the location of each table is unprovisioned and its
    // cached format invalidated. The schema is resolved once for the whole cascade rather than
    // once per table: every table here has the same parent.
    for (NameIdentifier tableIdent : tableIdents) {
      dropOrPurgeTable(tableIdent, false /* purge */, schema);
    }

    // Runs before the delete commits, so throwing rolls it back.
    Consumer<SchemaEntity> checkSameSchema =
        snapshot -> {
          if (snapshot.id() != context.schemaId()) {
            throw new SchemaReplacedException(snapshot.id());
          }
        };
    Optional<SchemaEntity> deleted;
    try {
      deleted =
          cascade
              ? store.deleteSchemaCascadeAndGet(ident, checkSameSchema)
              : store.deleteSchemaAndGet(ident, false /* cascadeFunctions */, checkSameSchema);
    } catch (SchemaReplacedException e) {
      LOG.info(
          "Schema {} (id {}) was dropped and replaced by schema id {} before this drop removed it, "
              + "so the replacement is left in place.",
          ident,
          context.schemaId(),
          e.replacementId);
      return false;
    } catch (NonEmptyEntityException e) {
      throw new NonEmptySchemaException(e, "Schema %s is not empty", ident);
    } catch (IOException e) {
      throw new RuntimeException("Failed to delete schema " + ident, e);
    }

    if (deleted.isEmpty()) {
      return false;
    }
    unprovisionSchemaLocation(context);
    return true;
  }

  @Override
  public NameIdentifier[] listTables(Namespace namespace) throws NoSuchSchemaException {
    // We get the table operations from any cached table ops, since listing tables is not
    // format-specific.
    String defaultFormat = tableDelegators.keySet().iterator().next();
    ManagedTableOperations tableOps = getOrCreateTableOps(defaultFormat);
    return tableOps.listTables(namespace);
  }

  @Override
  public Table loadTable(NameIdentifier ident) throws NoSuchTableException {
    Table loadedTable = tableOps(ident).loadTable(ident);

    Optional<String> tableFormat =
        Optional.ofNullable(
                loadedTable.properties().getOrDefault(Table.PROPERTY_TABLE_FORMAT, null))
            .map(s -> s.toLowerCase(Locale.ROOT));
    tableFormat.ifPresent(s -> tableFormatCache.put(ident, s));

    return loadedTable;
  }

  @Override
  public Table createTable(
      NameIdentifier ident,
      Column[] columns,
      String comment,
      Map<String, String> properties,
      Transform[] partitions,
      Distribution distribution,
      SortOrder[] sortOrders,
      Index[] indexes)
      throws NoSuchSchemaException, TableAlreadyExistsException {
    Schema schema = loadSchema(NameIdentifier.of(ident.namespace().levels()));

    String format = properties.getOrDefault(Table.PROPERTY_TABLE_FORMAT, null);
    Preconditions.checkArgument(
        format != null, "Table format must be specified in table properties");
    format = format.toLowerCase(Locale.ROOT);

    // Get the table operations for the specified table format.
    ManagedTableOperations tableOps = configureTableOps(getOrCreateTableOps(format));

    // The provider is consulted only once the request is known to be one this catalog can serve.
    // A provider that allocates real storage has no compensating callback, so every check that can
    // be made before asking it for a location is one reservation it does not have to reclaim.
    //
    // It is consulted even when the request carries its own `location`. The catalog used to skip
    // it there, which read as respect for the caller's choice but left the provider unable to see,
    // let alone refuse, a path outside the policy it exists to enforce -- the very bypass this SPI
    // is meant to close. The supplied value is visible as the `location` entry of the context's
    // table properties, and the built-in provider returns it verbatim as its first branch, so a
    // catalog on the built-in provider is unaffected. What an allocating provider does with it is
    // the provider's decision: honour it, rewrite it, or reject the creation.
    properties = LancePropertiesUtils.normalizeTableProperties(properties);
    String tableLocation = provisionTableLocation(ident, properties, schema);

    Map<String, String> newProperties = Maps.newHashMap(properties);
    newProperties.put(Table.PROPERTY_LOCATION, tableLocation);
    newProperties.put(Table.PROPERTY_TABLE_FORMAT, format);

    Table createdTable =
        tableOps.createTable(
            ident, columns, comment, newProperties, partitions, distribution, sortOrders, indexes);
    // Cache the table format for future use.
    tableFormatCache.put(ident, format);
    return createdTable;
  }

  @Override
  public Table alterTable(NameIdentifier ident, TableChange... changes)
      throws NoSuchTableException, IllegalArgumentException {
    Table alteredTable = tableOps(ident).alterTable(ident, changes);

    boolean isRenameChange =
        Arrays.stream(changes).anyMatch(c -> c instanceof TableChange.RenameTable);
    if (isRenameChange) {
      tableFormatCache.invalidate(ident);
    }

    return alteredTable;
  }

  @Override
  public boolean purgeTable(NameIdentifier ident) {
    return dropOrPurgeTable(ident, true /* purge */);
  }

  @Override
  public boolean dropTable(NameIdentifier ident) throws UnsupportedOperationException {
    return dropOrPurgeTable(ident, false /* purge */);
  }

  /**
   * Returns the cache mapping a table to its format, so that tests can assert it is kept in step
   * with the tables that exist.
   *
   * @return the table format cache
   */
  @VisibleForTesting
  Cache<NameIdentifier, String> tableFormatCache() {
    return tableFormatCache;
  }

  /**
   * Drops or purges a table, and hands its location back to the {@link LocationProvider}
   * afterwards.
   *
   * <p>The table properties are read before the removal, because they carry the location the
   * provider has to hand back, and the unprovisioning itself happens after the removal so that a
   * provider never reclaims the storage of a table that is still there. A provider failing to
   * unprovision is logged at WARN rather than propagated: the table is already gone at that point,
   * so failing the request would report a drop that did in fact happen as unsuccessful and invite a
   * retry that cannot undo anything.
   *
   * @param ident the identifier of the table to drop
   * @param purge whether to purge the table instead of dropping it
   * @return true if the table was dropped, false if it did not exist
   */
  private boolean dropOrPurgeTable(NameIdentifier ident, boolean purge) {
    return dropOrPurgeTable(
        ident, purge, loadSchema(NameIdentifier.of(ident.namespace().levels())));
  }

  /**
   * Drops or purges a table, resolving its parent schema through the given supplier.
   *
   * <p>The schema is passed in rather than loaded here so that a cascading schema drop, where every
   * table shares one parent, loads it once instead of once per table. It stays eager: the context
   * is built in full before the table is removed, so that a store read failing fails the request
   * while the table is still there, rather than from inside a callback where it could only be
   * reported as a provider failure it is not.
   *
   * @param ident the identifier of the table to drop
   * @param purge whether to purge the table instead of dropping it
   * @param schema the table's parent schema
   * @return true if the table was dropped, false if it did not exist
   */
  private boolean dropOrPurgeTable(NameIdentifier ident, boolean purge, Schema schema) {
    Map<String, String> tableProperties;
    try {
      tableProperties = store.get(ident, TABLE, TableEntity.class).properties();
    } catch (NoSuchEntityException e) {
      return false;
    } catch (IOException e) {
      throw new RuntimeException(
          String.format("Failed to load table %s before dropping it", ident), e);
    }

    // Built entirely before the drop, so that a store read failing here fails the request while
    // the table is still there, rather than after it is gone where it could only be reported as a
    // provider failure it is not.
    TableLocationContext context =
        TableLocationContext.builder()
            .withTableIdentifier(ident)
            .withTableProperties(tableProperties)
            .withSchema(schema)
            .withCatalogProperties(catalogProperties)
            .build();

    // The properties just read are handed on rather than left to be read again: resolving the
    // table format is a second store read for the very same entity whenever the format cache is
    // cold, which for a drop it usually is.
    ManagedTableOperations tableOps = tableOps(ident, tableProperties);
    boolean dropped;
    try {
      dropped = purge ? tableOps.purgeTable(ident) : tableOps.dropTable(ident);
    } catch (RuntimeException e) {
      // A format that fails partway through a removal may already have deleted the metadata --
      // LanceTableOperations removes the entity first and deletes the dataset second, and wraps a
      // failure of the second step. The table can be gone with its location still allocated, and
      // the caller sees only the format's exception, so the location is named here or nowhere. It
      // is not unprovisioned: the format may equally have failed before touching storage, and
      // handing back a location that still has data under it is the unrecoverable direction, the
      // same reasoning as limitation (2) on a failed creation.
      LOG.warn(
          "Table format failed to {} table {}. If the metadata was already removed, its location "
              + "'{}' is not handed back to location provider '{}' and may be leaked.",
          purge ? "purge" : "drop",
          ident,
          context.tableProperties().get(Table.PROPERTY_LOCATION),
          locationProvider.name(),
          e);
      throw e;
    } finally {
      // In a finally because a format that threw may still have removed the metadata, and a cache
      // entry for a table that no longer exists is a stale format for whatever is created next
      // under the same name.
      tableFormatCache.invalidate(ident);
    }

    // The rule is "hand the location back once the data under it is gone", and `external` only
    // approximates it on a drop: the table formats leave an external dataset in place there, so
    // asking for the location back would invite the provider to delete exactly what the catalog
    // just promised not to touch. A purge is the opposite request --
    // LanceTableOperations#purgeTable
    // deletes the external dataset its dropTable leaves alone -- so the location is handed back
    // there whichever way `external` reads.
    //
    // The decision is made here rather than handed to the provider. By the time this runs the data
    // is gone in all three cases that reach it, so there is nothing left for a provider to decide
    // differently; and the case that is skipped is the one where a provider reclaiming by path
    // would delete a user's data irrecoverably.
    // Read the same way the table formats and the property metadata read it: a catalog that
    // disagreed with the format about a value like `external=yes` would skip reclaiming a location
    // the format had just deleted the data under.
    // Use the same effective ownership as the format, including legacy Lance registrations.
    boolean external = LancePropertiesUtils.isExternalTable(context.tableProperties());
    if (dropped && (purge || !external)) {
      LocationProvider provider = locationProvider;
      try {
        if (!provider.unprovisionTableLocation(context)) {
          LOG.debug(
              "Location provider '{}' had nothing to release for table {} at '{}'.",
              provider.name(),
              ident,
              context.tableProperties().get(Table.PROPERTY_LOCATION));
        }
      } catch (Exception e) {
        LOG.warn(
            "Table {} was already {}, but location provider '{}' failed to unprovision its "
                + "location '{}'. The storage may be leaked until the provider reconciles it.",
            ident,
            purge ? "purged" : "dropped",
            provider.name(),
            context.tableProperties().get(Table.PROPERTY_LOCATION),
            e);
      }
    } else if (dropped) {
      LOG.debug(
          "Table {} is external and was dropped rather than purged, so its location '{}' is left "
              + "alone rather than handed back to location provider '{}': the data is still "
              + "there and the catalog does not own it.",
          ident,
          context.tableProperties().get(Table.PROPERTY_LOCATION),
          locationProvider.name());
    }

    return dropped;
  }

  private ManagedTableOperations tableOps(NameIdentifier tableIdent) {
    return tableOps(tableIdent, null);
  }

  /**
   * Returns the table operations for the format of the given table.
   *
   * @param tableIdent the identifier of the table
   * @param knownProperties the table's properties if the caller has already read them, null to have
   *     them read from the store when the format cache misses. Passing them in only saves a store
   *     read; it does not let a caller override the format of a table that is already cached.
   * @return the table operations for the table's format
   */
  private ManagedTableOperations tableOps(
      NameIdentifier tableIdent, @Nullable Map<String, String> knownProperties) {
    String tableFormat;
    try {
      tableFormat =
          tableFormatCache.get(
              tableIdent,
              () -> {
                Map<String, String> properties =
                    knownProperties != null
                        ? knownProperties
                        : store.get(tableIdent, TABLE, TableEntity.class).properties();
                String format = properties.getOrDefault(Table.PROPERTY_TABLE_FORMAT, null);
                Preconditions.checkArgument(
                    format != null, "Table format for %s is null, this is unexpected", tableIdent);

                return format.toLowerCase(Locale.ROOT);
              });
    } catch (Exception e) {
      Throwable t = e.getCause();

      if (t instanceof NoSuchEntityException) {
        throw new NoSuchTableException("Table %s does not exist", tableIdent);
      } else if (t instanceof IllegalArgumentException) {
        throw (IllegalArgumentException) t;
      } else if (t instanceof IOException) {
        throw ExceptionMessages.wrap("Failed to load table " + tableIdent, t);
      } else {
        throw ExceptionMessages.wrap("Unexpected exception when loading table " + tableIdent, t);
      }
    }

    return configureTableOps(getOrCreateTableOps(tableFormat));
  }

  private ManagedTableOperations getOrCreateTableOps(String format) {
    LakehouseTableDelegator delegator = tableDelegators.get(format);
    Preconditions.checkArgument(delegator != null, "Unsupported table format: %s", format);
    ManagedTableOperations ops =
        tableOpsCache.computeIfAbsent(
            format, k -> delegator.createTableOps(store, schemaOps, idGenerator));
    Preconditions.checkArgument(
        ops != null, "No table operations found for table format %s", format);
    return ops;
  }

  private ManagedTableOperations configureTableOps(ManagedTableOperations ops) {
    if (ops instanceof LanceTableOperations) {
      ((LanceTableOperations) ops).setCatalogProperties(catalogProperties);
    }

    return ops;
  }

  /**
   * Asks the {@link LocationProvider} where the table being created should live.
   *
   * <p>Called for every creation, including one whose request carries a location of its own, which
   * reaches the provider as the {@code location} entry of the context's table properties. Deciding
   * it here instead would leave a provider that exists to enforce a placement policy with nothing
   * to enforce, since a caller-supplied path is exactly the case such a policy is for.
   *
   * <p>What a provider does with it is its own decision, and one it has to make deliberately: in
   * this catalog a caller usually supplies a location because the data is already there -- an
   * external Delta table, or a Lance registration, both pointing at a dataset that exists.
   * Allocating a fresh path for one of those and returning it repoints the table at an empty
   * directory and orphans the caller's data while the creation still reports success. The built-in
   * provider returns the supplied value verbatim as its first branch, so a catalog on it is
   * unaffected.
   *
   * @param ident the identifier of the table being created
   * @param properties the table properties the caller supplied
   * @param schema the schema the table is created in
   * @return the provisioned location, never blank
   */
  private String provisionTableLocation(
      NameIdentifier ident, Map<String, String> properties, Schema schema) {
    LocationProvider provider = locationProvider;
    String location =
        provider.provisionTableLocation(
            TableLocationContext.builder()
                .withTableIdentifier(ident)
                .withTableProperties(properties)
                .withSchema(schema)
                .withCatalogProperties(catalogProperties)
                .build());

    // Only blankness is checked. The shape of the path belongs to the provider: nothing downstream
    // appends to the location, and the value is stored verbatim so that a provider unprovisioning
    // it later sees exactly the string it returned.
    Preconditions.checkArgument(
        StringUtils.isNotBlank(location),
        "Location provider '%s' returned a null or blank location for table %s",
        provider.name(),
        ident);

    return location;
  }

  /**
   * Builds the context passed to the schema callbacks of the {@link LocationProvider}.
   *
   * @param ident the identifier of the schema
   * @param properties the schema properties, which must carry the schema's string identifier
   * @return the context
   * @throws IllegalArgumentException if the properties carry no string identifier
   */
  private SchemaLocationContext schemaLocationContext(
      NameIdentifier ident, @Nullable Map<String, String> properties) {
    StringIdentifier stringId = StringIdentifier.fromProperties(properties);
    Preconditions.checkArgument(
        stringId != null, "Property String identifier of schema %s should not be null", ident);
    return SchemaLocationContext.builder()
        .withSchemaIdentifier(ident)
        .withSchemaId(stringId.id())
        .withSchemaProperties(properties)
        .withCatalogProperties(catalogProperties)
        .build();
  }

  /**
   * Notifies the {@link LocationProvider} that a schema is gone. A failure is logged at WARN rather
   * than propagated, because the schema is already removed and failing the request would report a
   * drop that did happen as unsuccessful.
   *
   * @param context the schema that was dropped
   */
  private void unprovisionSchemaLocation(SchemaLocationContext context) {
    LocationProvider provider = locationProvider;
    String location = context.schemaProperties().get(Schema.PROPERTY_LOCATION);
    try {
      if (!provider.unprovisionSchemaLocation(context)) {
        LOG.debug(
            "Location provider '{}' had nothing to release for schema {} (id {}) at '{}'.",
            provider.name(),
            context.schemaIdentifier(),
            context.schemaId(),
            location);
      }
    } catch (Exception e) {
      LOG.warn(
          "Schema {} (id {}) was already dropped, but location provider '{}' failed to unprovision "
              + "its location '{}'. The storage may be leaked until the provider reconciles it.",
          context.schemaIdentifier(),
          context.schemaId(),
          provider.name(),
          location,
          e);
    }
  }

  /**
   * Thrown inside a schema delete to roll it back when the schema found is not the one expected.
   */
  private static final class SchemaReplacedException extends RuntimeException {

    private final long replacementId;

    private SchemaReplacedException(long replacementId) {
      super(null, null, false, false);
      this.replacementId = replacementId;
    }
  }
}
