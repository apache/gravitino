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
package org.apache.gravitino.catalog.lakehouse.delta;

import io.delta.kernel.Snapshot;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.TableNotFoundException;
import io.delta.kernel.internal.SnapshotImpl;
import java.util.HashMap;
import java.util.Map;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.StringIdentifier;
import org.apache.gravitino.catalog.ManagedSchemaOperations;
import org.apache.gravitino.catalog.ManagedTableOperations;
import org.apache.gravitino.connector.CatalogInfo;
import org.apache.gravitino.connector.CatalogOperations;
import org.apache.gravitino.connector.GenericTable;
import org.apache.gravitino.connector.HasPropertyMetadata;
import org.apache.gravitino.connector.SupportsSchemas;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.exceptions.NonEmptySchemaException;
import org.apache.gravitino.exceptions.TableAlreadyExistsException;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.TableCatalog;
import org.apache.gravitino.rel.TableChange;
import org.apache.gravitino.rel.expressions.distributions.Distribution;
import org.apache.gravitino.rel.expressions.distributions.Distributions;
import org.apache.gravitino.rel.expressions.sorts.SortOrder;
import org.apache.gravitino.rel.expressions.sorts.SortOrders;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.expressions.transforms.Transforms;
import org.apache.gravitino.rel.indexes.Index;
import org.apache.gravitino.rel.indexes.Indexes;
import org.apache.gravitino.storage.IdGenerator;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;

/** Stores registrations in Gravitino and reads schema and partitioning from the Delta log. */
final class DeltaLakeCatalogOperations extends ManagedSchemaOperations
    implements CatalogOperations, TableCatalog {
  private final ManagedTableOperations registrations =
      new ManagedTableOperations() {
        @Override
        protected EntityStore store() {
          return DeltaLakeCatalogOperations.this.store();
        }

        @Override
        protected SupportsSchemas schemas() {
          return DeltaLakeCatalogOperations.this;
        }

        @Override
        protected IdGenerator idGenerator() {
          return GravitinoEnv.getInstance().idGenerator();
        }
      };

  private Engine engine;
  private Configuration hadoop;
  private String warehouse;

  @Override
  protected EntityStore store() {
    return GravitinoEnv.getInstance().entityStore();
  }

  @Override
  public void initialize(
      Map<String, String> config, CatalogInfo info, HasPropertyMetadata metadata) {
    hadoop = new Configuration();
    engine = DefaultEngine.create(hadoop);
    warehouse = config.get(DeltaLakeCatalog.WAREHOUSE);
  }

  @Override
  public void close() {
    // DefaultEngine has no resources to close.
  }

  @Override
  public NameIdentifier[] listTables(Namespace namespace) {
    return registrations.listTables(namespace);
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
      Index[] indexes) {
    if (!"delta".equalsIgnoreCase(properties.getOrDefault(Table.PROPERTY_TABLE_FORMAT, "delta"))) {
      throw new IllegalArgumentException("Expected Delta table format");
    }
    if (!Distributions.isNone(distribution) || sortOrders.length != 0 || indexes.length != 0) {
      throw new IllegalArgumentException(
          "Delta tables do not support distribution, sort order or indexes");
    }
    String external = properties.get(Table.PROPERTY_EXTERNAL);
    String location = properties.get(Table.PROPERTY_LOCATION);
    Snapshot snapshot;
    if ("true".equalsIgnoreCase(external)) {
      if (location == null || location.isBlank() || columns.length != 0 || partitions.length != 0) {
        throw new IllegalArgumentException(
            "Register with a location, empty columns and no layout overrides");
      }
      snapshot = snapshotAt(location);
    } else if ("false".equalsIgnoreCase(external)) {
      if (location != null) {
        throw new IllegalArgumentException(
            "Managed Delta table locations are derived from warehouse");
      }
      if (registrations.tableExists(ident)) {
        throw new TableAlreadyExistsException("Table %s already exists", ident);
      }
      NameIdentifier schema = NameIdentifier.of(ident.namespace().levels());
      Path path = DeltaTableCreator.location(warehouse, schema.name(), ident.name());
      StringIdentifier schemaId = StringIdentifier.fromProperties(loadSchema(schema).properties());
      String transactionId = "gravitino-create/" + schemaId.id() + "/" + ident.name();
      snapshot =
          DeltaTableCreator.create(
              engine, hadoop, path, transactionId, DeltaSchema.schema(columns), partitions);
      location = path.toString();
    } else {
      throw new IllegalArgumentException(
          "Set external=true to register or external=false to create");
    }
    Map<String, String> registration = new HashMap<>(properties);
    registration.put(Table.PROPERTY_LOCATION, location);
    registration.put(DeltaLakeCatalog.DELTA_ID, tableId(snapshot));
    registration.put(Table.PROPERTY_TABLE_FORMAT, "delta");
    return registrations.createTable(
        ident,
        DeltaSchema.columns(snapshot.getSchema(engine)),
        comment,
        registration,
        partitioning(snapshot),
        Distributions.NONE,
        SortOrders.NONE,
        Indexes.EMPTY_INDEXES);
  }

  @Override
  public Table loadTable(NameIdentifier ident) {
    GenericTable registration = (GenericTable) registrations.loadTable(ident);
    Snapshot snapshot = snapshotAt(registration.properties().get(Table.PROPERTY_LOCATION));
    if (!tableId(snapshot).equals(registration.properties().get(DeltaLakeCatalog.DELTA_ID))) {
      throw new IllegalStateException(
          "Delta table identity changed at the registered location for " + ident);
    }
    return GenericTable.builder()
        .withName(registration.name())
        .withComment(registration.comment())
        .withProperties(registration.properties())
        .withAuditInfo(registration.auditInfo())
        .withColumns(DeltaSchema.columns(snapshot.getSchema(engine)))
        .withPartitioning(partitioning(snapshot))
        .withDistribution(Distributions.NONE)
        .withSortOrders(SortOrders.NONE)
        .withIndexes(Indexes.EMPTY_INDEXES)
        .build();
  }

  @Override
  public boolean dropSchema(NameIdentifier ident, boolean cascade) {
    if (cascade) {
      Namespace tables =
          Namespace.of(ident.namespace().level(0), ident.namespace().level(1), ident.name());
      try {
        for (NameIdentifier table : registrations.listTables(tables)) {
          if (isManaged(table)) {
            throw new NonEmptySchemaException(
                "Schema %s contains managed Delta table %s", ident, table.name());
          }
        }
      } catch (NoSuchSchemaException missing) {
        return false;
      }
    }
    return super.dropSchema(ident, cascade);
  }

  @Override
  public boolean dropTable(NameIdentifier ident) {
    try {
      if (isManaged(ident)) {
        throw new UnsupportedOperationException("Dropping managed Delta tables is not supported");
      }
    } catch (NoSuchTableException e) {
      return false;
    }
    return registrations.dropTable(ident);
  }

  @Override
  public Table alterTable(NameIdentifier ident, TableChange... changes) {
    throw new UnsupportedOperationException("Altering Delta tables is not supported");
  }

  @Override
  public boolean purgeTable(NameIdentifier ident) {
    throw new UnsupportedOperationException("Purging Delta tables is not supported");
  }

  private boolean isManaged(NameIdentifier ident) {
    return "false"
        .equalsIgnoreCase(registrations.loadTable(ident).properties().get(Table.PROPERTY_EXTERNAL));
  }

  private Snapshot snapshotAt(String location) {
    try {
      return io.delta.kernel.Table.forPath(engine, location).getLatestSnapshot(engine);
    } catch (TableNotFoundException e) {
      throw new IllegalArgumentException("No Delta transaction log found at " + location, e);
    }
  }

  private static String tableId(Snapshot snapshot) {
    // Kernel 3.3 exposes the persistent table UUID only on its snapshot implementation.
    return ((SnapshotImpl) snapshot).getMetadata().getId();
  }

  private Transform[] partitioning(Snapshot snapshot) {
    return snapshot.getPartitionColumnNames(engine).stream()
        .map(Transforms::identity)
        .toArray(Transform[]::new);
  }
}
