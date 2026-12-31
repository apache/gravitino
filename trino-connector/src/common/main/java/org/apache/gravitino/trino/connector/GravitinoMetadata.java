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
package org.apache.gravitino.trino.connector;

import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.StandardErrorCode.TRANSACTION_ALREADY_ABORTED;
import static org.apache.gravitino.trino.connector.GravitinoErrorCode.GRAVITINO_COLUMN_NOT_EXISTS;
import static org.apache.gravitino.trino.connector.GravitinoErrorCode.GRAVITINO_SCHEMA_NOT_EXISTS;
import static org.apache.gravitino.trino.connector.GravitinoErrorCode.GRAVITINO_TABLE_NOT_EXISTS;
import static org.apache.gravitino.trino.connector.catalog.jdbc.mysql.MySQLPropertyMeta.TABLE_PRIMARY_KEY;
import static org.apache.gravitino.trino.connector.catalog.jdbc.mysql.MySQLPropertyMeta.TABLE_UNIQUE_KEY;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.airlift.log.Logger;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.AggregateFunction;
import io.trino.spi.connector.AggregationApplicationResult;
import io.trino.spi.connector.Assignment;
import io.trino.spi.connector.BeginTableExecuteResult;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorInsertTableHandle;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorOutputTableHandle;
import io.trino.spi.connector.ConnectorPartitioningHandle;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableExecuteHandle;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTableLayout;
import io.trino.spi.connector.ConnectorTableMetadata;
import io.trino.spi.connector.ConnectorTableVersion;
import io.trino.spi.connector.ConnectorViewDefinition;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.ConstraintApplicationResult;
import io.trino.spi.connector.JoinApplicationResult;
import io.trino.spi.connector.JoinStatistics;
import io.trino.spi.connector.JoinType;
import io.trino.spi.connector.LimitApplicationResult;
import io.trino.spi.connector.ProjectionApplicationResult;
import io.trino.spi.connector.RelationColumnsMetadata;
import io.trino.spi.connector.RetryMode;
import io.trino.spi.connector.RowChangeParadigm;
import io.trino.spi.connector.SaveMode;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.SortItem;
import io.trino.spi.connector.SystemTable;
import io.trino.spi.connector.TableNotFoundException;
import io.trino.spi.connector.TopNApplicationResult;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Constant;
import io.trino.spi.expression.Variable;
import io.trino.spi.function.LanguageFunction;
import io.trino.spi.function.SchemaFunctionName;
import io.trino.spi.security.TrinoPrincipal;
import io.trino.spi.statistics.ColumnStatistics;
import io.trino.spi.statistics.TableStatistics;
import io.trino.spi.type.Type;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Deque;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.exceptions.NoSuchFunctionException;
import org.apache.gravitino.function.Function;
import org.apache.gravitino.function.FunctionDefinition;
import org.apache.gravitino.function.FunctionImpl;
import org.apache.gravitino.function.FunctionParam;
import org.apache.gravitino.function.FunctionType;
import org.apache.gravitino.function.SQLImpl;
import org.apache.gravitino.rel.types.Types;
import org.apache.gravitino.trino.connector.catalog.CatalogConnectorMetadata;
import org.apache.gravitino.trino.connector.catalog.CatalogConnectorMetadataAdapter;
import org.apache.gravitino.trino.connector.metadata.GravitinoColumn;
import org.apache.gravitino.trino.connector.metadata.GravitinoSchema;
import org.apache.gravitino.trino.connector.metadata.GravitinoTable;
import org.apache.gravitino.trino.connector.metadata.GravitinoView;
import org.apache.gravitino.trino.connector.util.SchemaFunctionNames;
import org.apache.gravitino.trino.connector.util.TrinoRoutineSpecification;

/**
 * The GravitinoMetadata class provides operations for Apache Gravitino metadata on the Gravitino
 * server. It also transforms the different metadata formats between Trino and Gravitino.
 * Additionally, it wraps the internal connector metadata for accessing data.
 */
public abstract class GravitinoMetadata implements ConnectorMetadata {

  private static final Logger LOG = Logger.get(GravitinoMetadata.class);

  // The column handle name that will generate row IDs for the merge operation.
  public static final String MERGE_ROW_ID = "$row_id";

  // Handling metadata operations on gravitino server
  protected final CatalogConnectorMetadata catalogConnectorMetadata;

  // Transform different metadata format
  protected final CatalogConnectorMetadataAdapter metadataAdapter;

  protected final ConnectorMetadata internalMetadata;

  private final Object createdTablesLock = new Object();
  // Tables that beginCreateTable created and called beginInsert on during this transaction,
  // split by whether the catalog can drop them safely when the transaction fails. Guarded by
  // createdTablesLock, as is transactionEnded.
  private final List<SchemaTableName> createdTables = new ArrayList<>();
  private final List<SchemaTableName> keptTables = new ArrayList<>();
  private boolean transactionEnded = false;

  /**
   * Constructs a new GravitinoMetadata instance.
   *
   * @param catalogConnectorMetadata the metadata handler for operations on the Gravitino server
   * @param metadataAdapter the adapter for transforming metadata between Trino and Gravitino
   *     formats
   * @param internalMetadata the internal connector metadata for data access
   */
  public GravitinoMetadata(
      CatalogConnectorMetadata catalogConnectorMetadata,
      CatalogConnectorMetadataAdapter metadataAdapter,
      ConnectorMetadata internalMetadata) {
    this.catalogConnectorMetadata = catalogConnectorMetadata;
    this.metadataAdapter = metadataAdapter;
    this.internalMetadata = internalMetadata;
  }

  @Override
  public List<String> listSchemaNames(ConnectorSession session) {
    return catalogConnectorMetadata.listSchemaNames();
  }

  @Override
  public Map<String, Object> getSchemaProperties(ConnectorSession session, String schemaName) {
    GravitinoSchema schema = catalogConnectorMetadata.getSchema(schemaName);
    return metadataAdapter.getSchemaProperties(schema);
  }

  @Override
  public GravitinoTableHandle getTableHandle(
      ConnectorSession session,
      SchemaTableName tableName,
      Optional<ConnectorTableVersion> startVersion,
      Optional<ConnectorTableVersion> endVersion) {
    boolean tableExists =
        catalogConnectorMetadata.tableExists(tableName.getSchemaName(), tableName.getTableName());
    if (!tableExists) {
      // Trino resolves views through getView before reaching here. Gravitino views are not exposed
      // through getView, so check for one only on a table miss to keep regular lookups cheap.
      if (catalogConnectorMetadata.viewExists(
          tableName.getSchemaName(), tableName.getTableName())) {
        throw new TrinoException(
            NOT_SUPPORTED,
            String.format(
                "%s is a view; views are not supported by the Gravitino Trino connector",
                tableName));
      }
      return null;
    }

    ConnectorTableHandle internalTableHandle =
        internalMetadata.getTableHandle(session, tableName, startVersion, endVersion);

    if (internalTableHandle == null) {
      throw new TrinoException(
          GRAVITINO_TABLE_NOT_EXISTS,
          String.format("Table %s does not exist in the internal connector", tableName));
    }
    return new GravitinoTableHandle(
        tableName.getSchemaName(), tableName.getTableName(), internalTableHandle);
  }

  @Override
  public ConnectorTableMetadata getTableMetadata(
      ConnectorSession session, ConnectorTableHandle tableHandle) {
    GravitinoTableHandle gravitinoTableHandle = (GravitinoTableHandle) tableHandle;
    return getReadableTableMetadata(session, gravitinoTableHandle)
        .orElseThrow(
            () ->
                new TrinoException(
                    NOT_SUPPORTED,
                    "No readable JDBC columns in " + gravitinoTableHandle.toSchemaTableName()));
  }

  private Optional<ConnectorTableMetadata> getReadableTableMetadata(
      ConnectorSession session, GravitinoTableHandle tableHandle) {
    GravitinoTable table =
        catalogConnectorMetadata.getTable(tableHandle.getSchemaName(), tableHandle.getTableName());
    ConnectorTableMetadata metadata = metadataAdapter.getTableMetadata(table);
    if (!catalogConnectorMetadata.isJdbcCatalog()) {
      return Optional.of(metadata);
    }

    // JDBC may skip an unsupported column or map it to a native type. Advertising a
    // placeholder varchar without a matching handle breaks even unrelated projections.
    // Trino ColumnMetadata folds names to English lowercase. JDBC keys its handles by that
    // same name, even when Gravitino preserves the spelling of a quoted identifier.
    Set<String> external =
        table.getColumns().stream()
            .filter(GravitinoMetadata::hasExternalElement)
            .map(column -> column.getName().toLowerCase(Locale.ENGLISH))
            .collect(Collectors.toSet());
    if (external.isEmpty()) {
      return Optional.of(metadata);
    }

    // Quoted names can collapse to the same Trino name. Only the reader knows which
    // physical column survived, including its comment and nullability.
    Map<String, Integer> occurrences = new HashMap<>();
    for (GravitinoColumn source : table.getColumns()) {
      String name = source.getName().toLowerCase(Locale.ENGLISH);
      if (external.contains(name)) {
        occurrences.merge(name, 1, Integer::sum);
      }
    }
    ConnectorTableHandle reader = GravitinoHandle.unWrap(tableHandle);
    Map<String, ColumnHandle> handles = internalMetadata.getColumnHandles(session, reader);
    List<ColumnMetadata> candidates = metadata.getColumns();
    if (occurrences.values().stream().anyMatch(count -> count > 1)) {
      // DefaultJdbcMetadata returns handles in reader order. A skipped quoted name can
      // precede the surviving column by several positions, so do not keep its ordinal.
      Map<String, ColumnMetadata> byName = new HashMap<>();
      for (ColumnMetadata column : candidates) {
        byName.put(column.getName(), column);
      }
      candidates = handles.keySet().stream().map(byName::get).filter(Objects::nonNull).toList();
    }
    List<ColumnMetadata> columns = new ArrayList<>();
    for (ColumnMetadata column : candidates) {
      if (!external.contains(column.getName())) {
        columns.add(column);
        continue;
      }
      ColumnHandle handle = handles.get(column.getName());
      if (handle != null) {
        // JDBC reads the type locally from the handle. A table lookup would also load properties.
        ColumnMetadata nativeColumn = internalMetadata.getColumnMetadata(session, reader, handle);
        columns.add(
            occurrences.get(column.getName()) > 1
                ? nativeColumn
                : ColumnMetadata.builderFrom(column).setType(nativeColumn.getType()).build());
      }
    }
    if (columns.isEmpty()) {
      return Optional.empty();
    }
    Set<String> visibleColumnNames =
        columns.stream().map(ColumnMetadata::getName).collect(Collectors.toSet());
    Map<String, Object> properties =
        filterSkippedIndexProperties(metadata.getProperties(), visibleColumnNames);
    return Optional.of(
        new ConnectorTableMetadata(
            metadata.getTable(),
            columns,
            properties,
            metadata.getComment(),
            metadata.getCheckConstraints()));
  }

  private static Map<String, Object> filterSkippedIndexProperties(
      Map<String, Object> properties, Set<String> visibleColumnNames) {
    if (!properties.containsKey(TABLE_PRIMARY_KEY) && !properties.containsKey(TABLE_UNIQUE_KEY)) {
      return properties;
    }
    Map<String, Object> filtered = new LinkedHashMap<>(properties);
    Object primaryKeyValue = filtered.get(TABLE_PRIMARY_KEY);
    if (primaryKeyValue instanceof List<?> primaryKeyColumns) {
      boolean allVisible =
          primaryKeyColumns.stream()
              .allMatch(
                  col ->
                      col instanceof String colName
                          && visibleColumnNames.contains(colName.toLowerCase(Locale.ENGLISH)));
      if (!allVisible) {
        filtered.remove(TABLE_PRIMARY_KEY);
      }
    }
    Object uniqueKeyValue = filtered.get(TABLE_UNIQUE_KEY);
    if (uniqueKeyValue instanceof List<?> uniqueKeys) {
      List<Object> keptUniqueKeys = new ArrayList<>();
      for (Object entry : uniqueKeys) {
        if (entry instanceof String uniqueKey
            && isUniqueKeyVisible(uniqueKey, visibleColumnNames)) {
          keptUniqueKeys.add(uniqueKey);
        }
      }
      if (keptUniqueKeys.isEmpty()) {
        filtered.remove(TABLE_UNIQUE_KEY);
      } else {
        filtered.put(TABLE_UNIQUE_KEY, keptUniqueKeys);
      }
    }
    return filtered;
  }

  private static boolean isUniqueKeyVisible(String uniqueKey, Set<String> visibleColumnNames) {
    int separator = uniqueKey.indexOf(':');
    String columnsPart = separator >= 0 ? uniqueKey.substring(separator + 1) : uniqueKey;
    for (String column : columnsPart.split(",")) {
      String normalized = column.trim().toLowerCase(Locale.ENGLISH);
      if (normalized.isEmpty() || !visibleColumnNames.contains(normalized)) {
        return false;
      }
    }
    return true;
  }

  private static boolean hasExternalElement(GravitinoColumn column) {
    // PostgreSQL may represent a JDBC array as a list of external values.
    var type = column.getType();
    while (type instanceof Types.ListType list) {
      type = list.elementType();
    }
    return type instanceof Types.ExternalType;
  }

  @Override
  public Optional<SystemTable> getSystemTable(ConnectorSession session, SchemaTableName tableName) {
    return internalMetadata.getSystemTable(session, tableName);
  }

  @Override
  public SchemaTableName getTableName(ConnectorSession session, ConnectorTableHandle table) {
    return getTableName(table);
  }

  @Override
  public List<SchemaTableName> listTables(
      ConnectorSession session, Optional<String> optionalSchemaName) {
    Set<String> schemaNames =
        optionalSchemaName
            .map(ImmutableSet::of)
            .orElseGet(() -> ImmutableSet.copyOf(listSchemaNames(session)));

    ImmutableList.Builder<SchemaTableName> builder = ImmutableList.builder();
    for (String schemaName : schemaNames) {
      Set<String> names = new LinkedHashSet<>(catalogConnectorMetadata.listTables(schemaName));
      names.addAll(catalogConnectorMetadata.listViews(schemaName));
      for (String name : names) {
        builder.add(new SchemaTableName(schemaName, name));
      }
    }
    return builder.build();
  }

  @Override
  public Iterator<RelationColumnsMetadata> streamRelationColumns(
      ConnectorSession session,
      Optional<String> schemaName,
      UnaryOperator<Set<SchemaTableName>> relationFilter) {
    List<String> schemas = schemaName.map(List::of).orElseGet(() -> listSchemaNames(session));
    Set<SchemaTableName> relations = new LinkedHashSet<>();
    Set<SchemaTableName> views = new LinkedHashSet<>();
    for (String schema : schemas) {
      try {
        for (String table : catalogConnectorMetadata.listTables(schema)) {
          relations.add(new SchemaTableName(schema, table));
        }
        views.addAll(listViews(session, Optional.of(schema)));
      } catch (TrinoException e) {
        if (!e.getErrorCode().equals(GRAVITINO_SCHEMA_NOT_EXISTS.toErrorCode())) {
          throw e;
        }
      }
    }
    relations.addAll(views);

    // Apply Trino's visibility filter before fetching individual table definitions.
    return relationFilter.apply(relations).stream()
        .map(name -> getRelationColumns(session, name, views.contains(name)))
        .flatMap(Optional::stream)
        .iterator();
  }

  @Override
  public Map<String, ColumnHandle> getColumnHandles(
      ConnectorSession session, ConnectorTableHandle tableHandle) {
    Map<String, ColumnHandle> internalColumnHandles =
        internalMetadata.getColumnHandles(session, GravitinoHandle.unWrap(tableHandle));
    return internalColumnHandles.entrySet().stream()
        .collect(
            Collectors.toMap(
                Map.Entry::getKey,
                (entry) -> new GravitinoColumnHandle(entry.getKey(), entry.getValue())));
  }

  @Override
  public ColumnMetadata getColumnMetadata(
      ConnectorSession session, ConnectorTableHandle tableHandle, ColumnHandle columnHandle) {
    return internalMetadata.getColumnMetadata(
        session, GravitinoHandle.unWrap(tableHandle), GravitinoHandle.unWrap(columnHandle));
  }

  @Override
  public void createTable(
      ConnectorSession session, ConnectorTableMetadata tableMetadata, SaveMode saveMode) {
    GravitinoTable table = metadataAdapter.createTable(tableMetadata);
    // saveMode = SaveMode.IGNORE is used to ignore the table creation if it already exists
    catalogConnectorMetadata.createTable(table, saveMode == SaveMode.IGNORE);
  }

  @Override
  public Optional<Type> getSupportedType(
      ConnectorSession session, Map<String, Object> tableProperties, Type type) {
    return metadataAdapter.getDataTypeTransformer().getSupportedType(type);
  }

  @Override
  public ConnectorOutputTableHandle beginCreateTable(
      ConnectorSession session,
      ConnectorTableMetadata tableMetadata,
      Optional<ConnectorTableLayout> layout,
      RetryMode retryMode,
      boolean replace) {
    // CREATE OR REPLACE TABLE AS SELECT is not supported because the Iceberg internal connector
    // caches the table's UUID at query-plan time. When replace=true, we would need to drop and
    // recreate the table inside beginCreateTable; however, the subsequent beginInsert call invokes
    // beginTransaction -> refresh(), which compares the cached UUID against the newly created
    // table's UUID and throws IllegalStateException ("Table UUID does not match"). There is no
    // public API in the internal connector to reset this cache, so we reject replace=true with
    // NOT_SUPPORTED rather than expose a broken code path.
    if (replace) {
      throw new TrinoException(NOT_SUPPORTED, "This connector does not support replacing a table");
    }

    SchemaTableName tableName = tableMetadata.getTable();
    boolean canDrop = metadataAdapter.canDropFailedNewTable(tableMetadata);
    synchronized (createdTablesLock) {
      if (transactionEnded) {
        throw transactionEndedException(tableName);
      }
    }

    // Create the table in the Gravitino catalog, mapping any CTAS-only destination types.
    ConnectorTableMetadata ctasTableMetadata = normalizeCtasTableMetadata(tableMetadata);
    GravitinoTable table = metadataAdapter.createTable(ctasTableMetadata);
    catalogConnectorMetadata.createTable(table, false);
    ConnectorInsertTableHandle insertTableHandle;
    try {
      // Get the table handle from the internal connector for the newly created table
      ConnectorTableHandle internalTableHandle =
          internalMetadata.getTableHandle(session, tableName, Optional.empty(), Optional.empty());
      if (internalTableHandle == null) {
        throw new TrinoException(
            GRAVITINO_TABLE_NOT_EXISTS,
            "Internal connector could not find newly created table: " + tableName);
      }

      // Build column list in the same order as tableMetadata to preserve column ordering
      Map<String, ColumnHandle> internalColumnHandles =
          internalMetadata.getColumnHandles(session, internalTableHandle);
      List<ColumnHandle> columns = new ArrayList<>(tableMetadata.getColumns().size());
      for (ColumnMetadata columnMetadata : tableMetadata.getColumns()) {
        ColumnHandle handle = internalColumnHandles.get(columnMetadata.getName());
        if (handle == null) {
          throw new TrinoException(
              GRAVITINO_COLUMN_NOT_EXISTS,
              "Column '"
                  + columnMetadata.getName()
                  + "' not found in internal connector for table: "
                  + tableName);
        }
        columns.add(handle);
      }

      // Delegate to the internal connector's insert path to write data,
      // avoiding double table creation in the original connector
      insertTableHandle =
          internalMetadata.beginInsert(session, internalTableHandle, columns, retryMode);
    } catch (Exception e) {
      // Drop the table unless its catalog cannot drop it safely
      runUninterrupted(() -> dropFailedTable(tableName, canDrop));
      throw e;
    }
    recordCreatedTable(tableName, canDrop);
    return new GravitinoOutputTableHandle(insertTableHandle, tableName);
  }

  @Override
  public Optional<ConnectorTableLayout> getNewTableLayout(
      ConnectorSession session, ConnectorTableMetadata tableMetadata) {
    if (metadataAdapter.skipsInternalNewTableLayout()) {
      return Optional.empty();
    }
    try {
      return internalMetadata
          .getNewTableLayout(session, tableMetadata)
          .map(
              result ->
                  result.getPartitioning().isPresent()
                      ? new ConnectorTableLayout(
                          new GravitinoPartitioningHandle(result.getPartitioning().get()),
                          result.getPartitionColumns(),
                          result.supportsMultipleWritersPerPartition())
                      : new ConnectorTableLayout(result.getPartitionColumns()));
    } catch (ClassCastException e) {
      // Property type mismatch between Gravitino's and the internal connector's metadata
      // (e.g., Hive 'format' is a String in Gravitino but HiveStorageFormat enum internally).
      // Returning empty is correct for non-bucketed CTAS.
      LOG.debug(
          "Skipping internal getNewTableLayout due to property type mismatch: %s", e.getMessage());
      return Optional.empty();
    }
  }

  @Override
  public void createSchema(
      ConnectorSession session,
      String schemaName,
      Map<String, Object> properties,
      TrinoPrincipal owner) {
    GravitinoSchema schema = metadataAdapter.createSchema(schemaName, properties);
    catalogConnectorMetadata.createSchema(schema);
  }

  @Override
  public void dropSchema(ConnectorSession session, String schemaName, boolean cascade) {
    catalogConnectorMetadata.dropSchema(schemaName, cascade);
  }

  @Override
  public void dropTable(ConnectorSession session, ConnectorTableHandle tableHandle) {
    catalogConnectorMetadata.dropTable(getTableName(tableHandle));
  }

  @Override
  public void beginQuery(ConnectorSession session) {
    internalMetadata.beginQuery(session);
  }

  @Override
  public void cleanupQuery(ConnectorSession session) {
    internalMetadata.cleanupQuery(session);
  }

  @Override
  public ConnectorInsertTableHandle beginInsert(
      ConnectorSession session,
      ConnectorTableHandle tableHandle,
      List<ColumnHandle> columns,
      RetryMode retryMode) {
    ConnectorInsertTableHandle insertTableHandle =
        internalMetadata.beginInsert(
            session,
            GravitinoHandle.unWrap(tableHandle),
            GravitinoHandle.unWrap(columns),
            retryMode);
    return new GravitinoInsertTableHandle(insertTableHandle);
  }

  @Override
  public void renameSchema(ConnectorSession session, String source, String target) {
    catalogConnectorMetadata.renameSchema(source, target);
  }

  @Override
  public void renameTable(
      ConnectorSession session, ConnectorTableHandle tableHandle, SchemaTableName newTableName) {
    catalogConnectorMetadata.renameTable(getTableName(tableHandle), newTableName);
  }

  @Override
  public void setTableComment(
      ConnectorSession session, ConnectorTableHandle tableHandle, Optional<String> comment) {
    catalogConnectorMetadata.setTableComment(getTableName(tableHandle), comment.orElse(""));
  }

  @Override
  public void setTableProperties(
      ConnectorSession session,
      ConnectorTableHandle tableHandle,
      Map<String, Optional<Object>> properties) {
    catalogConnectorMetadata.setTableProperties(
        getTableName(tableHandle), metadataAdapter.toGravitinoTablePropertyUpdates(properties));
  }

  @Override
  public void dropColumn(
      ConnectorSession session, ConnectorTableHandle tableHandle, ColumnHandle column) {
    String columnName = resolveColumnNameForDdl(tableHandle, column);
    catalogConnectorMetadata.dropColumn(getTableName(tableHandle), columnName);
  }

  @Override
  public void renameColumn(
      ConnectorSession session,
      ConnectorTableHandle tableHandle,
      ColumnHandle source,
      String target) {
    String columnName = resolveColumnNameForDdl(tableHandle, source);
    catalogConnectorMetadata.renameColumn(getTableName(tableHandle), columnName, target);
  }

  @Override
  public void setColumnType(
      ConnectorSession session, ConnectorTableHandle tableHandle, ColumnHandle column, Type type) {
    String columnName = resolveColumnNameForDdl(tableHandle, column);
    GravitinoColumn gravitinoColumn =
        createColumn(
            tableHandle, ColumnMetadata.builder().setName(columnName).setType(type).build());
    catalogConnectorMetadata.setColumnType(
        getTableName(tableHandle), columnName, gravitinoColumn.getType());
  }

  @Override
  public void setColumnComment(
      ConnectorSession session,
      ConnectorTableHandle tableHandle,
      ColumnHandle column,
      Optional<String> comment) {
    String columnName = resolveColumnNameForDdl(tableHandle, column);
    String commentString = "";
    if (comment.isPresent() && !StringUtils.isBlank(comment.get())) {
      commentString = comment.get();
    }
    catalogConnectorMetadata.setColumnComment(getTableName(tableHandle), columnName, commentString);
  }

  private ConnectorTableMetadata normalizeCtasTableMetadata(ConnectorTableMetadata tableMetadata) {
    List<ColumnMetadata> columns = tableMetadata.getColumns();
    List<ColumnMetadata> normalized = null;
    for (int i = 0; i < columns.size(); i++) {
      ColumnMetadata column = columns.get(i);
      Type ctasType = metadataAdapter.getDataTypeTransformer().getCtasType(column.getType());
      if (!ctasType.equals(column.getType())) {
        if (normalized == null) {
          normalized = new ArrayList<>(columns.subList(0, i));
        }
        normalized.add(ColumnMetadata.builderFrom(column).setType(ctasType).build());
      } else if (normalized != null) {
        normalized.add(column);
      }
    }
    if (normalized == null) {
      return tableMetadata;
    }
    return new ConnectorTableMetadata(
        tableMetadata.getTable(),
        normalized,
        tableMetadata.getProperties(),
        tableMetadata.getComment(),
        tableMetadata.getCheckConstraints());
  }

  private String resolveColumnNameForDdl(
      ConnectorTableHandle tableHandle, ColumnHandle columnHandle) {
    String columnName = getColumnName(columnHandle);
    if (!catalogConnectorMetadata.isJdbcCatalog()) {
      return columnName;
    }
    SchemaTableName tableName = getTableName(tableHandle);
    GravitinoTable table =
        catalogConnectorMetadata.getTable(tableName.getSchemaName(), tableName.getTableName());
    String folded = columnName.toLowerCase(Locale.ENGLISH);
    List<String> matches =
        table.getColumns().stream()
            .map(GravitinoColumn::getName)
            .filter(name -> name.toLowerCase(Locale.ENGLISH).equals(folded))
            .toList();
    if (matches.size() > 1) {
      throw new TrinoException(
          NOT_SUPPORTED,
          String.format(
              "Column '%s' in table %s matches multiple physical columns %s; ambiguous column DDL is not supported",
              columnName, tableName, matches));
    }
    return matches.size() == 1 ? matches.get(0) : columnName;
  }

  @Override
  public Optional<JoinApplicationResult<ConnectorTableHandle>> applyJoin(
      ConnectorSession session,
      JoinType joinType,
      ConnectorTableHandle left,
      ConnectorTableHandle right,
      ConnectorExpression joinCondition,
      Map<String, ColumnHandle> leftAssignments,
      Map<String, ColumnHandle> rightAssignments,
      JoinStatistics statistics) {
    return internalMetadata
        .applyJoin(
            session,
            joinType,
            GravitinoHandle.unWrap(left),
            GravitinoHandle.unWrap(right),
            joinCondition,
            leftAssignments.entrySet().stream()
                .collect(
                    Collectors.toMap(
                        Map.Entry::getKey, entry -> GravitinoHandle.unWrap(entry.getValue()))),
            rightAssignments.entrySet().stream()
                .collect(
                    Collectors.toMap(
                        Map.Entry::getKey, entry -> GravitinoHandle.unWrap(entry.getValue()))),
            statistics)
        .map(
            result ->
                new JoinApplicationResult<>(
                    new GravitinoTableHandle(
                        getTableName(left).getSchemaName(),
                        getTableName(left).getTableName(),
                        result.getTableHandle()),
                    result.getLeftColumnHandles().entrySet().stream()
                        .collect(
                            Collectors.toMap(
                                entry ->
                                    new GravitinoColumnHandle(
                                        getColumnName(
                                            session, GravitinoHandle.unWrap(left), entry.getKey()),
                                        entry.getKey()),
                                entry ->
                                    new GravitinoColumnHandle(
                                        getColumnName(
                                            session,
                                            GravitinoHandle.unWrap(left),
                                            entry.getValue()),
                                        entry.getValue()))),
                    result.getRightColumnHandles().entrySet().stream()
                        .collect(
                            Collectors.toMap(
                                entry ->
                                    new GravitinoColumnHandle(
                                        getColumnName(
                                            session, GravitinoHandle.unWrap(right), entry.getKey()),
                                        entry.getKey()),
                                entry ->
                                    new GravitinoColumnHandle(
                                        getColumnName(
                                            session,
                                            GravitinoHandle.unWrap(right),
                                            entry.getValue()),
                                        entry.getValue()))),
                    result.isPrecalculateStatistics()));
  }

  @Override
  public Optional<ProjectionApplicationResult<ConnectorTableHandle>> applyProjection(
      ConnectorSession session,
      ConnectorTableHandle handle,
      List<ConnectorExpression> projections,
      Map<String, ColumnHandle> assignments) {
    Map<String, ColumnHandle> internalAssignments =
        assignments.entrySet().stream()
            .collect(
                Collectors.toMap(
                    Map.Entry::getKey, entry -> GravitinoHandle.unWrap(entry.getValue())));
    // The engine variable name for each column handle passed in, the reverse of
    // internalAssignments. Used below to find the engine variable a returned assignment refers
    // to even if the internal connector renamed it (e.g. to avoid a name collision), since the
    // same underlying column handle is preserved either way.
    Map<ColumnHandle, String> engineVariableByColumn =
        internalAssignments.entrySet().stream()
            .collect(
                Collectors.toMap(Map.Entry::getValue, Map.Entry::getKey, (first, second) -> first));
    SchemaTableName tableName = getTableName(handle);
    return internalMetadata
        .applyProjection(session, GravitinoHandle.unWrap(handle), projections, internalAssignments)
        .map(
            result -> {
              // Restore the types the engine assigned to the projected variables; see
              // resolveAssignmentType for why this is needed.
              Map<String, Type> engineTypes = collectVariableTypes(projections);
              return new ProjectionApplicationResult<>(
                  new GravitinoTableHandle(
                      tableName.getSchemaName(), tableName.getTableName(), result.getHandle()),
                  result.getProjections(),
                  result.getAssignments().stream()
                      .map(
                          entry ->
                              new Assignment(
                                  entry.getVariable(),
                                  new GravitinoColumnHandle(
                                      getColumnName(
                                          session,
                                          GravitinoHandle.unWrap(handle),
                                          entry.getColumn()),
                                      entry.getColumn()),
                                  resolveAssignmentType(
                                      entry, engineTypes, engineVariableByColumn)))
                      .toList(),
                  result.isPrecalculateStatistics());
            });
  }

  @Override
  public ColumnHandle getMergeRowIdColumnHandle(
      ConnectorSession session, ConnectorTableHandle tableHandle) {
    ColumnHandle mergeRowIdColumnHandle =
        internalMetadata.getMergeRowIdColumnHandle(session, GravitinoHandle.unWrap(tableHandle));

    return new GravitinoColumnHandle(MERGE_ROW_ID, mergeRowIdColumnHandle);
  }

  @Override
  public Optional<ConstraintApplicationResult<ConnectorTableHandle>> applyFilter(
      ConnectorSession session, ConnectorTableHandle tableHandle, Constraint constraint) {
    return internalMetadata
        .applyFilter(
            session, GravitinoHandle.unWrap(tableHandle), new GravitinoConstraint(constraint))
        .map(
            result ->
                new ConstraintApplicationResult<ConnectorTableHandle>(
                    new GravitinoTableHandle(
                        getTableName(tableHandle).getSchemaName(),
                        getTableName(tableHandle).getTableName(),
                        result.getHandle()),
                    result
                        .getRemainingFilter()
                        .transformKeys(
                            (columnHandle) ->
                                new GravitinoColumnHandle(
                                    getColumnName(
                                        session, GravitinoHandle.unWrap(tableHandle), columnHandle),
                                    columnHandle)),
                    result.getRemainingExpression().get(),
                    result.isPrecalculateStatistics()));
  }

  @Override
  public Optional<AggregationApplicationResult<ConnectorTableHandle>> applyAggregation(
      ConnectorSession session,
      ConnectorTableHandle handle,
      List<AggregateFunction> aggregates,
      Map<String, ColumnHandle> assignments,
      List<List<ColumnHandle>> groupingSets) {
    return internalMetadata
        .applyAggregation(
            session,
            GravitinoHandle.unWrap(handle),
            aggregates,
            assignments.entrySet().stream()
                .collect(
                    Collectors.toMap(
                        Map.Entry::getKey, entry -> GravitinoHandle.unWrap(entry.getValue()))),
            groupingSets.stream()
                .map(
                    innerList ->
                        innerList.stream()
                            .map(GravitinoHandle::unWrap)
                            .collect(Collectors.toList()))
                .collect(Collectors.toList()))
        .map(
            result ->
                new AggregationApplicationResult<ConnectorTableHandle>(
                    new GravitinoTableHandle(
                        getTableName(handle).getSchemaName(),
                        getTableName(handle).getTableName(),
                        result.getHandle()),
                    result.getProjections(),
                    result.getAssignments().stream()
                        .map(
                            entry ->
                                new Assignment(
                                    entry.getVariable(),
                                    new GravitinoColumnHandle(
                                        getColumnName(
                                            session,
                                            GravitinoHandle.unWrap(handle),
                                            entry.getColumn()),
                                        entry.getColumn()),
                                    entry.getType()))
                        .toList(),
                    result.getGroupingColumnMapping().entrySet().stream()
                        .collect(
                            Collectors.toMap(
                                entry ->
                                    new GravitinoColumnHandle(
                                        getColumnName(
                                            session,
                                            GravitinoHandle.unWrap(handle),
                                            entry.getKey()),
                                        entry.getKey()),
                                entry ->
                                    new GravitinoColumnHandle(
                                        getColumnName(
                                            session,
                                            GravitinoHandle.unWrap(handle),
                                            entry.getValue()),
                                        entry.getValue()))),
                    result.isPrecalculateStatistics()));
  }

  @Override
  public Optional<LimitApplicationResult<ConnectorTableHandle>> applyLimit(
      ConnectorSession session, ConnectorTableHandle handle, long limit) {
    return internalMetadata
        .applyLimit(session, GravitinoHandle.unWrap(handle), limit)
        .map(
            result ->
                new LimitApplicationResult<ConnectorTableHandle>(
                    new GravitinoTableHandle(
                        getTableName(handle).getSchemaName(),
                        getTableName(handle).getTableName(),
                        result.getHandle()),
                    result.isLimitGuaranteed(),
                    result.isPrecalculateStatistics()));
  }

  @Override
  public Optional<TopNApplicationResult<ConnectorTableHandle>> applyTopN(
      ConnectorSession session,
      ConnectorTableHandle handle,
      long topNCount,
      List<SortItem> sortItems,
      Map<String, ColumnHandle> assignments) {
    return internalMetadata
        .applyTopN(
            session,
            GravitinoHandle.unWrap(handle),
            topNCount,
            sortItems,
            assignments.entrySet().stream()
                .collect(
                    Collectors.toMap(
                        Map.Entry::getKey, entry -> GravitinoHandle.unWrap(entry.getValue()))))
        .map(
            result ->
                new TopNApplicationResult<ConnectorTableHandle>(
                    new GravitinoTableHandle(
                        getTableName(handle).getSchemaName(),
                        getTableName(handle).getTableName(),
                        result.getHandle()),
                    result.isTopNGuaranteed(),
                    result.isPrecalculateStatistics()));
  }

  @Override
  public TableStatistics getTableStatistics(
      ConnectorSession session, ConnectorTableHandle tableHandle) {
    TableStatistics originTableStatistics =
        internalMetadata.getTableStatistics(session, GravitinoHandle.unWrap(tableHandle));
    Map<ColumnHandle, ColumnStatistics> columnStatistics =
        originTableStatistics.getColumnStatistics().entrySet().stream()
            .collect(
                Collectors.toMap(
                    entry ->
                        new GravitinoColumnHandle(
                            getColumnName(
                                session, GravitinoHandle.unWrap(tableHandle), entry.getKey()),
                            entry.getKey()),
                    entry -> entry.getValue()));

    return new TableStatistics(originTableStatistics.getRowCount(), columnStatistics);
  }

  @Override
  public Optional<ConnectorPartitioningHandle> getUpdateLayout(
      ConnectorSession session, ConnectorTableHandle tableHandle) {
    Optional<ConnectorPartitioningHandle> updateLayout =
        internalMetadata.getUpdateLayout(session, GravitinoHandle.unWrap(tableHandle));
    return updateLayout.map(GravitinoPartitioningHandle::new);
  }

  @Override
  public Optional<ConnectorTableHandle> applyUpdate(
      ConnectorSession session,
      ConnectorTableHandle tableHandle,
      Map<ColumnHandle, Constant> assignments) {
    return internalMetadata
        .applyUpdate(
            session,
            GravitinoHandle.unWrap(tableHandle),
            assignments.entrySet().stream()
                .collect(
                    Collectors.toMap(
                        entry -> GravitinoHandle.unWrap(entry.getKey()), Map.Entry::getValue)))
        .map(
            result ->
                new GravitinoTableHandle(
                    getTableName(tableHandle).getSchemaName(),
                    getTableName(tableHandle).getTableName(),
                    result));
  }

  @Override
  public RowChangeParadigm getRowChangeParadigm(
      ConnectorSession session, ConnectorTableHandle tableHandle) {
    return internalMetadata.getRowChangeParadigm(session, GravitinoHandle.unWrap(tableHandle));
  }

  @Override
  public OptionalLong executeUpdate(ConnectorSession session, ConnectorTableHandle tableHandle) {
    return internalMetadata.executeUpdate(session, GravitinoHandle.unWrap(tableHandle));
  }

  @Override
  public Optional<ConnectorTableHandle> applyDelete(
      ConnectorSession session, ConnectorTableHandle tableHandle) {
    return internalMetadata
        .applyDelete(session, GravitinoHandle.unWrap(tableHandle))
        .map(
            result ->
                new GravitinoTableHandle(
                    getTableName(tableHandle).getSchemaName(),
                    getTableName(tableHandle).getTableName(),
                    result));
  }

  @Override
  public OptionalLong executeDelete(ConnectorSession session, ConnectorTableHandle tableHandle) {
    return internalMetadata.executeDelete(session, GravitinoHandle.unWrap(tableHandle));
  }

  @Override
  public Optional<ConnectorTableLayout> getInsertLayout(
      ConnectorSession session, ConnectorTableHandle tableHandle) {
    return internalMetadata
        .getInsertLayout(session, GravitinoHandle.unWrap(tableHandle))
        .map(
            result ->
                result.getPartitioning().isPresent()
                    ? new ConnectorTableLayout(
                        new GravitinoPartitioningHandle(result.getPartitioning().get()),
                        result.getPartitionColumns(),
                        result.supportsMultipleWritersPerPartition())
                    : new ConnectorTableLayout(result.getPartitionColumns()));
  }

  @Override
  public Optional<ConnectorTableLayout> getLayoutForTableExecute(
      ConnectorSession session, ConnectorTableExecuteHandle tableExecuteHandle) {
    return internalMetadata
        .getLayoutForTableExecute(session, GravitinoHandle.unWrap(tableExecuteHandle))
        .map(
            result ->
                result.getPartitioning().isPresent()
                    ? new ConnectorTableLayout(
                        new GravitinoPartitioningHandle(result.getPartitioning().get()),
                        result.getPartitionColumns(),
                        result.supportsMultipleWritersPerPartition())
                    : new ConnectorTableLayout(result.getPartitionColumns()));
  }

  @Override
  public BeginTableExecuteResult<ConnectorTableExecuteHandle, ConnectorTableHandle>
      beginTableExecute(
          ConnectorSession session,
          ConnectorTableExecuteHandle tableExecuteHandle,
          ConnectorTableHandle updatedSourceTableHandle) {
    BeginTableExecuteResult<ConnectorTableExecuteHandle, ConnectorTableHandle> result =
        internalMetadata.beginTableExecute(
            session,
            GravitinoHandle.unWrap(tableExecuteHandle),
            GravitinoHandle.unWrap(updatedSourceTableHandle));
    SchemaTableName tableName = getTableName(updatedSourceTableHandle);
    return new BeginTableExecuteResult<>(
        new GravitinoTableExecuteHandle(result.getTableExecuteHandle()),
        new GravitinoTableHandle(
            tableName.getSchemaName(), tableName.getTableName(), result.getSourceHandle()));
  }

  @Override
  public List<SchemaTableName> listViews(ConnectorSession session, Optional<String> schemaName) {
    Set<String> schemaNames =
        schemaName
            .map(ImmutableSet::of)
            .orElseGet(() -> ImmutableSet.copyOf(listSchemaNames(session)));

    ImmutableList.Builder<SchemaTableName> builder = ImmutableList.builder();
    for (String schema : schemaNames) {
      List<String> viewNames = catalogConnectorMetadata.listViews(schema);
      for (String viewName : viewNames) {
        builder.add(new SchemaTableName(schema, viewName));
      }
    }
    return builder.build();
  }

  @Override
  public Optional<ConnectorViewDefinition> getView(
      ConnectorSession session, SchemaTableName viewName) {
    return catalogConnectorMetadata
        .getViewIfPresent(viewName.getSchemaName(), viewName.getTableName())
        .map(
            view ->
                metadataAdapter.getViewDefinition(
                    view,
                    catalogConnectorMetadata.getCatalogName(),
                    catalogConnectorMetadata.isSingleMetalakeMode()));
  }

  @Override
  public void dropView(ConnectorSession session, SchemaTableName viewName) {
    catalogConnectorMetadata.dropView(viewName.getSchemaName(), viewName.getTableName());
  }

  @Override
  public void renameView(ConnectorSession session, SchemaTableName source, SchemaTableName target) {
    catalogConnectorMetadata.renameView(source, target);
  }

  @Override
  public void createView(
      ConnectorSession session,
      SchemaTableName viewName,
      ConnectorViewDefinition definition,
      Map<String, Object> viewProperties,
      boolean replace) {
    createViewInternal(viewName, definition, viewProperties, replace);
  }

  @Override
  public boolean isView(ConnectorSession session, SchemaTableName viewName) {
    return catalogConnectorMetadata
        .getViewIfPresent(viewName.getSchemaName(), viewName.getTableName())
        .isPresent();
  }

  /**
   * Creates or replaces a Gravitino view from a Trino view definition.
   *
   * @param viewName the schema-qualified view name
   * @param definition the Trino view definition
   * @param viewProperties the Trino view properties, merged as-is into the Gravitino view's generic
   *     properties
   * @param replace whether to replace the view if it already exists
   */
  protected void createViewInternal(
      SchemaTableName viewName,
      ConnectorViewDefinition definition,
      Map<String, Object> viewProperties,
      boolean replace) {
    GravitinoView view = metadataAdapter.createView(viewName, definition, viewProperties);
    catalogConnectorMetadata.createView(view, replace);
  }

  /**
   * Converts a column being added to or changed in a table, and checks that the table can hold it.
   *
   * @param tableHandle the handle of the table
   * @param column the Trino column
   * @return the Gravitino column
   */
  protected GravitinoColumn createColumn(ConnectorTableHandle tableHandle, ColumnMetadata column) {
    GravitinoColumn gravitinoColumn = metadataAdapter.createColumn(column);
    SchemaTableName tableName = getTableName(tableHandle);
    metadataAdapter.checkColumnType(
        gravitinoColumn,
        () ->
            catalogConnectorMetadata.getTable(tableName.getSchemaName(), tableName.getTableName()));
    return gravitinoColumn;
  }

  protected SchemaTableName getTableName(ConnectorTableHandle tableHandle) {
    return ((GravitinoTableHandle) tableHandle).toSchemaTableName();
  }

  /**
   * Drops the tables that beginCreateTable recorded and logs the ones whose catalog cannot drop
   * them safely. Called when the transaction rolls back or fails to commit, and for the metadata of
   * a transaction that has already ended. After this call, beginCreateTable fails instead of
   * recording another table.
   */
  void dropCreatedTables() {
    List<SchemaTableName> dropped;
    List<SchemaTableName> kept;
    synchronized (createdTablesLock) {
      transactionEnded = true;
      dropped = List.copyOf(createdTables);
      kept = List.copyOf(keptTables);
      createdTables.clear();
      keptTables.clear();
    }
    dropped.forEach(tableName -> dropFailedTable(tableName, true));
    kept.forEach(tableName -> dropFailedTable(tableName, false));
  }

  private void recordCreatedTable(SchemaTableName tableName, boolean canDrop) {
    synchronized (createdTablesLock) {
      if (!transactionEnded) {
        (canDrop ? createdTables : keptTables).add(tableName);
        return;
      }
    }
    // The transaction ended while beginCreateTable ran, so nothing will drop the table later.
    runUninterrupted(() -> dropFailedTable(tableName, canDrop));
    throw transactionEndedException(tableName);
  }

  // beginCreateTable runs on the planning thread, which Trino interrupts when the query fails.
  // Clear the interrupt flag while the action runs and restore it afterwards.
  private static void runUninterrupted(Runnable action) {
    boolean interrupted = Thread.interrupted();
    try {
      action.run();
    } finally {
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  private static TrinoException transactionEndedException(SchemaTableName tableName) {
    return new TrinoException(
        TRANSACTION_ALREADY_ABORTED, "Transaction ended while creating table " + tableName);
  }

  private void dropFailedTable(SchemaTableName tableName, boolean canDrop) {
    if (!canDrop) {
      LOG.warn(
          "Not dropping table %s after CREATE TABLE AS SELECT failed: its catalog cannot drop it"
              + " safely",
          tableName);
      return;
    }
    try {
      catalogConnectorMetadata.dropTable(tableName);
    } catch (Exception e) {
      LOG.warn(e, "Failed to drop table %s after CREATE TABLE AS SELECT failed", tableName);
    }
  }

  private String getColumnName(ColumnHandle columnHandle) {
    return ((GravitinoColumnHandle) columnHandle).getColumnName();
  }

  private String getColumnName(
      ConnectorSession session, ConnectorTableHandle tableHandle, ColumnHandle columnHandle) {
    ColumnMetadata internalMetadataColumnMetadata =
        internalMetadata.getColumnMetadata(session, tableHandle, columnHandle);
    if (internalMetadataColumnMetadata == null) {
      throw new TrinoException(
          GRAVITINO_COLUMN_NOT_EXISTS,
          String.format("Column %s does not exist in the internal connector", columnHandle));
    }
    return internalMetadataColumnMetadata.getName();
  }

  @Override
  public Collection<LanguageFunction> listLanguageFunctions(
      ConnectorSession session, String schemaName) {
    if (!catalogConnectorMetadata.supportsFunctions()) {
      return List.of();
    }
    return Arrays.stream(catalogConnectorMetadata.listFunctionInfos(schemaName))
        .flatMap(function -> toLanguageFunctions(function).stream())
        .toList();
  }

  @Override
  public Collection<LanguageFunction> getLanguageFunctions(
      ConnectorSession session, SchemaFunctionName name) {
    if (!catalogConnectorMetadata.supportsFunctions()) {
      return List.of();
    }
    String schemaName = SchemaFunctionNames.schemaName(name);
    String functionName = SchemaFunctionNames.functionName(name);
    try {
      Function function = catalogConnectorMetadata.getFunction(schemaName, functionName);
      if (function == null) {
        return List.of();
      }
      return toLanguageFunctions(function);
    } catch (NoSuchFunctionException e) {
      LOG.debug("Function %s not found in schema %s", functionName, schemaName);
      return List.of();
    }
  }

  /**
   * Converts a Gravitino function to a collection of Trino LanguageFunction instances. Only SQL
   * implementations with TRINO runtime are included. Each definition with a Trino SQL
   * implementation produces one LanguageFunction. The signature token is generated from the
   * function name and parameter types, and the stored SQL body is expanded into a complete Trino
   * function specification.
   */
  private Collection<LanguageFunction> toLanguageFunctions(Function function) {
    // Trino language functions are scalar SQL routines
    if (function.functionType() != FunctionType.SCALAR) {
      return List.of();
    }
    List<LanguageFunction> result = new ArrayList<>();
    for (FunctionDefinition definition : function.definitions()) {
      for (FunctionImpl impl : definition.impls()) {
        if (!isTrinoSqlImplementation(impl)) {
          continue;
        }
        String sql = ((SQLImpl) impl).sql();
        try {
          String signatureToken = buildSignatureToken(function.name(), definition.parameters());
          String specification =
              TrinoRoutineSpecification.build(
                  function, definition, sql, metadataAdapter.getDataTypeTransformer());
          result.add(
              new LanguageFunction(signatureToken, specification, List.of(), Optional.empty()));
        } catch (TrinoException e) {
          LOG.warn(e, "Failed to build language function for %s", function.name());
        }
      }
    }
    return result;
  }

  private boolean isTrinoSqlImplementation(FunctionImpl impl) {
    return FunctionImpl.RuntimeType.TRINO.equals(impl.runtime())
        && FunctionImpl.Language.SQL.equals(impl.language());
  }

  /**
   * Builds a signature token from function name and parameters. The token uses Trino type names
   * (e.g., varchar instead of string) and is lowercase as required by Trino's LanguageFunction.
   */
  private String buildSignatureToken(String functionName, FunctionParam[] params) {
    StringBuilder sb = new StringBuilder(functionName.toLowerCase(Locale.ENGLISH));
    sb.append("(");
    for (int i = 0; i < params.length; i++) {
      if (i > 0) {
        sb.append(",");
      }
      Type trinoType = metadataAdapter.getDataTypeTransformer().getTrinoType(params[i].dataType());
      sb.append(trinoType.getDisplayName().toLowerCase(Locale.ENGLISH));
    }
    sb.append(")");
    return sb.toString();
  }

  /**
   * Resolves the type for an assignment returned by the internal connector. The internal connector
   * may type an assignment from its own column handle, which can disagree with the type this
   * connector declared for the same column, for example an unbounded varchar here and a
   * varchar(65535) there for MySQL tinytext. Since Trino 444, a plan whose symbol and expression
   * types differ is rejected, so the engine type is applied instead - looked up via the column
   * handle rather than the assignment's variable name, since the internal connector may have
   * renamed the variable (e.g. to avoid a name collision) while keeping the same underlying column.
   * Columns the internal connector synthesized, which have no entry in {@code
   * engineVariableByColumn}, keep their internal types.
   *
   * @param assignment the assignment returned by the internal connector
   * @param engineTypes the types the engine assigned to the projected variables, by variable name
   * @param engineVariableByColumn the engine variable name for each column handle the engine passed
   *     in
   * @return the type the returned assignment must carry
   */
  private static Type resolveAssignmentType(
      Assignment assignment,
      Map<String, Type> engineTypes,
      Map<ColumnHandle, String> engineVariableByColumn) {
    String engineVariable = engineVariableByColumn.get(assignment.getColumn());
    if (engineVariable == null) {
      return assignment.getType();
    }
    return engineTypes.getOrDefault(engineVariable, assignment.getType());
  }

  private static Map<String, Type> collectVariableTypes(List<ConnectorExpression> expressions) {
    Map<String, Type> types = new HashMap<>();
    Deque<ConnectorExpression> pending = new ArrayDeque<>(expressions);
    while (!pending.isEmpty()) {
      ConnectorExpression expression = pending.pop();
      if (expression instanceof Variable) {
        types.put(((Variable) expression).getName(), expression.getType());
      }
      pending.addAll(expression.getChildren());
    }
    return types;
  }

  private Optional<RelationColumnsMetadata> getRelationColumns(
      ConnectorSession session, SchemaTableName name, boolean view) {
    if (view) {
      return getView(session, name)
          .map(definition -> RelationColumnsMetadata.forView(name, definition.getColumns()));
    }
    boolean jdbc = catalogConnectorMetadata.isJdbcCatalog();
    try {
      if (jdbc) {
        // JDBC column types and visibility can depend on the native reader.
        GravitinoTableHandle handle =
            getTableHandle(session, name, Optional.empty(), Optional.empty());
        if (handle == null) {
          return Optional.empty();
        }
        return getReadableTableMetadata(session, handle)
            .map(table -> RelationColumnsMetadata.forTable(name, table.getColumns()));
      }
      GravitinoTable table =
          catalogConnectorMetadata.getTable(name.getSchemaName(), name.getTableName());
      return Optional.of(
          RelationColumnsMetadata.forTable(name, metadataAdapter.getColumnMetadataList(table)));
    } catch (TrinoException e) {
      // A listed table can disappear. JDBC readers can also report an unreadable table as missing.
      if (e.getErrorCode().equals(GRAVITINO_TABLE_NOT_EXISTS.toErrorCode())
          || (jdbc && e instanceof TableNotFoundException)) {
        return Optional.empty();
      }
      throw e;
    }
  }
}
