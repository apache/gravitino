/*
 *  Licensed to the Apache Software Foundation (ASF) under one
 *  or more contributor license agreements.  See the NOTICE file
 *  distributed with this work for additional information
 *  regarding copyright ownership.  The ASF licenses this file
 *  to you under the Apache License, Version 2.0 (the
 *  "License"); you may not use this file except in compliance
 *  with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing,
 *  software distributed under the License is distributed on an
 *  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 *  KIND, either express or implied.  See the License for the
 *  specific language governing permissions and limitations
 *  under the License.
 */

package org.apache.gravitino.lance.common.ops.gravitino;

import static org.apache.gravitino.connector.HiddenPropertyMaskUtils.MASKED_VALUE;
import static org.apache.gravitino.lance.common.ops.gravitino.LanceDataTypeConverter.CONVERTER;
import static org.apache.gravitino.lance.common.utils.LanceConstants.LANCE_CREATION_MODE;
import static org.apache.gravitino.lance.common.utils.LanceConstants.LANCE_LOCATION;
import static org.apache.gravitino.lance.common.utils.LanceConstants.LANCE_STORAGE_OPTIONS_PREFIX;
import static org.apache.gravitino.lance.common.utils.LanceConstants.LANCE_TABLE_DECLARED;
import static org.apache.gravitino.lance.common.utils.LanceConstants.LANCE_TABLE_FORMAT;
import static org.apache.gravitino.lance.common.utils.LanceConstants.LANCE_TABLE_VERSION;
import static org.apache.gravitino.rel.Column.DEFAULT_VALUE_NOT_SET;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.lance.common.ops.LanceTableOperations;
import org.apache.gravitino.lance.common.ops.gravitino.GravitinoLanceTableAlterHandler.AlterColumnsGravitinoLance;
import org.apache.gravitino.lance.common.ops.gravitino.GravitinoLanceTableAlterHandler.DropColumns;
import org.apache.gravitino.lance.common.utils.ArrowUtils;
import org.apache.gravitino.lance.common.utils.LancePropertiesUtils;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.TableChange;
import org.lance.namespace.errors.InvalidInputException;
import org.lance.namespace.errors.TableNotFoundException;
import org.lance.namespace.model.AlterTableAlterColumnsRequest;
import org.lance.namespace.model.AlterTableDropColumnsRequest;
import org.lance.namespace.model.CreateTableResponse;
import org.lance.namespace.model.DeclareTableResponse;
import org.lance.namespace.model.DeregisterTableResponse;
import org.lance.namespace.model.DescribeTableResponse;
import org.lance.namespace.model.DropTableResponse;
import org.lance.namespace.model.JsonArrowSchema;
import org.lance.namespace.model.RegisterTableResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class GravitinoLanceTableOperations implements LanceTableOperations {

  public static final Logger LOG = LoggerFactory.getLogger(GravitinoLanceTableOperations.class);

  private static final Map<Class<?>, GravitinoLanceTableAlterHandler<?, ?>> ALTER_HANDLERS =
      Map.of(
          AlterTableDropColumnsRequest.class, new DropColumns(),
          AlterTableAlterColumnsRequest.class, new AlterColumnsGravitinoLance());

  private final GravitinoLanceNamespaceWrapper namespaceWrapper;

  private enum CreateMode {
    CREATE,
    EXIST_OK,
    OVERWRITE
  }

  private enum RegisterMode {
    CREATE,
    REGISTER,
    OVERWRITE;

    String toCreationMode() {
      if (this == REGISTER) {
        return CREATE.name();
      }
      return name();
    }
  }

  public GravitinoLanceTableOperations(GravitinoLanceNamespaceWrapper namespaceWrapper) {
    this.namespaceWrapper = namespaceWrapper;
  }

  /**
   * {@inheritDoc}
   *
   * <p><b>Implementation note</b>: the {@code version} parameter is accepted but ignored; this
   * implementation always returns metadata for the latest version of the table. A warning is logged
   * when a non-empty version is supplied.
   */
  @Override
  public DescribeTableResponse describeTable(
      String tableId,
      String delimiter,
      Optional<Long> version,
      boolean checkDeclared,
      boolean loadDetailedMetadata) {
    if (version.isPresent()) {
      LOG.warn(
          "describeTable: version={} requested for table {} but versioned describe is not "
              + "implemented; returning latest version instead",
          version.get(),
          tableId);
    }
    ObjectIdentifier nsId = ObjectIdentifier.of(tableId, Pattern.quote(delimiter));
    Preconditions.checkArgument(
        nsId.levels() == 3, "Expected at 3-level namespace but got: %s", nsId.levels());

    String catalogName = nsId.levelAtListPos(0);
    Catalog catalog = namespaceWrapper.loadAndValidateLakehouseCatalog(catalogName);
    NameIdentifier tableIdentifier =
        NameIdentifier.of(nsId.levelAtListPos(1), nsId.levelAtListPos(2));

    Table table;
    try {
      table = loadAndValidateLanceTable(catalog, tableIdentifier, tableId);
    } catch (NoSuchTableException e) {
      throw new TableNotFoundException(
          "Table not found: " + tableId, CommonUtil.formatCurrentStackTrace(), tableId);
    }
    DescribeTableResponse response = new DescribeTableResponse();
    Map<String, String> properties = table.properties();
    response.setMetadata(properties);
    response.setProperties(properties);
    response.setLocation(properties.get(LANCE_LOCATION));
    if (loadDetailedMetadata) {
      response.setSchema(toJsonArrowSchema(table.columns()));
    }
    response.setVersion(
        Optional.ofNullable(properties.get(LANCE_TABLE_VERSION)).map(Long::valueOf).orElse(null));
    response.setStorageOptions(storageOptions(catalog, tableIdentifier, table, properties));
    response.setManagedVersioning(false);
    if (checkDeclared) {
      response.setIsOnlyDeclared(
          Boolean.parseBoolean(properties.getOrDefault(LANCE_TABLE_DECLARED, "false")));
    }
    return response;
  }

  @Override
  public CreateTableResponse createTable(
      String tableId,
      String mode,
      String delimiter,
      String tableLocation,
      Map<String, String> tableProperties,
      byte[] arrowStreamBody) {
    ObjectIdentifier nsId = ObjectIdentifier.of(tableId, Pattern.quote(delimiter));
    Preconditions.checkArgument(
        nsId.levels() == 3, "Expected at 3-level namespace but got: %s", nsId.levels());

    // Reject unsupported record batches before any metadata or storage mutation.
    List<Column> columns = Lists.newArrayList();
    if (arrowStreamBody != null) {
      org.apache.arrow.vector.types.pojo.Schema schema =
          ArrowUtils.parseSchemaOnlyIpcStream(arrowStreamBody);
      columns = extractColumns(schema);
    }

    String catalogName = nsId.levelAtListPos(0);
    Catalog catalog = namespaceWrapper.loadAndValidateLakehouseCatalog(catalogName);

    NameIdentifier tableIdentifier =
        NameIdentifier.of(nsId.levelAtListPos(1), nsId.levelAtListPos(2));

    Map<String, String> createTableProperties = Maps.newHashMap(tableProperties);
    if (tableLocation != null) {
      createTableProperties.put(LANCE_LOCATION, tableLocation);
    }
    // The format is defined in GenericLakehouseCatalog
    createTableProperties.put(Table.PROPERTY_TABLE_FORMAT, LANCE_TABLE_FORMAT);
    createTableProperties.put(Table.PROPERTY_EXTERNAL, "true");

    // Pass creation mode as property to delegate handling to LanceTableOperations
    createTableProperties.put(LANCE_CREATION_MODE, normalizeCreateMode(mode, tableId));

    // Single call - mode is handled server-side
    Table t =
        namespaceWrapper
            .asTableCatalog(catalog)
            .createTable(
                tableIdentifier, columns.toArray(new Column[0]), null, createTableProperties);
    Map<String, String> properties = t.properties();
    CreateTableResponse response = new CreateTableResponse();
    response.setStorageOptions(storageOptions(catalog, tableIdentifier, t, properties));
    response.setVersion(
        Optional.ofNullable(properties.get(LANCE_TABLE_VERSION)).map(Long::valueOf).orElse(null));
    response.setLocation(properties.get(LANCE_LOCATION));
    response.setProperties(properties);
    return response;
  }

  @Override
  public DeclareTableResponse declareTable(
      String tableId, String delimiter, String tableLocation, Map<String, String> tableProperties) {
    ImmutableMap<String, String> props =
        ImmutableMap.<String, String>builder()
            .putAll(tableProperties)
            .put(LANCE_TABLE_DECLARED, "true")
            .put(Table.PROPERTY_EXTERNAL, "true")
            .build();

    CreateTableResponse response =
        createTable(tableId, "create", delimiter, tableLocation, props, null);
    DeclareTableResponse declareTableResponse = new DeclareTableResponse();
    declareTableResponse.setLocation(response.getLocation());
    declareTableResponse.setStorageOptions(response.getStorageOptions());
    declareTableResponse.setProperties(response.getProperties());
    declareTableResponse.setManagedVersioning(false);
    return declareTableResponse;
  }

  @Override
  public RegisterTableResponse registerTable(
      String tableId, String mode, String delimiter, Map<String, String> tableProperties) {
    ObjectIdentifier nsId = ObjectIdentifier.of(tableId, Pattern.quote(delimiter));
    Preconditions.checkArgument(
        nsId.levels() == 3, "Expected at 3-level namespace but got: %s", nsId.levels());

    String catalogName = nsId.levelAtListPos(0);
    Catalog catalog = namespaceWrapper.loadAndValidateLakehouseCatalog(catalogName);
    NameIdentifier tableIdentifier =
        NameIdentifier.of(nsId.levelAtListPos(1), nsId.levelAtListPos(2));

    Map<String, String> copiedTableProperties = Maps.newHashMap(tableProperties);
    copiedTableProperties.put(Table.PROPERTY_TABLE_FORMAT, LANCE_TABLE_FORMAT);
    copiedTableProperties.put(Table.PROPERTY_EXTERNAL, "true");

    // Pass creation mode as property to delegate handling to LanceTableOperations
    copiedTableProperties.put(LANCE_CREATION_MODE, normalizeRegisterMode(mode, tableId));

    // Single call - mode is handled server-side
    Table t =
        namespaceWrapper
            .asTableCatalog(catalog)
            .createTable(tableIdentifier, new Column[] {}, null, copiedTableProperties);

    RegisterTableResponse response = new RegisterTableResponse();
    response.setProperties(t.properties());
    response.setLocation(t.properties().get(LANCE_LOCATION));
    return response;
  }

  @Override
  public DeregisterTableResponse deregisterTable(String tableId, String delimiter) {
    ObjectIdentifier nsId = ObjectIdentifier.of(tableId, Pattern.quote(delimiter));
    Preconditions.checkArgument(
        nsId.levels() == 3, "Expected at 3-level namespace but got: %s", nsId.levels());

    String catalogName = nsId.levelAtListPos(0);
    Catalog catalog = namespaceWrapper.loadAndValidateLakehouseCatalog(catalogName);

    NameIdentifier tableIdentifier =
        NameIdentifier.of(nsId.levelAtListPos(1), nsId.levelAtListPos(2));
    Table t;
    try {
      t = loadAndValidateLanceTable(catalog, tableIdentifier, tableId);
    } catch (NoSuchTableException e) {
      throw new TableNotFoundException(
          "Table not found: " + tableId, CommonUtil.formatCurrentStackTrace(), tableId);
    }
    Map<String, String> properties = t.properties();

    // Verify the table is external before deregistering. For non-external (managed) tables,
    // dropTable would delete the underlying Lance data, violating the deregister contract
    // ("It will not delete the underlying lance data"). The TableCatalog interface does not
    // expose a metadata-only removal path, so we fail fast rather than risk silent data loss.
    boolean external = LancePropertiesUtils.isExternalTable(properties);
    if (!external) {
      throw new UnsupportedOperationException(
          "deregisterTable only supports external tables, but table " + tableId + " is managed");
    }

    // External tables: dropTable removes catalog metadata only, preserving Lance data.
    boolean result = namespaceWrapper.asTableCatalog(catalog).dropTable(tableIdentifier);
    if (!result) {
      throw new TableNotFoundException(
          "Table not found: " + tableId, CommonUtil.formatCurrentStackTrace(), tableId);
    }

    DeregisterTableResponse response = new DeregisterTableResponse();
    response.setProperties(properties);
    response.setLocation(properties.get(LANCE_LOCATION));
    response.setId(nsId.listStyleId());
    return response;
  }

  @Override
  public boolean tableExists(String tableId, String delimiter) {
    ObjectIdentifier nsId = ObjectIdentifier.of(tableId, Pattern.quote(delimiter));
    Preconditions.checkArgument(
        nsId.levels() == 3, "Expected at 3-level namespace but got: %s", nsId.levels());

    String catalogName = nsId.levelAtListPos(0);
    Catalog catalog = namespaceWrapper.loadAndValidateLakehouseCatalog(catalogName);

    NameIdentifier tableIdentifier =
        NameIdentifier.of(nsId.levelAtListPos(1), nsId.levelAtListPos(2));

    try {
      return LancePropertiesUtils.isLanceTableFormat(
          namespaceWrapper
              .asTableCatalog(catalog)
              .loadTable(tableIdentifier)
              .properties()
              .get(Table.PROPERTY_TABLE_FORMAT));
    } catch (NoSuchTableException e) {
      return false;
    }
  }

  @Override
  public DropTableResponse dropTable(String tableId, String delimiter) {
    ObjectIdentifier nsId = ObjectIdentifier.of(tableId, Pattern.quote(delimiter));
    Preconditions.checkArgument(
        nsId.levels() == 3, "Expected at 3-level namespace but got: %s", nsId.levels());

    String catalogName = nsId.levelAtListPos(0);
    Catalog catalog = namespaceWrapper.loadAndValidateLakehouseCatalog(catalogName);

    NameIdentifier tableIdentifier =
        NameIdentifier.of(nsId.levelAtListPos(1), nsId.levelAtListPos(2));

    Table table;
    try {
      table = loadAndValidateLanceTable(catalog, tableIdentifier, tableId);
    } catch (NoSuchTableException e) {
      throw new TableNotFoundException(
          "Table not found: " + tableId, CommonUtil.formatCurrentStackTrace(), tableId);
    }

    boolean deleted = namespaceWrapper.asTableCatalog(catalog).purgeTable(tableIdentifier);
    if (!deleted) {
      throw new TableNotFoundException(
          "Table not found: " + tableId, CommonUtil.formatCurrentStackTrace(), tableId);
    }

    DropTableResponse response = new DropTableResponse();
    response.setId(nsId.listStyleId());
    response.setLocation(table.properties().get(LANCE_LOCATION));
    response.setProperties(table.properties());

    return response;
  }

  @Override
  public Object alterTable(String tableId, String delimiter, Object request) {
    ObjectIdentifier nsId = ObjectIdentifier.of(tableId, Pattern.quote(delimiter));
    Preconditions.checkArgument(
        nsId.levels() == 3, "Expected at 3-level namespace but got: %s", nsId.levels());

    String catalogName = nsId.levelAtListPos(0);
    Catalog catalog = namespaceWrapper.loadAndValidateLakehouseCatalog(catalogName);
    NameIdentifier tableIdentifier =
        NameIdentifier.of(nsId.levelAtListPos(1), nsId.levelAtListPos(2));

    GravitinoLanceTableAlterHandler<Object, Object> handler = getHandler(request.getClass());
    if (handler == null) {
      throw new IllegalArgumentException(
          "Unsupported alter table request type: " + request.getClass().getName());
    }
    TableChange[] changes = handler.buildGravitinoTableChange(request);

    loadAndValidateLanceTable(catalog, tableIdentifier, tableId);
    Table table = namespaceWrapper.asTableCatalog(catalog).alterTable(tableIdentifier, changes);

    return handler.handle(table, request);
  }

  @SuppressWarnings("unchecked")
  private static <REQUEST, RESPONSE> GravitinoLanceTableAlterHandler<REQUEST, RESPONSE> getHandler(
      Class<?> requestClass) {
    return (GravitinoLanceTableAlterHandler<REQUEST, RESPONSE>) ALTER_HANDLERS.get(requestClass);
  }

  private Table loadAndValidateLanceTable(
      Catalog catalog, NameIdentifier tableIdentifier, String tableId) {
    Table table = namespaceWrapper.asTableCatalog(catalog).loadTable(tableIdentifier);
    if (!LancePropertiesUtils.isLanceTableFormat(
        table.properties().get(Table.PROPERTY_TABLE_FORMAT))) {
      throw new InvalidInputException(
          "Table is not a Lance table: " + tableId, CommonUtil.formatCurrentStackTrace(), tableId);
    }
    return table;
  }

  private List<Column> extractColumns(org.apache.arrow.vector.types.pojo.Schema arrowSchema) {
    List<Column> columns = new ArrayList<>();

    for (Field field : arrowSchema.getFields()) {
      rejectDictionaryFields(field, field.getName());
      columns.add(
          Column.of(
              field.getName(),
              CONVERTER.toGravitino(field),
              null,
              field.isNullable(),
              false,
              DEFAULT_VALUE_NOT_SET));
    }
    return columns;
  }

  private static void rejectDictionaryFields(Field field, String path) {
    Preconditions.checkArgument(
        field.getDictionary() == null,
        "Dictionary-encoded Arrow column '%s' is not supported; use the underlying value type instead",
        path);
    for (Field child : field.getChildren()) {
      rejectDictionaryFields(child, path + "." + child.getName());
    }
  }

  private JsonArrowSchema toJsonArrowSchema(Column[] columns) {
    List<Field> fields =
        Arrays.stream(columns)
            .map(col -> CONVERTER.toArrowField(col.name(), col.dataType(), col.nullable()))
            .collect(Collectors.toList());

    return JsonArrowSchemaConverter.convertToJsonArrowSchema(
        new org.apache.arrow.vector.types.pojo.Schema(fields));
  }

  private static String normalizeCreateMode(String mode, String tableId) {
    if (mode == null) {
      return CreateMode.CREATE.name();
    }
    return CommonUtil.parseEnumToken(CreateMode.class, mode, "Unknown create table mode: ", tableId)
        .name();
  }

  private Map<String, String> storageOptions(
      Catalog catalog,
      NameIdentifier tableIdentifier,
      Table table,
      Map<String, String> properties) {
    Map<String, String> options = LancePropertiesUtils.getLanceStorageOptions(properties);
    if (options.isEmpty()) {
      return LancePropertiesUtils.getLanceStorageOptions(catalogPropsForStorageOptions(catalog));
    }
    if (options.containsValue(MASKED_VALUE)) {
      Map<String, String> secrets =
          namespaceWrapper.tableSecrets(catalog.name(), tableIdentifier, table);
      options.replaceAll(
          (key, value) ->
              MASKED_VALUE.equals(value)
                  ? secrets.getOrDefault(LANCE_STORAGE_OPTIONS_PREFIX + key, value)
                  : value);
    }
    return options;
  }

  private Map<String, String> catalogPropsForStorageOptions(Catalog catalog) {
    try {
      return namespaceWrapper.propsWithSecrets(catalog);
    } catch (RuntimeException e) {
      // Table creation may already be committed. Preserve the response with masked options.
      LOG.warn(
          "Could not resolve catalog Lance storage secrets for {} ({})",
          catalog.name(),
          e.getClass().getSimpleName());
      LOG.debug("Failed to resolve catalog Lance storage secrets for {}", catalog.name(), e);
      return catalog.properties();
    }
  }

  private static String normalizeRegisterMode(String mode, String tableId) {
    if (mode == null) {
      return RegisterMode.CREATE.toCreationMode();
    }
    return CommonUtil.parseEnumToken(
            RegisterMode.class, mode, "Unknown register table mode: ", tableId)
        .toCreationMode();
  }
}
