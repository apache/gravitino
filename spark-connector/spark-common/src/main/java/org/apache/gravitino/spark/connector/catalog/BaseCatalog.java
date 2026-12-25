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

package org.apache.gravitino.spark.connector.catalog;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.base.Suppliers;
import com.google.common.collect.Sets;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.Schema;
import org.apache.gravitino.SchemaChange;
import org.apache.gravitino.authorization.Privilege;
import org.apache.gravitino.credential.Credential;
import org.apache.gravitino.credential.CredentialInfos;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.NoSuchViewException;
import org.apache.gravitino.exceptions.NonEmptySchemaException;
import org.apache.gravitino.exceptions.NotFoundException;
import org.apache.gravitino.exceptions.RESTException;
import org.apache.gravitino.exceptions.SchemaAlreadyExistsException;
import org.apache.gravitino.function.Function;
import org.apache.gravitino.function.FunctionDefinition;
import org.apache.gravitino.function.FunctionImpl;
import org.apache.gravitino.function.JavaImpl;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.View;
import org.apache.gravitino.rel.types.Type;
import org.apache.gravitino.spark.connector.ConnectorConstants;
import org.apache.gravitino.spark.connector.PropertiesConverter;
import org.apache.gravitino.spark.connector.SparkTableChangeConverter;
import org.apache.gravitino.spark.connector.SparkTransformConverter;
import org.apache.gravitino.spark.connector.SparkTransformConverter.DistributionAndSortOrdersInfo;
import org.apache.gravitino.spark.connector.SparkTypeConverter;
import org.apache.gravitino.spark.connector.authorization.AuthorizationTable;
import org.apache.spark.sql.catalyst.analysis.NamespaceAlreadyExistsException;
import org.apache.spark.sql.catalyst.analysis.NoSuchFunctionException;
import org.apache.spark.sql.catalyst.analysis.NoSuchNamespaceException;
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException;
import org.apache.spark.sql.catalyst.analysis.NonEmptyNamespaceException;
import org.apache.spark.sql.catalyst.analysis.TableAlreadyExistsException;
import org.apache.spark.sql.connector.catalog.FunctionCatalog;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.NamespaceChange;
import org.apache.spark.sql.connector.catalog.NamespaceChange.SetProperty;
import org.apache.spark.sql.connector.catalog.SupportsNamespaces;
import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.catalog.TableCatalogCapability;
import org.apache.spark.sql.connector.catalog.TableChange;
import org.apache.spark.sql.connector.catalog.TableWritePrivilege;
import org.apache.spark.sql.connector.catalog.functions.UnboundFunction;
import org.apache.spark.sql.connector.expressions.Transform;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * BaseCatalog acts as the foundational class for Apache Spark CatalogManager registration, enabling
 * seamless integration of various data source catalogs within Spark's ecosystem. This class is
 * pivotal in bridging Spark with diverse data sources, ensuring a unified approach to data
 * management and manipulation across the platform.
 *
 * <p>This class implements essential interfaces for the table and namespace management. Subclasses
 * can extend BaseCatalog to implement more specific interfaces tailored to the needs of different
 * data sources. Its lazy loading design ensures that instances of BaseCatalog are created only when
 * needed, optimizing resource utilization and minimizing the overhead associated with
 * initialization.
 */
public abstract class BaseCatalog implements TableCatalog, SupportsNamespaces, FunctionCatalog {

  private static final Logger LOG = LoggerFactory.getLogger(BaseCatalog.class);

  // The specific Spark catalog to do IO operations, different catalogs have different spark catalog
  // implementations, like HiveTableCatalog for Hive, JDBCTableCatalog for JDBC, SparkCatalog for
  // Iceberg.
  protected TableCatalog sparkCatalog;
  protected PropertiesConverter propertiesConverter;
  protected SparkTransformConverter sparkTransformConverter;
  private SparkTypeConverter sparkTypeConverter;
  private SparkTableChangeConverter sparkTableChangeConverter;

  private String catalogName;
  // The identity this Spark catalog was initialized for, resolved from its session.
  private GravitinoIdentity identity;
  private final GravitinoCatalogManager gravitinoCatalogManager;

  protected BaseCatalog() {
    gravitinoCatalogManager = GravitinoCatalogManager.get();
  }

  /**
   * Create a specific Spark catalog, mainly used to create Spark table.
   *
   * @param name catalog name
   * @param options catalog options from configuration
   * @param properties catalog properties from Gravitino
   * @return a specific Spark catalog
   */
  protected abstract TableCatalog createAndInitSparkCatalog(
      String name, CaseInsensitiveStringMap options, Map<String, String> properties);

  /**
   * Create a specific Spark table, combined with gravitinoTable to do DML operations and
   * sparkCatalog to do IO operations.
   *
   * @param identifier Spark's table identifier
   * @param gravitinoTable Gravitino table to do DDL operations
   * @param sparkTable Spark internal table to do IO operations
   * @param sparkCatalog specific Spark catalog to do IO operations
   * @param propertiesConverter transform properties between Gravitino and Spark
   * @param sparkTransformConverter sparkTransformConverter convert transforms between Gravitino and
   *     Spark
   * @param sparkTypeConverter sparkTypeConverter convert types between Gravitino and Spark
   * @return a specific Spark table
   */
  protected abstract Table createSparkTable(
      Identifier identifier,
      org.apache.gravitino.rel.Table gravitinoTable,
      Table sparkTable,
      TableCatalog sparkCatalog,
      PropertiesConverter propertiesConverter,
      SparkTransformConverter sparkTransformConverter,
      SparkTypeConverter sparkTypeConverter);

  /**
   * Get a PropertiesConverter to transform properties between Gravitino and Spark.
   *
   * @return an PropertiesConverter
   */
  protected abstract PropertiesConverter getPropertiesConverter();

  /**
   * Get a SparkTransformConverter to convert transforms between Gravitino and Spark.
   *
   * @return an SparkTransformConverter
   */
  protected abstract SparkTransformConverter getSparkTransformConverter();

  /**
   * Resolves the Gravitino properties of a table about to be created before its columns and
   * transforms are converted. Catalogs whose table conversion depends on mutable catalog-level
   * defaults can override this to resolve and include the effective default once so column
   * conversion, transform conversion, and the create request all use the same value.
   *
   * @param gravitinoTableProperties the Gravitino properties converted from the Spark create
   *     request
   * @return the Gravitino properties to use for conversion and to send in the create request
   */
  protected Map<String, String> resolveTablePropertiesForCreate(
      Map<String, String> gravitinoTableProperties) {
    return gravitinoTableProperties;
  }

  /**
   * Returns the transform converter for a table about to be created, given its Gravitino
   * properties. Mixed-format catalogs override this to pick the converter per table (for example,
   * bucket transforms are partitioning for Iceberg tables but only bucketing for Hive tables); the
   * default ignores the properties.
   *
   * @param gravitinoTableProperties the Gravitino properties of the table being created
   * @return the converter to translate this table's transforms
   */
  protected SparkTransformConverter getSparkTransformConverter(
      Map<String, String> gravitinoTableProperties) {
    return sparkTransformConverter != null ? sparkTransformConverter : getSparkTransformConverter();
  }

  protected SparkTypeConverter getSparkTypeConverter() {
    return new SparkTypeConverter();
  }

  protected SparkTableChangeConverter getSparkTableChangeConverter(
      SparkTypeConverter sparkTypeConverter) {
    return new SparkTableChangeConverter(sparkTypeConverter);
  }

  /**
   * Returns the type converter for the columns of a new table. Catalogs that hold tables of several
   * formats override this to pick the converter of the format the table is created in.
   *
   * @param gravitinoTableProperties the Gravitino properties of the new table
   * @return the type converter for the columns of the table
   */
  protected SparkTypeConverter getSparkTypeConverter(Map<String, String> gravitinoTableProperties) {
    return sparkTypeConverter;
  }

  /**
   * Returns the converter for the changes of an existing table. Catalogs that hold tables of
   * several formats override this to pick the converter of the table's format.
   *
   * @param ident the table identifier
   * @param changes the changes to convert
   * @return the table change converter for the table
   */
  protected SparkTableChangeConverter getSparkTableChangeConverter(
      Identifier ident, TableChange[] changes) {
    return sparkTableChangeConverter;
  }

  @Override
  public void initialize(String name, CaseInsensitiveStringMap options) {
    this.catalogName = name;
    this.identity = gravitinoCatalogManager.currentIdentity();
    Catalog gravitinoCatalog = initialGravitinoCatalog(name);
    String provider = gravitinoCatalog.provider();
    Preconditions.checkArgument(
        StringUtils.isNotBlank(provider), name + " catalog provider is empty");
    Map<String, String> catalogProperties = initializationProperties(gravitinoCatalog);
    this.sparkCatalog = createAndInitSparkCatalog(name, options, catalogProperties);
    this.propertiesConverter = getPropertiesConverter();
    this.sparkTransformConverter = getSparkTransformConverter();
    this.sparkTypeConverter = getSparkTypeConverter();
    this.sparkTableChangeConverter = getSparkTableChangeConverter(sparkTypeConverter);
  }

  /** Returns the catalog metadata used to initialize this Spark session's catalog. */
  protected Catalog initialGravitinoCatalog(String name) {
    return gravitinoCatalogManager.getGravitinoCatalogInfo(name);
  }

  @Override
  public String name() {
    return catalogName;
  }

  /**
   * Returns the Gravitino catalog that serves schema, table and function requests. Look it up for
   * each request instead of keeping it: the lookup resets the idle timer of the Gravitino client in
   * the manager's cache, and returns a catalog bound to a live client after the cache has evicted
   * and closed an earlier one.
   *
   * <p>The lookup does not keep the client alive for the rest of the request. If the cache evicts
   * it while the request runs, by size or by idle time, that request can fail and the next lookup
   * returns a catalog bound to a new client.
   *
   * @return the Gravitino catalog for this Spark catalog's name and identity
   */
  protected Catalog gravitinoCatalog() {
    return gravitinoCatalogManager.getGravitinoCatalogInfo(identity, catalogName);
  }

  /**
   * Loads the current catalog metadata, bypassing the catalog metadata cache.
   *
   * <p>Source catalogs that retain connection settings after initialization use this before an IO
   * operation to prevent an altered Gravitino catalog from silently accessing the old source.
   *
   * @return the current Gravitino catalog for this Spark catalog's name and identity
   */
  protected Catalog refreshGravitinoCatalog() {
    return gravitinoCatalogManager.refreshGravitinoCatalogInfo(identity, catalogName);
  }

  @Override
  public Identifier[] listTables(String[] namespace) throws NoSuchNamespaceException {
    String gravitinoNamespace = getDatabase(namespace);
    try {
      NameIdentifier[] identifiers =
          gravitinoCatalog().asTableCatalog().listTables(Namespace.of(gravitinoNamespace));
      return Arrays.stream(identifiers)
          .map(
              identifier ->
                  Identifier.of(new String[] {getDatabase(identifier)}, identifier.name()))
          .toArray(Identifier[]::new);
    } catch (NoSuchSchemaException e) {
      throw new NoSuchNamespaceException(namespace);
    }
  }

  @Override
  // TableCatalog.createTable(Identifier, StructType, Transform[], Map) is deprecated from Spark 3.4
  // in favor of the Column[] overload. Overriding the deprecated form keeps one implementation that
  // every supported Spark version dispatches to.
  @SuppressWarnings("deprecation")
  public Table createTable(
      Identifier ident, StructType schema, Transform[] transforms, Map<String, String> properties)
      throws TableAlreadyExistsException, NoSuchNamespaceException {
    try {
      validateBeforeTableMutation();
      org.apache.gravitino.rel.Table gravitinoTable =
          createGravitinoTable(ident, schema, transforms, properties);
      org.apache.spark.sql.connector.catalog.Table sparkTable =
          loadSparkTable(ident, gravitinoTable);
      return createSparkTable(
          ident,
          gravitinoTable,
          sparkTable,
          sparkCatalog,
          propertiesConverter,
          sparkTransformConverter,
          sparkTypeConverter);
    } catch (NoSuchSchemaException e) {
      throw new NoSuchNamespaceException(ident.namespace());
    } catch (org.apache.gravitino.exceptions.TableAlreadyExistsException e) {
      throw new TableAlreadyExistsException(ident);
    }
  }

  /**
   * Creates a table in Gravitino and returns the Gravitino table object. Subclasses may call this
   * to create via Gravitino without triggering the default {@code loadSparkTable()} that follows in
   * {@link #createTable}.
   */
  protected org.apache.gravitino.rel.Table createGravitinoTable(
      Identifier ident, StructType schema, Transform[] transforms, Map<String, String> properties)
      throws NoSuchSchemaException, org.apache.gravitino.exceptions.TableAlreadyExistsException {
    NameIdentifier gravitinoIdentifier = NameIdentifier.of(getDatabase(ident), ident.name());
    // Spark stores the table comment in the table properties. Take it out before converting the
    // properties, because it is passed to Gravitino as the comment, not as a table property, and
    // a catalog that accepts no table properties would otherwise refuse it.
    Map<String, String> sparkProperties =
        properties == null ? new HashMap<>() : new HashMap<>(properties);
    String comment = sparkProperties.remove(ConnectorConstants.COMMENT);
    Map<String, String> gravitinoProperties =
        resolveTablePropertiesForCreate(
            propertiesConverter.toGravitinoTableProperties(sparkProperties));
    SparkTypeConverter columnTypeConverter = getSparkTypeConverter(gravitinoProperties);
    boolean supportsDefaults =
        capabilities().contains(TableCatalogCapability.SUPPORT_COLUMN_DEFAULT_VALUE);
    Column[] gravitinoColumns =
        Arrays.stream(schema.fields())
            .map(field -> createGravitinoColumn(field, columnTypeConverter, supportsDefaults))
            .toArray(Column[]::new);

    SparkTransformConverter transformConverter = getSparkTransformConverter(gravitinoProperties);
    DistributionAndSortOrdersInfo distributionAndSortOrdersInfo =
        transformConverter.toGravitinoDistributionAndSortOrders(transforms);
    org.apache.gravitino.rel.expressions.transforms.Transform[] partitionings =
        transformConverter.toGravitinoPartitionings(transforms);

    return gravitinoCatalog()
        .asTableCatalog()
        .createTable(
            gravitinoIdentifier,
            gravitinoColumns,
            comment,
            gravitinoProperties,
            partitionings,
            distributionAndSortOrdersInfo.getDistribution(),
            distributionAndSortOrdersInfo.getSortOrders());
  }

  @Override
  public Table loadTable(Identifier ident) throws NoSuchTableException {
    org.apache.gravitino.rel.Table gravitinoTable;
    try {
      gravitinoTable = loadGravitinoTable(ident);
    } catch (NoSuchTableException e) {
      if (looksLikeDataSourceReference(ident)) {
        // Let Spark's analyzer resolve the path as a DataSource relation.
        throw e;
      }
      // Not a table in Gravitino; try as a view.
      return loadViewAsTable(ident);
    } catch (ForbiddenException e) {
      // Do not load the underlying Spark table here: that load bypasses Gravitino authorization,
      // which the caller is precisely missing. Return a standalone table that carries the failure
      // so RequiredPrivilegesCheck can aggregate and report it during analysis.
      return AuthorizationTable.deny(
          ident.name(),
          String.format("%s.%s.%s", catalogName, getDatabase(ident), ident.name()),
          Sets.newHashSet(Privilege.Name.SELECT_TABLE),
          e);
    }
    Table sparkTable = loadSparkTable(ident, gravitinoTable);
    return createSparkTable(
        ident,
        gravitinoTable,
        sparkTable,
        sparkCatalog,
        propertiesConverter,
        sparkTransformConverter,
        sparkTypeConverter);
  }

  @Override
  public Table loadTable(Identifier ident, Set<TableWritePrivilege> writePrivileges)
      throws NoSuchTableException {
    return loadTableForWriting(ident);
  }

  /**
   * Returns whether an identifier has DataSource path syntax that the Gravitino table API may
   * reject. A real table lookup is always attempted first; this check is used only after that
   * lookup fails, so a table named {@code db."a/b"} keeps precedence over file resolution.
   *
   * <p>Dots are included because relative filenames such as {@code data.parquet} have no path
   * separator. The Gravitino server splits the full name on dots and rejects the resulting name;
   * translating that failure to {@link NoSuchTableException} lets Spark's analyzer fall back to its
   * SQL-on-file resolver.
   */
  @VisibleForTesting
  static boolean looksLikeDataSourceReference(Identifier ident) {
    if (ident.namespace().length != 1) {
      return false;
    }
    String name = ident.name();
    return name.indexOf('.') >= 0 || name.indexOf('/') >= 0 || name.indexOf('\\') >= 0;
  }

  @Override
  public Table alterTable(Identifier ident, TableChange... changes) throws NoSuchTableException {
    if (changes == null || changes.length == 0) {
      // Spark sends no change when every requested change is a no-op, for example DROP COLUMN IF
      // EXISTS on an absent column. There is nothing to apply.
      return loadTable(ident);
    }
    try {
      validateBeforeTableMutation();
      Supplier<Column[]> columns =
          Suppliers.memoize(
                  () -> {
                    // A schema-changing batch needs sequential schema evolution before coercion.
                    // Reject it before any write rather than resolve against stale column types.
                    Preconditions.checkArgument(
                        Arrays.stream(changes)
                            .noneMatch(
                                change ->
                                    change instanceof TableChange.AddColumn
                                        || change instanceof TableChange.DeleteColumn
                                        || change instanceof TableChange.RenameColumn
                                        || change instanceof TableChange.UpdateColumnType),
                        "Timestamp, date, and string defaults cannot be combined with column schema changes");
                    return gravitinoCatalog()
                        .asTableCatalog()
                        .loadTable(NameIdentifier.of(getDatabase(ident), ident.name()))
                        .columns();
                  })
              ::get;
      SparkTableChangeConverter tableChangeConverter = getSparkTableChangeConverter(ident, changes);
      org.apache.gravitino.rel.TableChange[] gravitinoTableChanges =
          Arrays.stream(changes)
              .map(change -> tableChangeConverter.toGravitinoTableChange(change, columns))
              .toArray(org.apache.gravitino.rel.TableChange[]::new);
      invalidateTable(ident);
      org.apache.gravitino.rel.Table gravitinoTable =
          gravitinoCatalog()
              .asTableCatalog()
              .alterTable(
                  NameIdentifier.of(getDatabase(ident), ident.name()), gravitinoTableChanges);
      org.apache.spark.sql.connector.catalog.Table sparkTable =
          loadSparkTable(ident, gravitinoTable);
      return createSparkTable(
          ident,
          gravitinoTable,
          sparkTable,
          sparkCatalog,
          propertiesConverter,
          sparkTransformConverter,
          sparkTypeConverter);
    } catch (org.apache.gravitino.exceptions.NoSuchTableException e) {
      throw new NoSuchTableException(ident);
    }
  }

  @Override
  public boolean dropTable(Identifier ident) {
    invalidateTable(ident);
    return gravitinoCatalog()
        .asTableCatalog()
        .dropTable(NameIdentifier.of(getDatabase(ident), ident.name()));
  }

  @Override
  public boolean purgeTable(Identifier ident) {
    invalidateTable(ident);
    return gravitinoCatalog()
        .asTableCatalog()
        .purgeTable(NameIdentifier.of(getDatabase(ident), ident.name()));
  }

  @Override
  public boolean tableExists(Identifier ident) {
    // Gravitino uses loadTable() to verify table existence, which requires LOAD_TABLE privilege.
    // For CREATE TABLE IF NOT EXISTS operations, users may only have CREATE_TABLE privilege.
    // When ForbiddenException is thrown (lacking LOAD_TABLE privilege), we return false to allow
    // the CREATE TABLE operation to proceed.
    // See: https://github.com/apache/gravitino/issues/9180
    try {
      loadGravitinoTable(ident);
      return true;
    } catch (NoSuchTableException e) {
      if (looksLikeDataSourceReference(ident)) {
        return false;
      }
      // fall through to view check
    } catch (ForbiddenException e) {
      // User lacks LOAD_TABLE privilege, return false to allow CREATE TABLE IF NOT EXISTS
      return false;
    }
    try {
      return gravitinoCatalog()
          .asViewCatalog()
          .viewExists(NameIdentifier.of(getDatabase(ident), ident.name()));
    } catch (UnsupportedOperationException | NoSuchSchemaException e) {
      return false;
    } catch (ForbiddenException e) {
      // Same rationale as the table check above: lacking LOAD_VIEW privilege is treated as
      // non-existence so that CREATE TABLE IF NOT EXISTS can proceed.
      return false;
    }
  }

  @Override
  public void renameTable(Identifier oldIdent, Identifier newIdent)
      throws NoSuchTableException, TableAlreadyExistsException {
    String oldDatabase = getDatabase(oldIdent);
    String newDatabase = getDatabase(newIdent);
    Preconditions.checkArgument(
        newDatabase.equals(oldDatabase), "Doesn't support rename table to different database");
    org.apache.gravitino.rel.TableChange rename =
        org.apache.gravitino.rel.TableChange.rename(newIdent.name());
    try {
      invalidateTable(oldIdent);
      gravitinoCatalog()
          .asTableCatalog()
          .alterTable(NameIdentifier.of(getDatabase(oldIdent), oldIdent.name()), rename);
    } catch (org.apache.gravitino.exceptions.NoSuchTableException e) {
      throw new NoSuchTableException(oldIdent);
    } catch (org.apache.gravitino.exceptions.TableAlreadyExistsException e) {
      // Report it as createTable does, with the exception this method declares.
      throw new TableAlreadyExistsException(newIdent);
    }
  }

  @Override
  public String[][] listNamespaces() throws NoSuchNamespaceException {
    String[] schemas = gravitinoCatalog().asSchemas().listSchemas();
    return Arrays.stream(schemas).map(schema -> new String[] {schema}).toArray(String[][]::new);
  }

  @Override
  public String[][] listNamespaces(String[] namespace) throws NoSuchNamespaceException {
    Preconditions.checkArgument(
        namespace.length == 0,
        "Doesn't support listing namespaces with " + String.join(".", namespace));
    return listNamespaces();
  }

  @Override
  public Map<String, String> loadNamespaceMetadata(String[] namespace)
      throws NoSuchNamespaceException {
    validateNamespace(namespace);
    try {
      Schema schema = gravitinoCatalog().asSchemas().loadSchema(namespace[0]);
      String comment = schema.comment();
      Map<String, String> properties = schema.properties();
      if (comment != null) {
        Map<String, String> propertiesWithComment =
            new HashMap<>(Optional.ofNullable(properties).orElse(new HashMap<>()));
        propertiesWithComment.put(SupportsNamespaces.PROP_COMMENT, comment);
        return propertiesWithComment;
      }
      return properties;
    } catch (NoSuchSchemaException e) {
      throw new NoSuchNamespaceException(namespace);
    }
  }

  @Override
  public void createNamespace(String[] namespace, Map<String, String> metadata)
      throws NamespaceAlreadyExistsException {
    validateNamespace(namespace);
    Map<String, String> properties = new HashMap<>(metadata);
    String comment = properties.remove(SupportsNamespaces.PROP_COMMENT);
    try {
      gravitinoCatalog().asSchemas().createSchema(namespace[0], comment, properties);
    } catch (SchemaAlreadyExistsException e) {
      throw new NamespaceAlreadyExistsException(namespace);
    }
  }

  @Override
  public void alterNamespace(String[] namespace, NamespaceChange... changes)
      throws NoSuchNamespaceException {
    validateNamespace(namespace);
    SchemaChange[] schemaChanges =
        Arrays.stream(changes)
            .map(
                change -> {
                  if (change instanceof SetProperty) {
                    SetProperty setProperty = ((SetProperty) change);
                    return SchemaChange.setProperty(setProperty.property(), setProperty.value());
                  } else {
                    throw new UnsupportedOperationException(
                        String.format(
                            "Unsupported namespace change %s", change.getClass().getName()));
                  }
                })
            .toArray(SchemaChange[]::new);
    try {
      gravitinoCatalog().asSchemas().alterSchema(namespace[0], schemaChanges);
    } catch (NoSuchSchemaException e) {
      throw new NoSuchNamespaceException(namespace);
    }
  }

  @Override
  public boolean dropNamespace(String[] namespace, boolean cascade)
      throws NoSuchNamespaceException, NonEmptyNamespaceException {
    validateNamespace(namespace);
    try {
      return gravitinoCatalog().asSchemas().dropSchema(namespace[0], cascade);
    } catch (NonEmptySchemaException e) {
      // Without cascade, Spark expects NonEmptyNamespaceException so the user knows to retry with
      // cascade. With cascade the user already asked to drop the contents, so a refusal means a
      // hard dependency blocks it; keep the server's reason instead of the misleading "namespace
      // is not empty".
      if (cascade) {
        throw e;
      }
      throw new NonEmptyNamespaceException(namespace);
    }
  }

  /**
   * Loads a Gravitino view as a Spark Table when {@link #loadTable(Identifier)} fails because the
   * object is a view. Subclasses can override {@link #createSparkView} to enable view support. When
   * {@link #supportsSparkViews} is true, a view the caller is denied from loading returns the
   * authorization placeholder instead, as a denied table does.
   *
   * @param ident the identifier to load
   * @return Spark Table wrapping the view, or the authorization placeholder of a denied view
   * @throws NoSuchTableException if no view exists or views are not supported by this catalog
   */
  protected Table loadViewAsTable(Identifier ident) throws NoSuchTableException {
    View gravitinoView;
    try {
      gravitinoView =
          gravitinoCatalog()
              .asViewCatalog()
              .loadView(NameIdentifier.of(getDatabase(ident), ident.name()));
    } catch (ForbiddenException e) {
      // Only a catalog that can read the view reports the denial. The server also denies a name
      // that does not exist when its catalog has no views.
      if (!supportsSparkViews()) {
        throw new NoSuchTableException(ident);
      }
      return AuthorizationTable.deny(
          ident.name(),
          String.format("%s.%s.%s", catalogName, getDatabase(ident), ident.name()),
          Sets.newHashSet(Privilege.Name.SELECT_VIEW),
          e);
    } catch (NoSuchViewException | NoSuchSchemaException | UnsupportedOperationException e) {
      throw new NoSuchTableException(ident);
    }
    // Call sparkCatalog.loadTable directly to surface NoSuchTableException as checked,
    // avoiding the RuntimeException wrapping in loadSparkTable.
    Table sparkTable = sparkCatalog.loadTable(ident);
    return createSparkView(ident, gravitinoView, sparkTable);
  }

  /**
   * Returns whether this catalog reads Gravitino views, so that a denied view lookup is reported as
   * denied rather than as not found. Subclasses that override {@link #createSparkView} must return
   * true.
   *
   * @return true if this catalog reads views
   */
  protected boolean supportsSparkViews() {
    return false;
  }

  /**
   * Creates a catalog-specific Spark Table wrapping a Gravitino view. Subclasses that support views
   * must override this method.
   *
   * @param ident the identifier
   * @param gravitinoView the Gravitino view metadata
   * @param sparkTable the underlying Spark table for IO (view expansion)
   * @return a Spark Table representing the view
   * @throws UnsupportedOperationException if views are not supported by this catalog
   */
  protected Table createSparkView(Identifier ident, View gravitinoView, Table sparkTable) {
    throw new UnsupportedOperationException(
        "View not supported by catalog: " + getDatabase(ident) + "." + ident.name());
  }

  protected org.apache.gravitino.rel.Table loadGravitinoTable(Identifier ident)
      throws NoSuchTableException {
    try {
      String database = getDatabase(ident);
      return gravitinoCatalog()
          .asTableCatalog()
          .loadTable(
              NameIdentifier.of(database, ident.name()),
              Sets.newHashSet(Privilege.Name.SELECT_TABLE));
    } catch (org.apache.gravitino.exceptions.NoSuchTableException | NoSuchSchemaException e) {
      // The server also raises NoSuchSchemaException when the schema is absent. Report it as a
      // missing table so that Spark's IF EXISTS handling (for example DROP TABLE IF EXISTS) works.
      throw new NoSuchTableException(ident);
    } catch (IllegalArgumentException e) {
      if (looksLikeDataSourceReference(ident)) {
        throw new NoSuchTableException(ident);
      }
      throw e;
    }
  }

  protected org.apache.gravitino.rel.Table loadGravitinoTableForWriting(Identifier ident)
      throws NoSuchTableException {
    try {
      String database = getDatabase(ident);
      return gravitinoCatalog()
          .asTableCatalog()
          .loadTable(
              NameIdentifier.of(database, ident.name()),
              Sets.newHashSet(Privilege.Name.MODIFY_TABLE));
    } catch (org.apache.gravitino.exceptions.NoSuchTableException | NoSuchSchemaException e) {
      // The server also raises NoSuchSchemaException when the schema is absent. Report it as a
      // missing table so that Spark's IF EXISTS handling (for example DROP TABLE IF EXISTS) works.
      throw new NoSuchTableException(ident);
    } catch (IllegalArgumentException e) {
      if (looksLikeDataSourceReference(ident)) {
        throw new NoSuchTableException(ident);
      }
      throw e;
    }
  }

  protected String getDatabase(Identifier sparkIdentifier) {
    return getDatabase(sparkIdentifier.namespace());
  }

  /**
   * Get the database name from the namespace array.
   *
   * @param namespace the namespace array
   * @return the database name, or the catalog default namespace if the namespace is empty
   */
  protected String getDatabase(String[] namespace) {
    if (namespace.length == 0) {
      return getCatalogDefaultNamespace();
    }
    validateNamespace(namespace);
    return namespace[0];
  }

  @Override
  public Identifier[] listFunctions(String[] namespace) throws NoSuchNamespaceException {
    String gravitinoNamespace = getDatabase(namespace);
    try {
      Function[] functions =
          gravitinoCatalog()
              .asFunctionCatalog()
              .listFunctionInfos(Namespace.of(gravitinoNamespace));
      // Only list functions that loadFunction can load
      return Arrays.stream(functions)
          .filter(this::hasSparkJavaImplementation)
          .map(f -> Identifier.of(new String[] {gravitinoNamespace}, f.name()))
          .toArray(Identifier[]::new);
    } catch (NoSuchSchemaException e) {
      throw new NoSuchNamespaceException(namespace);
    }
  }

  @Override
  public UnboundFunction loadFunction(Identifier ident) throws NoSuchFunctionException {
    String[] namespace = ident.namespace();
    if (namespace.length == 0) {
      namespace = new String[] {getCatalogDefaultNamespace()};
      ident = Identifier.of(namespace, ident.name());
    }
    validateNamespace(namespace);

    NameIdentifier gravitinoIdentifier = NameIdentifier.of(getDatabase(ident), ident.name());
    try {
      Function function = gravitinoCatalog().asFunctionCatalog().getFunction(gravitinoIdentifier);
      for (FunctionDefinition definition : function.definitions()) {
        for (FunctionImpl impl : definition.impls()) {
          if (!isSparkJavaImplementation(impl)) {
            continue;
          }
          String className = ((JavaImpl) impl).className();
          if (StringUtils.isBlank(className)) {
            continue;
          }
          return instantiateFunction(className, ident);
        }
      }
    } catch (org.apache.gravitino.exceptions.NoSuchFunctionException e) {
      throw new NoSuchFunctionException(ident);
    }
    throw new NoSuchFunctionException(ident);
  }

  protected Table loadTableForWriting(Identifier ident)
      throws NoSuchTableException, ForbiddenException {
    org.apache.gravitino.rel.Table gravitinoTable;
    try {
      gravitinoTable = loadGravitinoTableForWriting(ident);
    } catch (ForbiddenException e) {
      // Do not load the underlying Spark table here: that load bypasses Gravitino authorization,
      // which the caller is precisely missing.
      //
      // Returning an empty-schema placeholder here would let Spark's ResolveOutputRelation reject
      // the write with a column-arity error before RequiredPrivilegesCheck runs, surfacing the
      // wrong failure. Fail now; the error lists only the write target.
      AuthorizationTable denied =
          (AuthorizationTable)
              AuthorizationTable.deny(
                  ident.name(),
                  String.format("%s.%s.%s", catalogName, getDatabase(ident), ident.name()),
                  Sets.newHashSet(Privilege.Name.MODIFY_TABLE),
                  e);
      throw AuthorizationTable.aggregateFailure(Collections.singletonList(denied)).orElse(e);
    }
    org.apache.spark.sql.connector.catalog.Table sparkTable = loadSparkTable(ident, gravitinoTable);
    // Will create a catalog specific table
    return createSparkTable(
        ident,
        gravitinoTable,
        sparkTable,
        sparkCatalog,
        propertiesConverter,
        sparkTransformConverter,
        sparkTypeConverter);
  }

  protected String getCatalogDefaultNamespace() {
    String[] catalogDefaultNamespace = sparkCatalog.defaultNamespace();
    Preconditions.checkArgument(
        catalogDefaultNamespace != null && catalogDefaultNamespace.length == 1,
        "Catalog default namespace is not valid: " + Arrays.toString(catalogDefaultNamespace));
    return catalogDefaultNamespace[0];
  }

  /**
   * Converts a Spark field to a Gravitino column for catalog-specific table creation.
   *
   * @param structField the Spark field
   * @param typeConverter the converter for the table's format
   * @return the converted column, including its comment and nullability
   */
  protected static org.apache.gravitino.rel.Column createGravitinoColumn(
      StructField structField, SparkTypeConverter typeConverter) {
    return createGravitinoColumn(structField, typeConverter, false);
  }

  private static Column createGravitinoColumn(
      StructField structField, SparkTypeConverter typeConverter, boolean supportsDefaults) {
    Type type = typeConverter.toGravitinoType(structField.dataType());
    return Column.of(
        structField.name(),
        type,
        structField.getComment().isEmpty() ? null : structField.getComment().get(),
        structField.nullable(),
        // Spark doesn't support autoIncrement
        false,
        supportsDefaults && structField.getCurrentDefaultValue().isDefined()
            ? SparkTableChangeConverter.convertColumnDefault(
                structField.getCurrentDefaultValue().get(), structField.name(), type)
            : Column.DEFAULT_VALUE_NOT_SET);
  }

  private void validateNamespace(String[] namespace) {
    Preconditions.checkArgument(
        namespace.length == 1,
        "Doesn't support multi level namespaces: " + String.join(".", namespace));
  }

  private String getDatabase(NameIdentifier gravitinoIdentifier) {
    Preconditions.checkArgument(
        gravitinoIdentifier.namespace().length() == 1,
        "Only support 1 level namespace," + gravitinoIdentifier.namespace());
    return gravitinoIdentifier.namespace().level(0);
  }

  private boolean hasSparkJavaImplementation(Function function) {
    for (FunctionDefinition definition : function.definitions()) {
      for (FunctionImpl impl : definition.impls()) {
        if (isSparkJavaImplementation(impl)) {
          return true;
        }
      }
    }
    return false;
  }

  private boolean isSparkJavaImplementation(FunctionImpl impl) {
    return FunctionImpl.RuntimeType.SPARK.equals(impl.runtime()) && impl instanceof JavaImpl;
  }

  private UnboundFunction instantiateFunction(String className, Identifier ident)
      throws NoSuchFunctionException {
    try {
      // Use context classloader to work with Spark's isolated plugin classloaders
      ClassLoader classLoader = Thread.currentThread().getContextClassLoader();
      Class<?> functionClass = Class.forName(className, true, classLoader);
      Object instance = functionClass.getDeclaredConstructor().newInstance();
      if (instance instanceof UnboundFunction) {
        return (UnboundFunction) instance;
      }
    } catch (ReflectiveOperationException e) {
      throw new RuntimeException(
          String.format("Failed to instantiate function class: %s", className), e);
    }
    throw new NoSuchFunctionException(ident);
  }

  /**
   * Loads the underlying Spark table for an identifier.
   *
   * <p>Subclasses that need the Gravitino table for routing must use the passed-in {@code
   * gravitinoTable} rather than fetching it again: every caller of this hook has just obtained it
   * (loaded, created, or altered) for this identifier.
   *
   * @param ident the Spark table identifier
   * @param gravitinoTable the Gravitino table the caller already obtained for this identifier
   * @return the underlying Spark table
   */
  protected Table loadSparkTable(Identifier ident, org.apache.gravitino.rel.Table gravitinoTable) {
    try {
      return sparkCatalog.loadTable(ident);
    } catch (NoSuchTableException e) {
      throw new RuntimeException(
          String.format(
              "Failed to load the real sparkTable: %s",
              String.join(".", getDatabase(ident), ident.name())),
          e);
    }
  }

  /** Returns the properties used to initialize the underlying Spark catalog. */
  protected Map<String, String> initializationProperties(Catalog catalog) {
    Map<String, String> props = propertiesWithSecrets(catalog);
    try {
      Credential[] credentials = catalog.supportsCredentials().getCredentials();
      props.putAll(CredentialInfos.nonExpiringCredentialInfo(credentials));
    } catch (UnsupportedOperationException | NotFoundException e) {
      // Stubs may not implement SupportsCredentials; older servers lack /credentials.
      LOG.debug(
          "Skipping getCredentials while resolving Spark catalog properties: {}", e.toString());
    } catch (RESTException e) {
      LOG.warn(
          "Failed to resolve getCredentials while building Spark catalog properties; continuing"
              + " without static credential info: {}",
          e.toString());
    }
    return props;
  }

  /** Returns a mutable copy of the catalog properties with available secrets resolved. */
  protected static Map<String, String> propertiesWithSecrets(Catalog catalog) {
    Map<String, String> props =
        new HashMap<>(catalog.properties() == null ? Collections.emptyMap() : catalog.properties());
    try {
      Map<String, String> secrets = catalog.supportsSecrets().getSecrets();
      if (secrets != null) {
        props.putAll(secrets);
      }
    } catch (UnsupportedOperationException | NotFoundException e) {
      // Stubs may not implement SupportsSecrets; older servers lack /secrets.
      LOG.debug("Skipping getSecrets while resolving Spark catalog properties: {}", e.toString());
    }
    return props;
  }

  /** Checks whether the initialized Spark catalog can return the result of a table mutation. */
  protected void validateBeforeTableMutation() {}

  @Override
  public void invalidateTable(Identifier ident) {
    sparkCatalog.invalidateTable(ident);
  }
}
