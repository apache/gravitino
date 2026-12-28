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
package org.apache.gravitino.flink.connector.hive;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import javax.annotation.Nullable;
import org.apache.flink.table.catalog.AbstractCatalog;
import org.apache.flink.table.catalog.CatalogBaseTable;
import org.apache.flink.table.catalog.CatalogPropertiesUtil;
import org.apache.flink.table.catalog.CatalogTable;
import org.apache.flink.table.catalog.CatalogView;
import org.apache.flink.table.catalog.ObjectPath;
import org.apache.flink.table.catalog.ResolvedCatalogBaseTable;
import org.apache.flink.table.catalog.ResolvedCatalogTable;
import org.apache.flink.table.catalog.exceptions.CatalogException;
import org.apache.flink.table.catalog.exceptions.DatabaseNotExistException;
import org.apache.flink.table.catalog.exceptions.TableAlreadyExistException;
import org.apache.flink.table.catalog.exceptions.TableNotExistException;
import org.apache.flink.table.catalog.hive.HiveCatalog;
import org.apache.flink.table.factories.Factory;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.credential.AzureAccountKeyCredential;
import org.apache.gravitino.credential.Credential;
import org.apache.gravitino.credential.CredentialPropertyUtils;
import org.apache.gravitino.credential.OSSSecretKeyCredential;
import org.apache.gravitino.credential.S3SecretKeyCredential;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.exceptions.NoSuchCatalogException;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.exceptions.TableAlreadyExistsException;
import org.apache.gravitino.flink.connector.PartitionConverter;
import org.apache.gravitino.flink.connector.SchemaAndTablePropertiesConverter;
import org.apache.gravitino.flink.connector.catalog.BaseCatalog;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Dialects;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.TableChange;
import org.apache.gravitino.rel.View;
import org.apache.gravitino.rel.expressions.distributions.Distributions;
import org.apache.gravitino.rel.expressions.sorts.SortOrder;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.indexes.Index;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.conf.HiveConf;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The GravitinoHiveCatalog class is an implementation of the BaseCatalog class that is used to
 * proxy the HiveCatalog class. Abstract because {@link #catalogCompat()} differs per Flink version;
 * every concrete, version-specific catalog overrides it.
 */
public abstract class GravitinoHiveCatalog extends BaseCatalog {
  private static final Logger LOG = LoggerFactory.getLogger(GravitinoHiveCatalog.class);

  private HiveCatalog hiveCatalog;

  GravitinoHiveCatalog(
      String catalogName,
      String defaultDatabase,
      Map<String, String> catalogOptions,
      SchemaAndTablePropertiesConverter schemaAndTablePropertiesConverter,
      PartitionConverter partitionConverter,
      @Nullable HiveConf hiveConf,
      @Nullable String hiveVersion) {
    super(
        catalogName,
        catalogOptions,
        defaultDatabase,
        schemaAndTablePropertiesConverter,
        partitionConverter);
    this.hiveCatalog = new HiveCatalog(catalogName, defaultDatabase, hiveConf, hiveVersion);
  }

  public HiveConf getHiveConf() {
    return hiveCatalog.getHiveConf();
  }

  @Override
  public void open() throws CatalogException {
    try {
      applyS3Credential(catalog(), hiveCatalog.getHiveConf());
    } catch (NoSuchCatalogException e) {
      LOG.warn(
          "Catalog '{}' not found in Gravitino during open(); credential injection skipped."
              + " This is expected during CREATE CATALOG.",
          catalogName(),
          e);
    }
    super.open();
  }

  static void applyS3Credential(Catalog catalog, Configuration conf) {
    for (Credential credential : CredentialPropertyUtils.getCredentials(catalog)) {
      if (credential instanceof S3SecretKeyCredential) {
        S3SecretKeyCredential s3 = (S3SecretKeyCredential) credential;
        conf.set("fs.s3a.access.key", s3.accessKeyId());
        conf.set("fs.s3a.secret.key", s3.secretAccessKey());
      } else if (credential instanceof OSSSecretKeyCredential) {
        OSSSecretKeyCredential oss = (OSSSecretKeyCredential) credential;
        conf.set("fs.oss.accessKeyId", oss.accessKeyId());
        conf.set("fs.oss.accessKeySecret", oss.secretAccessKey());
      } else if (credential instanceof AzureAccountKeyCredential) {
        AzureAccountKeyCredential azure = (AzureAccountKeyCredential) credential;
        conf.set(
            String.format("fs.azure.account.key.%s.dfs.core.windows.net", azure.accountName()),
            azure.accountKey());
      } else {
        LOG.warn(
            "Received unrecognized credential type '{}' for Hive catalog, skipping",
            credential.getClass().getName());
      }
    }
  }

  @Override
  public Optional<Factory> getFactory() {
    return hiveCatalog.getFactory();
  }

  @Override
  protected AbstractCatalog realCatalog() {
    return hiveCatalog;
  }

  /** {@inheritDoc} */
  @Override
  protected boolean supportsGenericTables() {
    return true;
  }

  @Override
  public void createTable(ObjectPath tablePath, CatalogBaseTable table, boolean ignoreIfExists)
      throws TableAlreadyExistException, DatabaseNotExistException, CatalogException {
    Preconditions.checkArgument(
        table instanceof ResolvedCatalogBaseTable, "table should be resolved");

    if (table instanceof CatalogView) {
      super.createTable(tablePath, table, ignoreIfExists);
      return;
    }

    if (!FlinkGenericTableUtil.isGenericTableWhenCreate(table.getOptions())) {
      super.createTable(tablePath, table, ignoreIfExists);
      return;
    }

    if (!(table instanceof ResolvedCatalogTable)) {
      throw new CatalogException("Generic table must be a resolved catalog table");
    }
    ResolvedCatalogTable resolvedTable = (ResolvedCatalogTable) table;

    NameIdentifier identifier =
        NameIdentifier.of(tablePath.getDatabaseName(), tablePath.getObjectName());
    Map<String, String> properties = toGravitinoGenericTableProperties(resolvedTable);

    try {
      catalog()
          .asTableCatalog()
          .createTable(
              identifier,
              new Column[0],
              table.getComment(),
              properties,
              new Transform[0],
              Distributions.NONE,
              new SortOrder[0],
              new Index[0]);
    } catch (NoSuchSchemaException e) {
      throw new DatabaseNotExistException(catalogName(), tablePath.getDatabaseName(), e);
    } catch (TableAlreadyExistsException e) {
      if (!ignoreIfExists) {
        throw new TableAlreadyExistException(catalogName(), tablePath, e);
      }
    } catch (Exception e) {
      throw new CatalogException(e);
    }
  }

  @Override
  public CatalogBaseTable getTable(ObjectPath tablePath)
      throws TableNotExistException, CatalogException {
    try {
      Table table =
          catalog()
              .asTableCatalog()
              .loadTable(NameIdentifier.of(tablePath.getDatabaseName(), tablePath.getObjectName()));
      if (FlinkGenericTableUtil.isGenericTableWhenLoad(table.properties())) {
        return toFlinkGenericTable(table);
      }
      return super.toFlinkTable(table, tablePath);
    } catch (NoSuchTableException | NoSuchSchemaException e) {
      // Fall through to check views. A missing schema means the table does not exist.
    } catch (ForbiddenException e) {
      throw new CatalogException(e);
    } catch (Exception e) {
      LOG.warn("Failed to load table {} from catalog {}", tablePath, catalogName(), e);
      throw new CatalogException(e);
    }

    return loadViewOrThrow(tablePath);
  }

  /** {@inheritDoc} */
  @Override
  protected CatalogView toFlinkView(ObjectPath tablePath, View view) {
    CatalogView result = super.toFlinkView(view);
    if (view.sqlFor(Dialects.FLINK).isPresent() || !view.sqlFor(Dialects.HIVE).isPresent()) {
      return result;
    }

    // Flink parses the expanded query. Hive may have qualified and quoted identifiers there
    // that are reserved words in Flink, while Gravitino exposes only the original Hive SQL.
    CatalogBaseTable nativeTable;
    try {
      nativeTable = realCatalog().getTable(tablePath);
    } catch (TableNotExistException | CatalogException e) {
      LOG.debug("Could not load expanded Hive view query for {}", tablePath, e);
      return result;
    }
    if (!(nativeTable instanceof CatalogView)) {
      return result;
    }

    CatalogView nativeView = (CatalogView) nativeTable;
    String expanded = nativeView.getExpandedQuery();
    // Do not combine definitions if the view changed between the two lookups.
    if (!result.getOriginalQuery().equals(nativeView.getOriginalQuery())
        || expanded == null
        || expanded.trim().isEmpty()) {
      return result;
    }
    return CatalogView.of(
        result.getUnresolvedSchema(),
        result.getComment(),
        result.getOriginalQuery(),
        expanded,
        result.getOptions());
  }

  @Override
  public void alterTable(ObjectPath tablePath, CatalogBaseTable newTable, boolean ignoreIfNotExists)
      throws TableNotExistException, CatalogException {
    if (newTable instanceof CatalogView) {
      super.alterTable(tablePath, newTable, ignoreIfNotExists);
      return;
    }
    Table table = loadGravitinoTable(tablePath, ignoreIfNotExists);
    if (table == null) {
      return;
    }
    if (!FlinkGenericTableUtil.isGenericTableWhenLoad(table.properties())) {
      super.alterTable(tablePath, newTable, ignoreIfNotExists);
      return;
    }
    if (!(newTable instanceof ResolvedCatalogTable)) {
      throw new CatalogException("Generic table must be a resolved catalog table");
    }
    // For generic tables, we re-serialize the entire table schema and partition keys into
    // flink.* properties, so the individual tableChanges are not needed. The newTable
    // parameter contains the final state after applying all changes.
    applyGenericTableAlter(tablePath, table, (ResolvedCatalogTable) newTable);
  }

  @Override
  public void alterTable(
      ObjectPath tablePath,
      CatalogBaseTable newTable,
      java.util.List<org.apache.flink.table.catalog.TableChange> tableChanges,
      boolean ignoreIfNotExists)
      throws TableNotExistException, CatalogException {
    if (newTable instanceof CatalogView) {
      super.alterTable(tablePath, newTable, tableChanges, ignoreIfNotExists);
      return;
    }
    Table table = loadGravitinoTable(tablePath, ignoreIfNotExists);
    if (table == null) {
      return;
    }
    if (!FlinkGenericTableUtil.isGenericTableWhenLoad(table.properties())) {
      super.alterTable(tablePath, newTable, tableChanges, ignoreIfNotExists);
      return;
    }
    if (!(newTable instanceof ResolvedCatalogTable)) {
      throw new CatalogException("Generic table must be a resolved catalog table");
    }
    applyGenericTableAlter(tablePath, table, (ResolvedCatalogTable) newTable);
  }

  private Table loadGravitinoTable(ObjectPath tablePath, boolean ignoreIfNotExists)
      throws TableNotExistException, CatalogException {
    try {
      return catalog()
          .asTableCatalog()
          .loadTable(NameIdentifier.of(tablePath.getDatabaseName(), tablePath.getObjectName()));
    } catch (NoSuchTableException | NoSuchSchemaException e) {
      if (!ignoreIfNotExists) {
        throw new TableNotExistException(catalogName(), tablePath, e);
      }
      return null;
    } catch (Exception e) {
      throw new CatalogException(e);
    }
  }

  @VisibleForTesting
  void applyGenericTableAlter(
      ObjectPath tablePath, Table existingTable, ResolvedCatalogTable newTable)
      throws TableNotExistException, CatalogException {
    NameIdentifier identifier =
        NameIdentifier.of(tablePath.getDatabaseName(), tablePath.getObjectName());
    Map<String, String> updatedProperties = toGravitinoGenericTableProperties(newTable);
    Map<String, String> currentProperties =
        existingTable.properties() == null ? Collections.emptyMap() : existingTable.properties();

    List<TableChange> changes = new ArrayList<>();
    if (!Objects.equals(existingTable.comment(), newTable.getComment())) {
      changes.add(TableChange.updateComment(newTable.getComment()));
    }

    currentProperties.keySet().stream()
        .filter(
            key ->
                (key.startsWith(CatalogPropertiesUtil.FLINK_PROPERTY_PREFIX)
                        || CatalogPropertiesUtil.IS_GENERIC.equals(key))
                    && !updatedProperties.containsKey(key))
        .forEach(key -> changes.add(TableChange.removeProperty(key)));

    updatedProperties.forEach(
        (key, value) -> {
          String currentValue = currentProperties.get(key);
          if (!value.equals(currentValue)) {
            changes.add(TableChange.setProperty(key, value));
          }
        });

    // When the resolved table is identical to the existing one (for example, re-applying the same
    // options), no TableChange is produced. Skip the alter call in that case: Gravitino's
    // TableUpdatesRequest.validate rejects an empty update list with "updates must not be empty",
    // and a no-op alter should succeed rather than fail.
    if (changes.isEmpty()) {
      return;
    }

    try {
      catalog().asTableCatalog().alterTable(identifier, changes.toArray(new TableChange[0]));
    } catch (NoSuchTableException e) {
      throw new TableNotExistException(catalogName(), tablePath, e);
    } catch (Exception e) {
      throw new CatalogException(e);
    }
  }

  protected Map<String, String> toGravitinoGenericTableProperties(
      ResolvedCatalogTable resolvedTable) {
    return FlinkGenericTableUtil.toGravitinoGenericTableProperties(resolvedTable, catalogCompat());
  }

  protected CatalogTable toFlinkGenericTable(Table table) {
    return FlinkGenericTableUtil.toFlinkGenericTable(table, catalogCompat());
  }
}
