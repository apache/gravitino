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
package org.apache.gravitino.storage.relational.mapper;

import com.google.common.collect.ImmutableMap;
import java.util.List;
import java.util.Map;
import org.apache.gravitino.storage.relational.JDBCBackend.JDBCBackendType;
import org.apache.gravitino.storage.relational.mapper.provider.base.TableMetaBaseSQLProvider;
import org.apache.gravitino.storage.relational.mapper.provider.postgresql.TableMetaPostgreSQLProvider;
import org.apache.gravitino.storage.relational.po.TablePO;
import org.apache.gravitino.storage.relational.session.SqlSessionFactoryHelper;
import org.apache.ibatis.annotations.Param;

public class TableMetaSQLProviderFactory {

  private static final Map<JDBCBackendType, TableMetaBaseSQLProvider> TABLE_META_SQL_PROVIDER_MAP =
      ImmutableMap.of(
          JDBCBackendType.MYSQL, new TableMetaMySQLProvider(),
          JDBCBackendType.H2, new TableMetaH2Provider(),
          JDBCBackendType.POSTGRESQL, new TableMetaPostgreSQLProvider());

  public static TableMetaBaseSQLProvider getProvider() {
    String databaseId =
        SqlSessionFactoryHelper.getInstance()
            .getSqlSessionFactory()
            .getConfiguration()
            .getDatabaseId();

    JDBCBackendType jdbcBackendType = JDBCBackendType.fromString(databaseId);
    return TABLE_META_SQL_PROVIDER_MAP.get(jdbcBackendType);
  }

  static class TableMetaMySQLProvider extends TableMetaBaseSQLProvider {}

  static class TableMetaH2Provider extends TableMetaBaseSQLProvider {}

  public static String listTablePOsBySchemaId(@Param("schemaId") Long schemaId) {
    return getProvider().listTablePOsBySchemaId(schemaId);
  }

  public static String listTablePOsByTableIds(@Param("tableIds") List<Long> tableIds) {
    return getProvider().listTablePOsByTableIds(tableIds);
  }

  public static String listTablePOsByFullQualifiedName(
      @Param("metalakeName") String metalakeName,
      @Param("catalogName") String catalogName,
      @Param("schemaName") String schemaName) {
    return getProvider().listTablePOsByFullQualifiedName(metalakeName, catalogName, schemaName);
  }

  public static String selectTableIdBySchemaIdAndName(
      @Param("schemaId") Long schemaId, @Param("tableName") String name) {
    return getProvider().selectTableIdBySchemaIdAndName(schemaId, name);
  }

  public static String selectTableMetaBySchemaIdAndName(
      @Param("schemaId") Long schemaId, @Param("tableName") String name) {
    return getProvider().selectTableMetaBySchemaIdAndName(schemaId, name);
  }

  public static String selectTableByFullQualifiedName(
      @Param("metalakeName") String metalakeName,
      @Param("catalogName") String catalogName,
      @Param("schemaName") String schemaName,
      @Param("tableName") String tableName) {
    return getProvider()
        .selectTableByFullQualifiedName(metalakeName, catalogName, schemaName, tableName);
  }

  public static String selectTableMetaById(@Param("tableId") Long tableId) {
    return getProvider().selectTableMetaById(tableId);
  }

  /**
   * Returns SQL that selects and exclusively locks an active table metadata row.
   *
   * @param tableId the table ID
   * @return the locking select SQL
   */
  public static String selectTableMetaByIdForUpdate(@Param("tableId") Long tableId) {
    return getProvider().selectTableMetaByIdForUpdate(tableId);
  }

  public static String insertTableMeta(@Param("tableMeta") TablePO tablePO) {
    return getProvider().insertTableMeta(tablePO);
  }

  public static String insertTableMetaOnDuplicateKeyUpdate(@Param("tableMeta") TablePO tablePO) {
    return getProvider().insertTableMetaOnDuplicateKeyUpdate(tablePO);
  }

  public static String updateTableMeta(
      @Param("newTableMeta") TablePO newTablePO,
      @Param("oldTableMeta") TablePO oldTablePO,
      @Param("newSchemaId") Long newSchemaId) {
    return getProvider().updateTableMeta(newTablePO, oldTablePO, newSchemaId);
  }

  /**
   * Soft-deletes an observed table registration in the same catalog lifetime.
   *
   * @param tableId the stable external identity
   * @param currentVersion the observed row version
   * @param catalogId the observed parent catalog identity
   * @param schemaId the observed parent schema identity
   * @param tableName the observed table name
   * @return the guarded soft-delete SQL
   */
  public static String softDeleteTableMetasByTableId(
      @Param("tableId") Long tableId,
      @Param("currentVersion") Long currentVersion,
      @Param("catalogId") Long catalogId,
      @Param("schemaId") Long schemaId,
      @Param("tableName") String tableName) {
    return getProvider()
        .softDeleteTableMetasByTableId(tableId, currentVersion, catalogId, schemaId, tableName);
  }

  public static String softDeleteTableMetasByMetalakeId(@Param("metalakeId") Long metalakeId) {
    return getProvider().softDeleteTableMetasByMetalakeId(metalakeId);
  }

  public static String softDeleteTableMetasByCatalogId(@Param("catalogId") Long catalogId) {
    return getProvider().softDeleteTableMetasByCatalogId(catalogId);
  }

  public static String softDeleteTableMetasBySchemaIds(@Param("schemaIds") List<Long> schemaIds) {
    return getProvider().softDeleteTableMetasBySchemaIds(schemaIds);
  }

  public static String deleteTableMetasByLegacyTimeline(
      @Param("legacyTimeline") Long legacyTimeline, @Param("limit") int limit) {
    return getProvider().deleteTableMetasByLegacyTimeline(legacyTimeline, limit);
  }

  public static String batchSelectTableByIdentifier(
      @Param("schemaId") Long schemaId, @Param("tableNames") List<String> tableNames) {
    return getProvider().batchSelectTableByIdentifier(schemaId, tableNames);
  }

  /**
   * Returns the single-statement table snapshot SQL for a schema ID and name.
   *
   * @param schemaId the parent schema ID
   * @param tableName the table name
   * @return the aggregate select SQL
   */
  public static String selectTableWithColumnsBySchemaIdAndName(
      @Param("schemaId") Long schemaId, @Param("tableName") String tableName) {
    return getProvider().selectTableWithColumnsBySchemaIdAndName(schemaId, tableName);
  }

  /**
   * Returns the single-statement table snapshot SQL for several tables of one schema.
   *
   * @param schemaId the parent schema ID
   * @param tableNames the table names
   * @return the aggregate select SQL
   */
  public static String batchSelectTableWithColumnsByIdentifier(
      @Param("schemaId") Long schemaId, @Param("tableNames") List<String> tableNames) {
    return getProvider().batchSelectTableWithColumnsByIdentifier(schemaId, tableNames);
  }

  /**
   * Returns the single-statement table snapshot SQL for a full name.
   *
   * @param metalakeName the metalake name
   * @param catalogName the catalog name
   * @param schemaName the physical schema name
   * @param tableName the table name
   * @return the aggregate select SQL
   */
  public static String selectTableWithColumnsByFullQualifiedName(
      @Param("metalakeName") String metalakeName,
      @Param("catalogName") String catalogName,
      @Param("schemaName") String schemaName,
      @Param("tableName") String tableName) {
    return getProvider()
        .selectTableWithColumnsByFullQualifiedName(
            metalakeName, catalogName, schemaName, tableName);
  }
}
