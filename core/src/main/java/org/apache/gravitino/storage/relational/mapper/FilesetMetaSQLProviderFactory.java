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
import javax.annotation.Nullable;
import org.apache.gravitino.storage.relational.JDBCBackend.JDBCBackendType;
import org.apache.gravitino.storage.relational.mapper.provider.base.FilesetMetaBaseSQLProvider;
import org.apache.gravitino.storage.relational.mapper.provider.postgresql.FilesetMetaPostgreSQLProvider;
import org.apache.gravitino.storage.relational.po.FilesetPO;
import org.apache.gravitino.storage.relational.session.SqlSessionFactoryHelper;
import org.apache.ibatis.annotations.Param;

public class FilesetMetaSQLProviderFactory {
  private static final Map<JDBCBackendType, FilesetMetaBaseSQLProvider>
      FILESET_META_SQL_PROVIDER_MAP =
          ImmutableMap.of(
              JDBCBackendType.MYSQL, new FilesetMetaMySQLProvider(),
              JDBCBackendType.H2, new FilesetMetaH2Provider(),
              JDBCBackendType.POSTGRESQL, new FilesetMetaPostgreSQLProvider());

  public static FilesetMetaBaseSQLProvider getProvider() {
    String databaseId =
        SqlSessionFactoryHelper.getInstance()
            .getSqlSessionFactory()
            .getConfiguration()
            .getDatabaseId();

    JDBCBackendType jdbcBackendType = JDBCBackendType.fromString(databaseId);
    return FILESET_META_SQL_PROVIDER_MAP.get(jdbcBackendType);
  }

  static class FilesetMetaMySQLProvider extends FilesetMetaBaseSQLProvider {}

  static class FilesetMetaH2Provider extends FilesetMetaBaseSQLProvider {}

  public static String listFilesetPOsBySchemaId(@Param("schemaId") Long schemaId) {
    return getProvider().listFilesetPOsBySchemaId(schemaId);
  }

  public static String listFilesetPOsByFullQualifiedName(
      @Param("metalakeName") String metalakeName,
      @Param("catalogName") String catalogName,
      @Param("schemaName") String schemaName) {
    return getProvider().listFilesetPOsByFullQualifiedName(metalakeName, catalogName, schemaName);
  }

  public static String listFilesetPOsByFilesetIds(@Param("filesetIds") List<Long> filesetIds) {
    return getProvider().listFilesetPOsByFilesetIds(filesetIds);
  }

  public static String selectFilesetIdBySchemaIdAndName(
      @Param("schemaId") Long schemaId, @Param("filesetName") String name) {
    return getProvider().selectFilesetIdBySchemaIdAndName(schemaId, name);
  }

  public static String selectFilesetMetaBySchemaIdAndName(
      @Param("schemaId") Long schemaId, @Param("filesetName") String name) {
    return getProvider().selectFilesetMetaBySchemaIdAndName(schemaId, name);
  }

  public static String selectFilesetMetaById(@Param("filesetId") Long filesetId) {
    return getProvider().selectFilesetMetaById(filesetId);
  }

  /**
   * Returns SQL that selects an active fileset metadata row by schema and name.
   *
   * @param schemaId the schema ID
   * @param filesetName the fileset name
   * @return the metadata-only select SQL
   */
  public static String selectFilesetMetaBySchemaIdAndNameForUpdate(
      @Param("schemaId") Long schemaId, @Param("filesetName") String filesetName) {
    return getProvider().selectFilesetMetaBySchemaIdAndNameForUpdate(schemaId, filesetName);
  }

  public static String selectFilesetByFullQualifiedName(
      @Param("metalakeName") String metalakeName,
      @Param("catalogName") String catalogName,
      @Param("schemaName") String schemaName,
      @Param("filesetName") String filesetName) {
    return getProvider()
        .selectFilesetByFullQualifiedName(metalakeName, catalogName, schemaName, filesetName);
  }

  public static String insertFilesetMeta(@Param("filesetMeta") FilesetPO filesetPO) {
    return getProvider().insertFilesetMeta(filesetPO);
  }

  public static String updateFilesetMeta(
      @Param("newFilesetMeta") FilesetPO newFilesetPO,
      @Param("oldFilesetMeta") FilesetPO oldFilesetPO) {
    return getProvider().updateFilesetMeta(newFilesetPO, oldFilesetPO);
  }

  public static String softDeleteFilesetMetasByMetalakeId(@Param("metalakeId") Long metalakeId) {
    return getProvider().softDeleteFilesetMetasByMetalakeId(metalakeId);
  }

  public static String softDeleteFilesetMetasByCatalogId(@Param("catalogId") Long catalogId) {
    return getProvider().softDeleteFilesetMetasByCatalogId(catalogId);
  }

  public static String softDeleteFilesetMetasBySchemaIds(@Param("schemaIds") List<Long> schemaIds) {
    return getProvider().softDeleteFilesetMetasBySchemaIds(schemaIds);
  }

  /**
   * Returns SQL that soft-deletes a fileset by ID and expected version.
   *
   * @param filesetId the fileset ID
   * @param occVersion the OCC version observed by the caller
   * @return the version-checked delete SQL
   */
  public static String softDeleteFilesetMetasByFilesetId(
      @Param("filesetId") Long filesetId, @Param("occVersion") Long occVersion) {
    return getProvider().softDeleteFilesetMetasByFilesetId(filesetId, occVersion);
  }

  public String deleteFilesetMetasByLegacyTimeline(
      @Param("legacyTimeline") Long legacyTimeline, @Param("limit") int limit) {
    return getProvider().deleteFilesetMetasByLegacyTimeline(legacyTimeline, limit);
  }

  public static String batchSelectFilesetByIdentifier(
      @Param("metalakeName") String metalakeName,
      @Param("catalogName") String catalogName,
      @Param("schemaName") String schemaName,
      @Param("filesetNames") List<String> filesetNames) {
    return getProvider()
        .batchSelectFilesetByIdentifier(metalakeName, catalogName, schemaName, filesetNames);
  }

  /**
   * Returns SQL that selects one page of fileset storage locations.
   *
   * @param metalakeName the metalake name
   * @param catalogName the catalog to restrict to, or {@code null}
   * @param schemaName the schema to restrict to, or {@code null}
   * @param afterRowId the exclusive lower bound of the row ID
   * @param limit the maximum number of rows
   * @return the select SQL
   */
  public static String listFilesetLocations(
      @Param("metalakeName") String metalakeName,
      @Param("catalogName") @Nullable String catalogName,
      @Param("schemaName") @Nullable String schemaName,
      @Param("afterRowId") long afterRowId,
      @Param("limit") int limit) {
    return getProvider()
        .listFilesetLocations(metalakeName, catalogName, schemaName, afterRowId, limit);
  }

  /**
   * Returns SQL that selects the fileset storage locations matching any of the path patterns.
   *
   * @param metalakeName the metalake name
   * @param pathPatterns the escaped LIKE patterns
   * @return the select SQL
   */
  public static String listFilesetLocationsByPath(
      @Param("metalakeName") String metalakeName,
      @Param("pathPatterns") List<String> pathPatterns) {
    return getProvider().listFilesetLocationsByPath(metalakeName, pathPatterns);
  }

  /**
   * Returns SQL that selects the greatest row ID of the fileset version table.
   *
   * @return the select SQL
   */
  public static String selectMaxFilesetLocationRowId() {
    return getProvider().selectMaxFilesetLocationRowId();
  }
}
