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

import java.util.List;
import javax.annotation.Nullable;
import org.apache.gravitino.storage.relational.po.FilesetLocationPO;
import org.apache.gravitino.storage.relational.po.FilesetPO;
import org.apache.gravitino.storage.relational.po.FilesetVersionPO;
import org.apache.ibatis.annotations.DeleteProvider;
import org.apache.ibatis.annotations.InsertProvider;
import org.apache.ibatis.annotations.Many;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Result;
import org.apache.ibatis.annotations.Results;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.SelectProvider;
import org.apache.ibatis.annotations.UpdateProvider;

/**
 * A MyBatis Mapper for fileset meta operation SQLs.
 *
 * <p>This interface class is a specification defined by MyBatis. It requires this interface class
 * to identify the corresponding SQLs for execution. We can write SQLs in an additional XML file, or
 * write SQLs with annotations in this interface Mapper. See: <a
 * href="https://mybatis.org/mybatis-3/getting-started.html"></a>
 */
public interface FilesetMetaMapper {
  String META_TABLE_NAME = "fileset_meta";

  String VERSION_TABLE_NAME = "fileset_version_info";

  @Results(
      id = "mapToFilesetVersionPO",
      value = {
        @Result(property = "id", column = "id", id = true),
        @Result(property = "metalakeId", column = "version_metalake_id"),
        @Result(property = "catalogId", column = "version_catalog_id"),
        @Result(property = "schemaId", column = "version_schema_id"),
        @Result(property = "filesetId", column = "version_fileset_id"),
        @Result(property = "version", column = "version"),
        @Result(property = "filesetComment", column = "fileset_comment"),
        @Result(property = "properties", column = "properties"),
        @Result(property = "locationName", column = "storage_location_name"),
        @Result(property = "storageLocation", column = "storage_location"),
        @Result(property = "deletedAt", column = "version_deleted_at")
      })
  @Select("SELECT 1") // Dummy SQL to avoid MyBatis error, never be executed
  FilesetVersionPO mapToFilesetVersionPO();

  @Results({
    @Result(property = "filesetId", column = "fileset_id", id = true),
    @Result(property = "filesetName", column = "fileset_name"),
    @Result(property = "metalakeId", column = "metalake_id"),
    @Result(property = "catalogId", column = "catalog_id"),
    @Result(property = "schemaId", column = "schema_id"),
    @Result(property = "type", column = "type"),
    @Result(property = "auditInfo", column = "audit_info"),
    @Result(property = "currentVersion", column = "current_version"),
    @Result(property = "lastVersion", column = "last_version"),
    @Result(property = "occVersion", column = "occ_version"),
    @Result(property = "deletedAt", column = "deleted_at"),
    @Result(
        property = "filesetVersionPOs",
        javaType = List.class,
        column =
            "{id,version_metalake_id,version_catalog_id,version_schema_id,version_fileset_id,version,"
                + "fileset_comment,properties,storage_location_name,storage_location,version_deleted_at}",
        many = @Many(resultMap = "mapToFilesetVersionPO"))
  })
  @SelectProvider(type = FilesetMetaSQLProviderFactory.class, method = "listFilesetPOsBySchemaId")
  List<FilesetPO> listFilesetPOsBySchemaId(@Param("schemaId") Long schemaId);

  @Results({
    @Result(property = "filesetId", column = "fileset_id", id = true),
    @Result(property = "filesetName", column = "fileset_name"),
    @Result(property = "metalakeId", column = "metalake_id"),
    @Result(property = "catalogId", column = "catalog_id"),
    @Result(property = "schemaId", column = "schema_id"),
    @Result(property = "type", column = "type"),
    @Result(property = "auditInfo", column = "audit_info"),
    @Result(property = "currentVersion", column = "current_version"),
    @Result(property = "lastVersion", column = "last_version"),
    @Result(property = "occVersion", column = "occ_version"),
    @Result(property = "deletedAt", column = "deleted_at"),
    @Result(
        property = "filesetVersionPOs",
        javaType = List.class,
        column =
            "{id,version_metalake_id,version_catalog_id,version_schema_id,version_fileset_id,version,"
                + "fileset_comment,properties,storage_location_name,storage_location,version_deleted_at}",
        many = @Many(resultMap = "mapToFilesetVersionPO"))
  })
  @SelectProvider(
      type = FilesetMetaSQLProviderFactory.class,
      method = "listFilesetPOsByFullQualifiedName")
  List<FilesetPO> listFilesetPOsByFullQualifiedName(
      @Param("metalakeName") String metalakeName,
      @Param("catalogName") String catalogName,
      @Param("schemaName") String schemaName);

  @Results({
    @Result(property = "filesetId", column = "fileset_id", id = true),
    @Result(property = "filesetName", column = "fileset_name"),
    @Result(property = "metalakeId", column = "metalake_id"),
    @Result(property = "catalogId", column = "catalog_id"),
    @Result(property = "schemaId", column = "schema_id"),
    @Result(property = "type", column = "type"),
    @Result(property = "auditInfo", column = "audit_info"),
    @Result(property = "currentVersion", column = "current_version"),
    @Result(property = "lastVersion", column = "last_version"),
    @Result(property = "occVersion", column = "occ_version"),
    @Result(property = "deletedAt", column = "deleted_at"),
    @Result(
        property = "filesetVersionPOs",
        javaType = List.class,
        column =
            "{id,version_metalake_id,version_catalog_id,version_schema_id,version_fileset_id,version,"
                + "fileset_comment,properties,storage_location_name,storage_location,version_deleted_at}",
        many = @Many(resultMap = "mapToFilesetVersionPO"))
  })
  @SelectProvider(type = FilesetMetaSQLProviderFactory.class, method = "listFilesetPOsByFilesetIds")
  List<FilesetPO> listFilesetPOsByFilesetIds(@Param("filesetIds") List<Long> filesetIds);

  @SelectProvider(
      type = FilesetMetaSQLProviderFactory.class,
      method = "selectFilesetIdBySchemaIdAndName")
  Long selectFilesetIdBySchemaIdAndName(
      @Param("schemaId") Long schemaId, @Param("filesetName") String name);

  @Results({
    @Result(property = "filesetId", column = "fileset_id", id = true),
    @Result(property = "filesetName", column = "fileset_name"),
    @Result(property = "metalakeId", column = "metalake_id"),
    @Result(property = "catalogId", column = "catalog_id"),
    @Result(property = "schemaId", column = "schema_id"),
    @Result(property = "type", column = "type"),
    @Result(property = "auditInfo", column = "audit_info"),
    @Result(property = "currentVersion", column = "current_version"),
    @Result(property = "lastVersion", column = "last_version"),
    @Result(property = "occVersion", column = "occ_version"),
    @Result(property = "deletedAt", column = "deleted_at"),
    @Result(
        property = "filesetVersionPOs",
        javaType = List.class,
        column =
            "{id,version_metalake_id,version_catalog_id,version_schema_id,version_fileset_id,version,"
                + "fileset_comment,properties,storage_location_name,storage_location,version_deleted_at}",
        many = @Many(resultMap = "mapToFilesetVersionPO"))
  })
  @SelectProvider(
      type = FilesetMetaSQLProviderFactory.class,
      method = "selectFilesetMetaBySchemaIdAndName")
  FilesetPO selectFilesetMetaBySchemaIdAndName(
      @Param("schemaId") Long schemaId, @Param("filesetName") String name);

  @Results({
    @Result(property = "filesetId", column = "fileset_id", id = true),
    @Result(property = "filesetName", column = "fileset_name"),
    @Result(property = "metalakeId", column = "metalake_id"),
    @Result(property = "catalogId", column = "catalog_id"),
    @Result(property = "schemaId", column = "schema_id"),
    @Result(property = "type", column = "type"),
    @Result(property = "auditInfo", column = "audit_info"),
    @Result(property = "currentVersion", column = "current_version"),
    @Result(property = "lastVersion", column = "last_version"),
    @Result(property = "occVersion", column = "occ_version"),
    @Result(property = "deletedAt", column = "deleted_at"),
    @Result(
        property = "filesetVersionPOs",
        javaType = List.class,
        column =
            "{id,version_metalake_id,version_catalog_id,version_schema_id,version_fileset_id,version,"
                + "fileset_comment,properties,storage_location_name,storage_location,version_deleted_at}",
        many = @Many(resultMap = "mapToFilesetVersionPO"))
  })
  @SelectProvider(type = FilesetMetaSQLProviderFactory.class, method = "selectFilesetMetaById")
  FilesetPO selectFilesetMetaById(@Param("filesetId") Long filesetId);

  /**
   * Selects an active fileset metadata row by schema and name in the current transaction.
   *
   * @param schemaId the schema ID
   * @param filesetName the fileset name
   * @return the active fileset metadata, or {@code null} when it does not exist
   */
  @SelectProvider(
      type = FilesetMetaSQLProviderFactory.class,
      method = "selectFilesetMetaBySchemaIdAndNameForUpdate")
  FilesetPO selectFilesetMetaBySchemaIdAndNameForUpdate(
      @Param("schemaId") Long schemaId, @Param("filesetName") String filesetName);

  @Results({
    @Result(property = "filesetId", column = "fileset_id", id = true),
    @Result(property = "filesetName", column = "fileset_name"),
    @Result(property = "metalakeId", column = "metalake_id"),
    @Result(property = "catalogId", column = "catalog_id"),
    @Result(property = "schemaId", column = "schema_id"),
    @Result(property = "type", column = "type"),
    @Result(property = "auditInfo", column = "audit_info"),
    @Result(property = "currentVersion", column = "current_version"),
    @Result(property = "lastVersion", column = "last_version"),
    @Result(property = "occVersion", column = "occ_version"),
    @Result(property = "deletedAt", column = "deleted_at"),
    @Result(
        property = "filesetVersionPOs",
        javaType = List.class,
        column =
            "{id,version_metalake_id,version_catalog_id,version_schema_id,version_fileset_id,version,"
                + "fileset_comment,properties,storage_location_name,storage_location,version_deleted_at}",
        many = @Many(resultMap = "mapToFilesetVersionPO"))
  })
  @SelectProvider(
      type = FilesetMetaSQLProviderFactory.class,
      method = "selectFilesetByFullQualifiedName")
  FilesetPO selectFilesetByFullQualifiedName(
      @Param("metalakeName") String metalakeName,
      @Param("catalogName") String catalogName,
      @Param("schemaName") String schemaName,
      @Param("filesetName") String filesetName);

  @InsertProvider(type = FilesetMetaSQLProviderFactory.class, method = "insertFilesetMeta")
  void insertFilesetMeta(@Param("filesetMeta") FilesetPO filesetPO);

  @UpdateProvider(type = FilesetMetaSQLProviderFactory.class, method = "updateFilesetMeta")
  Integer updateFilesetMeta(
      @Param("newFilesetMeta") FilesetPO newFilesetPO,
      @Param("oldFilesetMeta") FilesetPO oldFilesetPO);

  @UpdateProvider(
      type = FilesetMetaSQLProviderFactory.class,
      method = "softDeleteFilesetMetasByMetalakeId")
  Integer softDeleteFilesetMetasByMetalakeId(@Param("metalakeId") Long metalakeId);

  @UpdateProvider(
      type = FilesetMetaSQLProviderFactory.class,
      method = "softDeleteFilesetMetasByCatalogId")
  Integer softDeleteFilesetMetasByCatalogId(@Param("catalogId") Long catalogId);

  @UpdateProvider(
      type = FilesetMetaSQLProviderFactory.class,
      method = "softDeleteFilesetMetasBySchemaIds")
  Integer softDeleteFilesetMetasBySchemaIds(@Param("schemaIds") List<Long> schemaIds);

  /**
   * Soft-deletes a fileset only if its OCC version has not changed since the caller read it.
   *
   * @param filesetId the fileset ID
   * @param occVersion the OCC version observed by the caller
   * @return the number of deleted rows; zero means the fileset changed or disappeared
   */
  @UpdateProvider(
      type = FilesetMetaSQLProviderFactory.class,
      method = "softDeleteFilesetMetasByFilesetId")
  Integer softDeleteFilesetMetasByFilesetId(
      @Param("filesetId") Long filesetId, @Param("occVersion") Long occVersion);

  @DeleteProvider(
      type = FilesetMetaSQLProviderFactory.class,
      method = "deleteFilesetMetasByLegacyTimeline")
  Integer deleteFilesetMetasByLegacyTimeline(
      @Param("legacyTimeline") Long legacyTimeline, @Param("limit") int limit);

  @Results({
    @Result(property = "filesetId", column = "fileset_id", id = true),
    @Result(property = "filesetName", column = "fileset_name"),
    @Result(property = "metalakeId", column = "metalake_id"),
    @Result(property = "catalogId", column = "catalog_id"),
    @Result(property = "schemaId", column = "schema_id"),
    @Result(property = "type", column = "type"),
    @Result(property = "auditInfo", column = "audit_info"),
    @Result(property = "currentVersion", column = "current_version"),
    @Result(property = "lastVersion", column = "last_version"),
    @Result(property = "occVersion", column = "occ_version"),
    @Result(property = "deletedAt", column = "deleted_at"),
    @Result(
        property = "filesetVersionPOs",
        javaType = List.class,
        column =
            "{id,version_metalake_id,version_catalog_id,version_schema_id,version_fileset_id,version,"
                + "fileset_comment,properties,storage_location_name,storage_location,version_deleted_at}",
        many = @Many(resultMap = "mapToFilesetVersionPO"))
  })
  @SelectProvider(
      type = FilesetMetaSQLProviderFactory.class,
      method = "batchSelectFilesetByIdentifier")
  List<FilesetPO> batchSelectFilesetByIdentifier(
      @Param("metalakeName") String metalakeName,
      @Param("catalogName") String catalogName,
      @Param("schemaName") String schemaName,
      @Param("filesetNames") List<String> filesetNames);

  /**
   * Selects one page of the storage locations of the current fileset versions in a metalake.
   *
   * @param metalakeName the metalake name
   * @param catalogName the catalog to restrict to, or {@code null} for the whole metalake
   * @param schemaName the schema of that catalog to restrict to, or {@code null}
   * @param afterRowId only rows with a greater ID are returned
   * @param limit the maximum number of rows
   * @return the locations in ascending row ID order
   */
  @SelectProvider(type = FilesetMetaSQLProviderFactory.class, method = "listFilesetLocations")
  List<FilesetLocationPO> listFilesetLocations(
      @Param("metalakeName") String metalakeName,
      @Param("catalogName") @Nullable String catalogName,
      @Param("schemaName") @Nullable String schemaName,
      @Param("afterRowId") long afterRowId,
      @Param("limit") int limit);

  /**
   * Selects the storage locations in a metalake whose path may overlap. The result can contain
   * locations that do not overlap, the caller decides with {@code StorageLocationPath}.
   *
   * @param metalakeName the metalake name
   * @param pathPatterns LIKE patterns over the stored location, escaped by {@code SqlLikePattern}
   * @return the candidate locations
   */
  @SelectProvider(type = FilesetMetaSQLProviderFactory.class, method = "listFilesetLocationsByPath")
  List<FilesetLocationPO> listFilesetLocationsByPath(
      @Param("metalakeName") String metalakeName, @Param("pathPatterns") List<String> pathPatterns);

  /**
   * Selects the greatest row ID of the fileset version table.
   *
   * @return the greatest row ID, or 0 if the table is empty
   */
  @SelectProvider(
      type = FilesetMetaSQLProviderFactory.class,
      method = "selectMaxFilesetLocationRowId")
  long selectMaxFilesetLocationRowId();
}
