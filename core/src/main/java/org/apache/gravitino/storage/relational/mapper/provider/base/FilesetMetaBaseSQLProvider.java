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

package org.apache.gravitino.storage.relational.mapper.provider.base;

import static org.apache.gravitino.storage.relational.mapper.FilesetMetaMapper.META_TABLE_NAME;
import static org.apache.gravitino.storage.relational.mapper.FilesetMetaMapper.VERSION_TABLE_NAME;

import java.util.List;
import java.util.Objects;
import javax.annotation.Nullable;
import org.apache.gravitino.storage.relational.mapper.CatalogMetaMapper;
import org.apache.gravitino.storage.relational.mapper.MetalakeMetaMapper;
import org.apache.gravitino.storage.relational.mapper.SchemaMetaMapper;
import org.apache.gravitino.storage.relational.mapper.provider.DatabaseTimeSQL;
import org.apache.gravitino.storage.relational.po.FilesetPO;
import org.apache.gravitino.storage.relational.utils.SqlLikePattern;
import org.apache.ibatis.annotations.Param;

public class FilesetMetaBaseSQLProvider {

  public String listFilesetPOsBySchemaId(@Param("schemaId") Long schemaId) {
    return "SELECT fm.fileset_id, fm.fileset_name, fm.metalake_id, fm.catalog_id, fm.schema_id,"
        + " fm.type, fm.audit_info, fm.current_version, fm.last_version, fm.occ_version,"
        + " fm.deleted_at,"
        + " vi.id, vi.metalake_id as version_metalake_id, vi.catalog_id as version_catalog_id,"
        + " vi.schema_id as version_schema_id, vi.fileset_id as version_fileset_id,"
        + " vi.version, vi.fileset_comment, vi.properties, vi.storage_location_name, vi.storage_location,"
        + " vi.deleted_at as version_deleted_at"
        + " FROM "
        + META_TABLE_NAME
        + " fm INNER JOIN "
        + VERSION_TABLE_NAME
        + " vi ON fm.fileset_id = vi.fileset_id AND fm.current_version = vi.version"
        + " WHERE fm.schema_id = #{schemaId} AND fm.deleted_at = 0 AND vi.deleted_at = 0";
  }

  public String listFilesetPOsByFullQualifiedName(
      @Param("metalakeName") String metalakeName,
      @Param("catalogName") String catalogName,
      @Param("schemaName") String schemaName) {
    return """
        SELECT
            mm.metalake_id,
            cm.catalog_id,
            sm.schema_id,
            vi.fileset_id,
            fm.fileset_name,
            fm.type,
            fm.audit_info,
            fm.current_version,
            fm.last_version,
            fm.occ_version,
            fm.deleted_at,
            vi.id,
            vi.metalake_id as version_metalake_id,
            vi.catalog_id as version_catalog_id,
            vi.schema_id as version_schema_id,
            vi.fileset_id as version_fileset_id,
            vi.version,
            vi.fileset_comment,
            vi.properties,
            vi.storage_location_name,
            vi.storage_location,
            vi.deleted_at as version_deleted_at
        FROM
            %s mm
        INNER JOIN
            %s cm ON mm.metalake_id = cm.metalake_id
            AND cm.catalog_name = #{catalogName}
            AND cm.deleted_at = 0
        LEFT JOIN
            %s sm ON cm.catalog_id = sm.catalog_id
            AND sm.schema_name = #{schemaName}
            AND sm.deleted_at = 0
        LEFT JOIN
            %s fm ON sm.schema_id = fm.schema_id
            AND fm.deleted_at = 0
        LEFT JOIN
            %s vi ON fm.fileset_id = vi.fileset_id
            AND fm.current_version = vi.version
            AND vi.deleted_at = 0
        WHERE
            mm.metalake_name = #{metalakeName}
            AND mm.deleted_at = 0;
            """
        .formatted(
            MetalakeMetaMapper.TABLE_NAME,
            CatalogMetaMapper.TABLE_NAME,
            SchemaMetaMapper.TABLE_NAME,
            META_TABLE_NAME,
            VERSION_TABLE_NAME);
  }

  public String selectFilesetIdBySchemaIdAndName(
      @Param("schemaId") Long schemaId, @Param("filesetName") String name) {
    return "SELECT fileset_id as filesetId FROM "
        + META_TABLE_NAME
        + " WHERE schema_id = #{schemaId} AND fileset_name = #{filesetName}"
        + " AND deleted_at = 0";
  }

  public String listFilesetPOsByFilesetIds(@Param("filesetIds") List<Long> filesetIds) {
    return "<script>"
        + "SELECT fm.fileset_id, fm.fileset_name, fm.metalake_id, fm.catalog_id, fm.schema_id,"
        + " fm.type, fm.audit_info, fm.current_version, fm.last_version, fm.occ_version,"
        + " fm.deleted_at,"
        + " vi.id, vi.metalake_id as version_metalake_id, vi.catalog_id as version_catalog_id,"
        + " vi.schema_id as version_schema_id, vi.fileset_id as version_fileset_id,"
        + " vi.version, vi.fileset_comment, vi.properties, vi.storage_location_name, vi.storage_location,"
        + " vi.deleted_at as version_deleted_at"
        + " FROM "
        + META_TABLE_NAME
        + " fm INNER JOIN "
        + VERSION_TABLE_NAME
        + " vi ON fm.fileset_id = vi.fileset_id AND fm.current_version = vi.version"
        + " WHERE fm.fileset_id IN ("
        + "<foreach collection='filesetIds' item='filesetId' separator=','>"
        + "#{filesetId}"
        + "</foreach>"
        + ") "
        + " AND fm.deleted_at = 0 AND vi.deleted_at = 0"
        + "</script>";
  }

  public String selectFilesetMetaBySchemaIdAndName(
      @Param("schemaId") Long schemaId, @Param("filesetName") String name) {
    return "SELECT fm.fileset_id, fm.fileset_name, fm.metalake_id, fm.catalog_id, fm.schema_id,"
        + " fm.type, fm.audit_info, fm.current_version, fm.last_version, fm.occ_version,"
        + " fm.deleted_at,"
        + " vi.id, vi.metalake_id as version_metalake_id, vi.catalog_id as version_catalog_id,"
        + " vi.schema_id as version_schema_id, vi.fileset_id as version_fileset_id,"
        + " vi.version, vi.fileset_comment, vi.properties, vi.storage_location_name, vi.storage_location,"
        + " vi.deleted_at as version_deleted_at"
        + " FROM "
        + META_TABLE_NAME
        + " fm INNER JOIN "
        + VERSION_TABLE_NAME
        + " vi ON fm.fileset_id = vi.fileset_id AND fm.current_version = vi.version"
        + " WHERE fm.schema_id = #{schemaId} AND fm.fileset_name = #{filesetName}"
        + " AND fm.deleted_at = 0 AND vi.deleted_at = 0";
  }

  public String selectFilesetByFullQualifiedName(
      @Param("metalakeName") String metalakeName,
      @Param("catalogName") String catalogName,
      @Param("schemaName") String schemaName,
      @Param("filesetName") String filesetName) {
    return """
        SELECT
            mm.metalake_id,
            cm.catalog_id,
            sm.schema_id,
            vi.fileset_id,
            fm.fileset_name,
            fm.type,
            fm.audit_info,
            fm.current_version,
            fm.last_version,
            fm.occ_version,
            fm.deleted_at,
            vi.id,
            vi.metalake_id as version_metalake_id,
            vi.catalog_id as version_catalog_id,
            vi.schema_id as version_schema_id,
            vi.fileset_id as version_fileset_id,
            vi.version,
            vi.fileset_comment,
            vi.properties,
            vi.storage_location_name,
            vi.storage_location,
            vi.deleted_at as version_deleted_at
        FROM
            %s mm
        INNER JOIN
            %s cm ON mm.metalake_id = cm.metalake_id
            AND cm.catalog_name = #{catalogName}
            AND cm.deleted_at = 0
        LEFT JOIN
            %s sm ON cm.catalog_id = sm.catalog_id
            AND sm.schema_name = #{schemaName}
            AND sm.deleted_at = 0
        LEFT JOIN
            %s fm ON sm.schema_id = fm.schema_id
            AND fm.fileset_name = #{filesetName}
            AND fm.deleted_at = 0
        LEFT JOIN
            %s vi ON fm.fileset_id = vi.fileset_id
            AND fm.current_version = vi.version
            AND vi.deleted_at = 0
        WHERE
            mm.metalake_name = #{metalakeName}
            AND mm.deleted_at = 0;
            """
        .formatted(
            MetalakeMetaMapper.TABLE_NAME,
            CatalogMetaMapper.TABLE_NAME,
            SchemaMetaMapper.TABLE_NAME,
            META_TABLE_NAME,
            VERSION_TABLE_NAME);
  }

  public String selectFilesetMetaById(@Param("filesetId") Long filesetId) {
    return "SELECT fm.fileset_id, fm.fileset_name, fm.metalake_id, fm.catalog_id, fm.schema_id,"
        + " fm.type, fm.audit_info, fm.current_version, fm.last_version, fm.occ_version,"
        + " fm.deleted_at,"
        + " vi.id, vi.metalake_id as version_metalake_id, vi.catalog_id as version_catalog_id,"
        + " vi.schema_id as version_schema_id, vi.fileset_id as version_fileset_id,"
        + " vi.version, vi.fileset_comment, vi.properties, vi.storage_location_name, vi.storage_location,"
        + " vi.deleted_at as version_deleted_at"
        + " FROM "
        + META_TABLE_NAME
        + " fm INNER JOIN "
        + VERSION_TABLE_NAME
        + " vi ON fm.fileset_id = vi.fileset_id AND fm.current_version = vi.version"
        + " WHERE fm.fileset_id = #{filesetId}"
        + " AND fm.deleted_at = 0 AND vi.deleted_at = 0";
  }

  /**
   * Returns the active fileset metadata row selected by its natural key.
   *
   * <p>An overwrite may match the natural key instead of the incoming ID. The overwrite locks the
   * stored row with this select, then updates it in place, keeping the stored ID.
   *
   * @param schemaId the schema ID
   * @param filesetName the fileset name
   * @return the metadata-only select SQL
   */
  public String selectFilesetMetaBySchemaIdAndNameForUpdate(
      @Param("schemaId") Long schemaId, @Param("filesetName") String filesetName) {
    return "SELECT fileset_id as filesetId, fileset_name as filesetName,"
        + " metalake_id as metalakeId, catalog_id as catalogId, schema_id as schemaId,"
        + " type as type, audit_info as auditInfo,"
        + " current_version as currentVersion, last_version as lastVersion,"
        + " occ_version as occVersion, deleted_at as deletedAt"
        + " FROM "
        + META_TABLE_NAME
        + " WHERE schema_id = #{schemaId} AND fileset_name = #{filesetName}"
        + " AND deleted_at = 0 FOR UPDATE";
  }

  public String insertFilesetMeta(@Param("filesetMeta") FilesetPO filesetPO) {
    return "INSERT INTO "
        + META_TABLE_NAME
        + " (fileset_id, fileset_name, metalake_id,"
        + " catalog_id, schema_id, type, audit_info,"
        + " current_version, last_version, occ_version, deleted_at)"
        + " VALUES ("
        + " #{filesetMeta.filesetId},"
        + " #{filesetMeta.filesetName},"
        + " #{filesetMeta.metalakeId},"
        + " #{filesetMeta.catalogId},"
        + " #{filesetMeta.schemaId},"
        + " #{filesetMeta.type},"
        + " #{filesetMeta.auditInfo},"
        + " #{filesetMeta.currentVersion},"
        + " #{filesetMeta.lastVersion},"
        + " #{filesetMeta.occVersion},"
        + " #{filesetMeta.deletedAt}"
        + " )";
  }

  /**
   * Returns SQL that updates a fileset only while its OCC version is unchanged, and, when the alter
   * allocates a new snapshot, only while that snapshot version is free.
   *
   * <p>{@code occ_version} is the concurrency token, so payload, name, and audit columns are
   * deliberately excluded from the predicate. This also detects change-then-change-back races that
   * a full-row comparison would miss.
   *
   * <p>The snapshot check detects rows affected by the legacy overwrite bug without requiring a
   * separate {@code MAX(version)} query on every normal alter. It is appended only when the alter
   * moves {@code current_version}: an alter that changes nothing the version table stores keeps
   * that column where it is, and the snapshot it points at is supposed to exist, so the check would
   * reject every such alter.
   *
   * @param newFilesetPO the new fileset values
   * @param oldFilesetPO the fileset values and version observed by the caller
   * @return the version-checked update SQL
   */
  public String updateFilesetMeta(
      @Param("newFilesetMeta") FilesetPO newFilesetPO,
      @Param("oldFilesetMeta") FilesetPO oldFilesetPO) {
    String sql =
        "UPDATE "
            + META_TABLE_NAME
            + " SET fileset_name = #{newFilesetMeta.filesetName},"
            + " metalake_id = #{newFilesetMeta.metalakeId},"
            + " catalog_id = #{newFilesetMeta.catalogId},"
            + " schema_id = #{newFilesetMeta.schemaId},"
            + " type = #{newFilesetMeta.type},"
            + " audit_info = #{newFilesetMeta.auditInfo},"
            + " current_version = #{newFilesetMeta.currentVersion},"
            + " last_version = #{newFilesetMeta.lastVersion},"
            + " occ_version = #{newFilesetMeta.occVersion},"
            + " deleted_at = #{newFilesetMeta.deletedAt}"
            + " WHERE fileset_id = #{oldFilesetMeta.filesetId}"
            + " AND occ_version = #{oldFilesetMeta.occVersion}"
            + " AND deleted_at = 0";
    if (!Objects.equals(newFilesetPO.getCurrentVersion(), oldFilesetPO.getCurrentVersion())) {
      sql +=
          " AND NOT EXISTS (SELECT 1 FROM "
              + VERSION_TABLE_NAME
              + " fv WHERE fv.fileset_id = #{oldFilesetMeta.filesetId}"
              + " AND fv.version >= #{newFilesetMeta.currentVersion}"
              + " AND fv.deleted_at = 0)";
    }
    return sql;
  }

  public String softDeleteFilesetMetasByMetalakeId(@Param("metalakeId") Long metalakeId) {
    return "UPDATE "
        + META_TABLE_NAME
        + " SET deleted_at = "
        + DatabaseTimeSQL.MYSQL
        + " WHERE metalake_id = #{metalakeId} AND deleted_at = 0";
  }

  public String softDeleteFilesetMetasByCatalogId(@Param("catalogId") Long catalogId) {
    return "UPDATE "
        + META_TABLE_NAME
        + " SET deleted_at = "
        + DatabaseTimeSQL.MYSQL
        + " WHERE catalog_id = #{catalogId} AND deleted_at = 0";
  }

  public String softDeleteFilesetMetasBySchemaIds(@Param("schemaIds") List<Long> schemaIds) {
    return "<script>"
        + "UPDATE "
        + META_TABLE_NAME
        + " SET deleted_at = "
        + DatabaseTimeSQL.MYSQL
        + " WHERE schema_id IN ("
        + "<foreach collection='schemaIds' item='schemaId' separator=','>"
        + "#{schemaId}"
        + "</foreach>"
        + ") AND deleted_at = 0"
        + "</script>";
  }

  /**
   * Returns SQL that soft-deletes a fileset only while it still carries the OCC version the caller
   * observed.
   *
   * @param filesetId the fileset ID
   * @param occVersion the OCC version observed by the caller
   * @return the version-checked delete SQL
   */
  public String softDeleteFilesetMetasByFilesetId(
      @Param("filesetId") Long filesetId, @Param("occVersion") Long occVersion) {
    return "UPDATE "
        + META_TABLE_NAME
        + " SET deleted_at = "
        + DatabaseTimeSQL.MYSQL
        + " WHERE fileset_id = #{filesetId}"
        + " AND occ_version = #{occVersion} AND deleted_at = 0";
  }

  public String deleteFilesetMetasByLegacyTimeline(
      @Param("legacyTimeline") Long legacyTimeline, @Param("limit") int limit) {
    return "DELETE FROM "
        + META_TABLE_NAME
        + " WHERE deleted_at > 0 AND deleted_at < #{legacyTimeline} LIMIT #{limit}";
  }

  public String batchSelectFilesetByIdentifier(
      @Param("metalakeName") String metalakeName,
      @Param("catalogName") String catalogName,
      @Param("schemaName") String schemaName,
      @Param("filesetNames") List<String> filesetNames) {
    return "<script>"
        + "SELECT fm.fileset_id, fm.fileset_name, fm.metalake_id, fm.catalog_id, fm.schema_id,"
        + " fm.type, fm.audit_info, fm.current_version, fm.last_version, fm.occ_version,"
        + " fm.deleted_at,"
        + " vi.id, vi.metalake_id as version_metalake_id, vi.catalog_id as version_catalog_id,"
        + " vi.schema_id as version_schema_id, vi.fileset_id as version_fileset_id,"
        + " vi.version, vi.fileset_comment, vi.properties, vi.storage_location_name, vi.storage_location,"
        + " vi.deleted_at as version_deleted_at"
        + " FROM "
        + META_TABLE_NAME
        + " fm"
        + " INNER JOIN "
        + VERSION_TABLE_NAME
        + " vi ON fm.fileset_id = vi.fileset_id AND fm.current_version = vi.version"
        + " JOIN "
        + SchemaMetaMapper.TABLE_NAME
        + " sm ON fm.schema_id = sm.schema_id"
        + " JOIN "
        + CatalogMetaMapper.TABLE_NAME
        + " cm ON sm.catalog_id = cm.catalog_id"
        + " JOIN "
        + MetalakeMetaMapper.TABLE_NAME
        + " mm ON cm.metalake_id = mm.metalake_id"
        + " WHERE mm.metalake_name = #{metalakeName}"
        + " AND cm.catalog_name = #{catalogName}"
        + " AND sm.schema_name = #{schemaName}"
        + " AND fm.fileset_name IN ("
        + "<foreach collection='filesetNames' item='filesetName' separator=','>"
        + "#{filesetName}"
        + "</foreach>"
        + " )"
        + " AND fm.deleted_at = 0 AND vi.deleted_at = 0 AND sm.deleted_at = 0"
        + " AND cm.deleted_at = 0 AND mm.deleted_at = 0"
        + "</script>";
  }

  /**
   * Returns SQL that selects one page of fileset storage locations in ascending row ID order.
   *
   * @param metalakeName the metalake name
   * @param catalogName the catalog to restrict to, or {@code null}
   * @param schemaName the schema to restrict to, or {@code null}
   * @param afterRowId the exclusive lower bound of the row ID
   * @param limit the maximum number of rows
   * @return the select SQL
   */
  public String listFilesetLocations(
      @Param("metalakeName") String metalakeName,
      @Param("catalogName") @Nullable String catalogName,
      @Param("schemaName") @Nullable String schemaName,
      @Param("afterRowId") long afterRowId,
      @Param("limit") int limit) {
    return "<script>"
        + selectFilesetLocations()
        + " AND vi.id > #{afterRowId}"
        + "<if test='catalogName != null'> AND cm.catalog_name = #{catalogName}</if>"
        + "<if test='schemaName != null'> AND sm.schema_name = #{schemaName}</if>"
        + " ORDER BY vi.id LIMIT #{limit}"
        + "</script>";
  }

  /**
   * Returns SQL that selects the fileset storage locations that may overlap the paths described by
   * the patterns.
   *
   * <p>The result must include every location that {@code StorageLocationPath} can consider
   * overlapping. Besides the patterns it always includes the locations that a pattern over the path
   * could miss: roots, spellings with redundant slashes or dot segments, and values that are
   * neither absolute paths nor hierarchical URIs.
   *
   * @param metalakeName the metalake name
   * @param pathPatterns LIKE patterns over the stored location, escaped by {@link SqlLikePattern}
   * @return the select SQL
   */
  public String listFilesetLocationsByPath(
      @Param("metalakeName") String metalakeName,
      @Param("pathPatterns") List<String> pathPatterns) {
    return "<script>"
        + selectFilesetLocations()
        + " AND ("
        + "<foreach collection='pathPatterns' item='pattern' separator=' OR '>"
        + "vi.storage_location LIKE #{pattern} "
        + SqlLikePattern.ESCAPE_CLAUSE
        + "</foreach>"
        // Roots: "file:/", "file:///", "/" and a URI that has nothing after its authority.
        + " OR vi.storage_location LIKE '%:/'"
        + " OR vi.storage_location LIKE '%:///'"
        + " OR vi.storage_location LIKE '/'"
        + " OR (vi.storage_location LIKE '%://%'"
        + " AND vi.storage_location NOT LIKE '%://%/_%')"
        // Redundant slashes, after the one that may follow the scheme, and dot segments.
        + " OR vi.storage_location LIKE '%:/%//%'"
        + " OR vi.storage_location LIKE '/%//%'"
        + " OR vi.storage_location LIKE '//%'"
        + " OR vi.storage_location LIKE '%/.%'"
        // Values that are neither absolute paths nor hierarchical URIs.
        + " OR (vi.storage_location NOT LIKE '%:/%' AND vi.storage_location NOT LIKE '/%')"
        + ")"
        + "</script>";
  }

  /**
   * Returns SQL that selects the greatest row ID of the fileset version table.
   *
   * @return the select SQL
   */
  public String selectMaxFilesetLocationRowId() {
    return "SELECT COALESCE(MAX(id), 0) FROM " + VERSION_TABLE_NAME;
  }

  private String selectFilesetLocations() {
    return "SELECT vi.id AS rowId, fm.fileset_id AS filesetId, cm.catalog_name AS catalogName,"
        + " sm.schema_name AS schemaName, fm.fileset_name AS filesetName, fm.type AS type,"
        + " vi.storage_location AS storageLocation"
        + " FROM "
        + MetalakeMetaMapper.TABLE_NAME
        + " mm INNER JOIN "
        + META_TABLE_NAME
        + " fm ON fm.metalake_id = mm.metalake_id AND fm.deleted_at = 0"
        + " INNER JOIN "
        + CatalogMetaMapper.TABLE_NAME
        + " cm ON cm.catalog_id = fm.catalog_id AND cm.deleted_at = 0"
        + " INNER JOIN "
        + SchemaMetaMapper.TABLE_NAME
        + " sm ON sm.schema_id = fm.schema_id AND sm.deleted_at = 0"
        + " INNER JOIN "
        + VERSION_TABLE_NAME
        + " vi ON vi.fileset_id = fm.fileset_id AND vi.version = fm.current_version"
        + " AND vi.deleted_at = 0"
        + " WHERE mm.metalake_name = #{metalakeName} AND mm.deleted_at = 0";
  }
}
