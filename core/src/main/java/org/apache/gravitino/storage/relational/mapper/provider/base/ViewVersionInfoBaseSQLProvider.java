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

import java.util.List;
import org.apache.gravitino.storage.relational.mapper.ViewMetaMapper;
import org.apache.gravitino.storage.relational.mapper.ViewVersionInfoMapper;
import org.apache.gravitino.storage.relational.mapper.provider.DatabaseTimeSQL;
import org.apache.gravitino.storage.relational.mapper.provider.MetadataObjectSQL;
import org.apache.gravitino.storage.relational.po.ViewVersionInfoPO;
import org.apache.ibatis.annotations.Param;

public class ViewVersionInfoBaseSQLProvider {

  public String insertViewVersionInfo(
      @Param("viewVersionInfo") ViewVersionInfoPO viewVersionInfoPO) {
    return "INSERT INTO "
        + ViewVersionInfoMapper.TABLE_NAME
        + " (metalake_id, catalog_id, schema_id, view_id, version,"
        + " view_comment, columns, properties, default_catalog, default_schema, representations,"
        + " audit_info, deleted_at)"
        + " VALUES (#{viewVersionInfo.metalakeId}, #{viewVersionInfo.catalogId},"
        + " #{viewVersionInfo.schemaId}, #{viewVersionInfo.viewId},"
        + " #{viewVersionInfo.version}, #{viewVersionInfo.viewComment},"
        + " #{viewVersionInfo.columns}, #{viewVersionInfo.properties},"
        + " #{viewVersionInfo.defaultCatalog}, #{viewVersionInfo.defaultSchema},"
        + " #{viewVersionInfo.representations},"
        + " #{viewVersionInfo.auditInfo}, #{viewVersionInfo.deletedAt})";
  }

  public String selectViewVersionInfoByViewIdAndVersion(
      @Param("viewId") Long viewId, @Param("version") Integer version) {
    return "SELECT id as id, metalake_id as metalakeId, catalog_id as catalogId,"
        + " schema_id as schemaId, view_id as viewId, version as version,"
        + " view_comment as viewComment, columns as columns, properties as properties,"
        + " default_catalog as defaultCatalog, default_schema as defaultSchema,"
        + " representations as representations,"
        + " audit_info as auditInfo, deleted_at as deletedAt FROM "
        + ViewVersionInfoMapper.TABLE_NAME
        + " WHERE view_id = #{viewId} AND version = #{version} AND deleted_at = 0";
  }

  public String softDeleteViewVersionsByViewId(@Param("viewId") Long viewId) {
    return "UPDATE "
        + ViewVersionInfoMapper.TABLE_NAME
        + " SET deleted_at = "
        + DatabaseTimeSQL.MYSQL
        + " WHERE view_id = #{viewId} AND deleted_at = 0";
  }

  public String softDeleteViewVersionsBySchemaIds(@Param("schemaIds") List<Long> schemaIds) {
    return "<script>"
        // History follows the stable entity ID, not the parent recorded in each snapshot.
        // Include deleted roots: cascade cleanup soft-deletes roots before their versions.
        + softDeleteByViewIds(
            "SELECT vm.view_id FROM "
                + ViewMetaMapper.TABLE_NAME
                + " vm WHERE vm.schema_id IN ("
                + "<foreach collection='schemaIds' item='schemaId' separator=','>"
                + "#{schemaId}"
                + "</foreach>"
                + ")"
                + MetadataObjectSQL.excludeOtherActiveSchemas(
                    ViewMetaMapper.TABLE_NAME, "view_id", "vm"))
        + "</script>";
  }

  public String softDeleteViewVersionsByCatalogId(@Param("catalogId") Long catalogId) {
    return softDeleteByViewIds(
        "SELECT vm.view_id FROM "
            + ViewMetaMapper.TABLE_NAME
            + " vm WHERE vm.catalog_id = #{catalogId}"
            + MetadataObjectSQL.excludeOtherActiveCatalogs(
                ViewMetaMapper.TABLE_NAME, "view_id", "vm"));
  }

  public String softDeleteViewVersionsByMetalakeId(@Param("metalakeId") Long metalakeId) {
    return softDeleteByViewIds(
        "SELECT vm.view_id FROM "
            + ViewMetaMapper.TABLE_NAME
            + " vm WHERE vm.metalake_id = #{metalakeId}"
            + MetadataObjectSQL.excludeOtherActiveMetalakes(
                ViewMetaMapper.TABLE_NAME, "view_id", "vm"));
  }

  public String deleteViewVersionsByLegacyTimeline(
      @Param("legacyTimeline") Long legacyTimeline, @Param("limit") int limit) {
    return "DELETE FROM "
        + ViewVersionInfoMapper.TABLE_NAME
        + " WHERE deleted_at > 0 AND deleted_at < #{legacyTimeline} LIMIT #{limit}";
  }

  /**
   * Builds the statement soft-deleting the live rows of the views a subquery selects.
   *
   * @param viewIds subquery selecting the IDs
   * @return the SQL statement
   */
  protected String softDeleteByViewIds(String viewIds) {
    return "UPDATE "
        + ViewVersionInfoMapper.TABLE_NAME
        + " SET deleted_at = "
        + DatabaseTimeSQL.MYSQL
        + " WHERE view_id IN ("
        + viewIds
        + ") AND deleted_at = 0";
  }
}
